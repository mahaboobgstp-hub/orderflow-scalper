"""Read-only Binance Futures Demo trade reporting for the Flow workspace."""
from __future__ import annotations

from datetime import datetime, timezone
from io import BytesIO
from zoneinfo import ZoneInfo

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.utils import get_column_letter


IST = ZoneInfo("Asia/Kolkata")

# Flow entries use flowv1; protective Algo exits use pxsl/pxtp (and legacy
# flowxsl/flowxtp). Independent Flow exit executors close positions with
# deterministic tmr/erv/msv IDs; the emergency protection fallback uses emg
# and its historical fallback prefixes. These are all exchange-side Flow
# lifecycle orders, so their userTrade fills must not default to MANUAL.
FLOW_CLIENT_ID_PREFIXES = (
    "flowv1", "flow", "pxsl", "pxtp",
    "tmr", "erv", "msv", "emg",
    "pstfail_", "protfail_", "protection_fallback_",
)


def _is_flow_client_id(value: object) -> bool:
    return str(value or "").startswith(FLOW_CLIENT_ID_PREFIXES)


def _ms(value: str, *, end: bool = False) -> int:
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=IST)
        return int(dt.astimezone(timezone.utc).timestamp() * 1000)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("Dates must be valid ISO dates or datetimes.") from exc


async def collect_demo_report(client, symbols: list[str], start_ms: int, end_ms: int) -> dict:
    """Collect actual fills/orders/income for watchlist and account-discovered symbols."""
    import asyncio


    # Income history is account-wide. Binance removed cursor/page pagination
    # from this endpoint; advance the inclusive time window instead.
    income, income_start = [], int(start_ms)
    seen_income = set()
    while income_start <= int(end_ms):
        params = {"startTime": income_start, "endTime": int(end_ms), "limit": 1000}
        page = await client._signed_request("GET", "/fapi/v1/income", params)
        if not isinstance(page, list):
            raise RuntimeError("Unexpected Binance Demo income-history response.")
        rows = [dict(x) for x in page if isinstance(x, dict)]
        for row in rows:
            identity = (str(row.get("incomeType", "")), str(row.get("tranId", "")),
                        int(row.get("time", 0) or 0), str(row.get("symbol", "")))
            if identity not in seen_income:
                seen_income.add(identity)
                income.append(row)
        if len(page) < 1000:
            break
        last_time = max((int(row.get("time", 0) or 0) for row in rows), default=0)
        if last_time < income_start or last_time >= int(end_ms):
            break
        # startTime is inclusive. Advancing by 1 ms avoids replaying the
        # final timestamp and prevents unsupported fromId pagination.
        income_start = last_time + 1

    # Binance Futures userTrades requires a symbol. Commission/realized-P&L
    # income rows are account-wide and reveal symbols traded manually or by
    # Flow, including symbols no longer present in the current watchlist.
    discovered = {
        str(item.get("symbol", "")).upper()
        for item in income
        if str(item.get("symbol", "")).upper().endswith("USDT")
    }
    normalized = sorted(
        {str(s).upper() for s in symbols if s and str(s).upper().endswith("USDT")}
        | discovered
    )
    if not normalized:
        return {"trades": [], "orders": [], "income": income, "positions": [], "summary": {}}

    # Binance signed history endpoints consume request weight. Query symbols
    # sequentially rather than launching a burst of concurrent requests.
    results = []
    for symbol in normalized:
        # Binance forbids combining fromId with startTime/endTime. Apply
        # the time window on page one, then continue by trade ID and stop at
        # the requested end boundary.
        fills = []
        page = await client.get_user_trades(
            symbol=symbol, start_time_ms=start_ms, end_time_ms=end_ms,
            limit=1000,
        )
        fills.extend(row for row in page if start_ms <= int(row.get("time", 0)) <= end_ms)
        cursor = int(page[-1]["id"]) + 1 if len(page) == 1000 else None
        while cursor is not None:
            await asyncio.sleep(0.15)
            page = await client.get_user_trades(
                symbol=symbol, limit=1000, from_id=cursor,
            )
            if not page:
                break
            in_window = [row for row in page if start_ms <= int(row.get("time", 0)) <= end_ms]
            fills.extend(in_window)
            if any(int(row.get("time", 0)) > end_ms for row in page) or len(page) < 1000:
                break
            cursor = int(page[-1]["id"]) + 1

        # One bounded order-history request per symbol. The executions endpoint
        # remains the authoritative fill ledger; avoiding aggressive order-history
        # pagination prevents a report from exhausting the account request budget.
        history = await client.get_all_orders(
            symbol=symbol, start_time_ms=start_ms, end_time_ms=end_ms, limit=1000,
        )
        # Flow SL/TP are submitted through Binance's separate Algo Service.
        # Their triggered exchange order ID is actualOrderId; without this
        # history, the closing userTrade fill cannot be attributed back to Flow.
        algo_history = await client.get_all_algo_orders(
            symbol=symbol, start_time_ms=start_ms, end_time_ms=end_ms, limit=1000,
        )
        results.append((symbol, fills, history, algo_history))
        await asyncio.sleep(0.15)
    trades, orders = [], []
    for symbol, fills, history, algo_history in results:
        for row in fills:
            row = dict(row)
            row["symbol"] = symbol
            trades.append(row)
        for row in history:
            row = dict(row)
            row["symbol"] = symbol
            row["isAlgoOrder"] = False
            orders.append(row)
        for row in algo_history:
            row = dict(row)
            row["symbol"] = symbol
            row["isAlgoOrder"] = True
            orders.append(row)


    order_source = {}
    for order in orders:
        cid = str(order.get("clientOrderId") or order.get("clientAlgoId") or "")
        source = "FLOW" if _is_flow_client_id(cid) else "MANUAL"
        if order.get("isAlgoOrder"):
            # An Algo's algoId is not the userTrades orderId. Only actualOrderId
            # links a triggered conditional order to its executed trade fills.
            actual_order_id = str(order.get("actualOrderId") or "").strip()
            if actual_order_id and actual_order_id != "0":
                order_source[actual_order_id] = source
            continue
        oid = str(order.get("orderId", ""))
        if oid:
            order_source[oid] = source

    rows = []
    for t in sorted(trades, key=lambda x: int(x.get("time", 0))):
        oid = str(t.get("orderId", ""))
        rows.append({
            "Trade Source": order_source.get(oid, "MANUAL"),
            "Symbol": t.get("symbol", ""),
            "Side": "BUY" if t.get("buyer") else "SELL",
            "Trade ID": t.get("id"),
            "Order ID": t.get("orderId"),
            "Execution Time (UTC)": datetime.fromtimestamp(int(t.get("time", 0))/1000, timezone.utc).isoformat(),
            "Price": float(t.get("price") or 0),
            "Quantity": float(t.get("qty") or 0),
            "Quote Quantity (USDT)": float(t.get("quoteQty") or 0),
            "Realized P&L (USDT)": float(t.get("realizedPnl") or 0),
            "Commission (USDT)": float(t.get("commission") or 0),
            "Commission Asset": t.get("commissionAsset", ""),
            "Maker": bool(t.get("maker")),
        })

    fee_by_symbol = {}
    funding_total = 0.0
    for item in income:
        typ = str(item.get("incomeType", ""))
        symbol = str(item.get("symbol", ""))
        amount = float(item.get("income") or 0)
        if typ == "COMMISSION":
            fee_by_symbol[symbol] = fee_by_symbol.get(symbol, 0.0) + amount
        if typ == "FUNDING_FEE":
            funding_total += amount

    gross = sum(x["Realized P&L (USDT)"] for x in rows)
    # Prefer the authoritative account income ledger for fees. Only USDT-denominated
    # commission entries are included in USDT net P&L; non-USDT fee assets remain
    # visible in the raw income/execution sheets and are not silently converted.
    commission_cost_usdt = sum(
        abs(float(x.get("income") or 0)) for x in income
        if str(x.get("incomeType")) == "COMMISSION" and str(x.get("asset", "")).upper() == "USDT"
    )
    funding = funding_total
    net = gross - commission_cost_usdt + funding
    wins = sum(1 for x in rows if x["Realized P&L (USDT)"] > 0)
    losses = sum(1 for x in rows if x["Realized P&L (USDT)"] < 0)
    positions = await client.get_position_risk()
    positions = [p for p in positions if str(p.get("symbol", "")) in normalized and float(p.get("positionAmt") or 0) != 0]
    return {
        "trades": rows, "orders": orders, "income": income, "positions": positions,
        "summary": {
            "executions": len(rows), "profitable_closing_fills": wins,
            "losing_closing_fills": losses, "gross_realized_pnl": gross,
            "commissions_usdt": commission_cost_usdt, "funding_net": funding,
            "net_after_costs": net, "open_positions": len(positions),
            "symbols_queried": normalized,
        },
    }


def build_trade_workbook(report: dict, start_label: str, end_label: str) -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = "Executions"
    columns = ["Trade Source", "Symbol", "Side", "Trade ID", "Order ID", "Execution Time (UTC)", "Price", "Quantity", "Quote Quantity (USDT)", "Realized P&L (USDT)", "Commission (USDT)", "Commission Asset", "Maker"]
    ws.append(columns)
    for row in report["trades"]:
        ws.append([row.get(c) for c in columns])
    orders = wb.create_sheet("Orders")
    order_cols = ["Trade Source", "Symbol", "orderId", "clientOrderId", "side", "type", "status", "origQty", "executedQty", "avgPrice", "updateTime"]
    orders.append(order_cols)
    for o in report["orders"]:
        cid = str(o.get("clientOrderId") or o.get("clientAlgoId") or "")
        orders.append(["FLOW" if _is_flow_client_id(cid) else "MANUAL"] + [o.get(k) for k in order_cols[1:]])
    inc = wb.create_sheet("Fees Funding")
    inc_cols = ["Symbol", "Income Type", "Income (USDT)", "Asset", "Time (UTC)", "Trade ID", "Transaction ID"]
    inc.append(inc_cols)
    for x in report["income"]:
        inc.append([x.get("symbol"), x.get("incomeType"), x.get("income"), x.get("asset"), datetime.fromtimestamp(int(x.get("time",0))/1000, timezone.utc).isoformat(), x.get("tradeId"), x.get("tranId")])
    summary = wb.create_sheet("Summary", 0)
    summary.append(["BINANCE FUTURES DEMO TRADE REPORT", ""])
    summary.append(["From (IST)", start_label])
    summary.append(["To (IST)", end_label])
    summary.append(["Metric", "Value"])
    for key, value in report["summary"].items():
        if isinstance(value, (list, tuple, set)):
            value = ", ".join(str(item) for item in value)
        summary.append([key.replace("_", " ").title(), value])
    summary.append(["Note", "Executions are individual fills, not necessarily one row per completed position. Net P&L uses realized P&L less commissions plus signed funding."])
    for sheet in wb.worksheets:
        sheet.freeze_panes = "A2"
        sheet.auto_filter.ref = sheet.dimensions
        for cell in sheet[1]:
            cell.font = Font(bold=True, color="FFFFFF")
            cell.fill = PatternFill("solid", fgColor="17365D")
            cell.alignment = Alignment(wrap_text=True)
        for col in sheet.columns:
            letter = get_column_letter(col[0].column)
            sheet.column_dimensions[letter].width = min(32, max(14, max(len(str(c.value or "")) for c in col[:100]) + 2))
    output = BytesIO()
    wb.save(output)
    return output.getvalue()
