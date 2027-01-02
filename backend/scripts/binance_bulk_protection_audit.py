"""One-shot Binance Futures Demo bulk protection compatibility audit.

Run from backend/: python -m scripts.binance_bulk_protection_audit
This submits only reduceOnly conditional Algo probes (never market entries),
and cancels/verifies every accepted probe before moving to the next contract.
"""
import asyncio
import json
import logging
import os
import time
from decimal import Decimal, InvalidOperation, ROUND_UP
from pathlib import Path

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError

logger = logging.getLogger("binance_bulk_protection_audit")
MAX_PROBE_NOTIONAL_USDT = Decimal(os.getenv("PROTECTION_AUDIT_MAX_NOTIONAL_USDT", "50"))
TRIGGER_SL_PCT = Decimal(os.getenv("PROTECTION_AUDIT_SL_PCT", "0.3"))
TRIGGER_TP_PCT = Decimal(os.getenv("PROTECTION_AUDIT_TP_PCT", "0.5"))
REQUEST_DELAY_SECONDS = max(0.25, float(os.getenv("PROTECTION_AUDIT_DELAY_SECONDS", "0.35")))


def _decimal(value, label):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise BinanceDemoError(f"Invalid {label} in exchange metadata.") from exc
    if not result.is_finite() or result < 0:
        raise BinanceDemoError(f"Invalid {label} in exchange metadata.")
    return result


def _probe_quantity(symbol_info, mark):
    filters = symbol_info.get("filters") or []
    lot = next((f for f in filters if f.get("filterType") in {"LOT_SIZE", "MARKET_LOT_SIZE"}), None)
    if not lot:
        raise BinanceDemoError("LOT_SIZE filter unavailable.")
    step = _decimal(lot.get("stepSize"), "stepSize")
    min_qty = _decimal(lot.get("minQty"), "minQty")
    max_qty = _decimal(lot.get("maxQty"), "maxQty")
    if step <= 0 or min_qty <= 0:
        raise BinanceDemoError("Invalid quantity step/minimum.")
    min_notional = Decimal("0")
    for item in filters:
        if item.get("filterType") in {"MIN_NOTIONAL", "NOTIONAL"}:
            raw = item.get("notional", item.get("minNotional", "0"))
            min_notional = max(min_notional, _decimal(raw, "minNotional"))
    required = max(min_qty, min_notional / mark if mark > 0 else min_qty)
    steps = (required / step).to_integral_value(rounding=ROUND_UP)
    quantity = steps * step
    if quantity < min_qty:
        quantity = min_qty
    if max_qty > 0 and quantity > max_qty:
        raise BinanceDemoError("Minimum valid probe quantity exceeds maxQty.")
    notional = quantity * mark
    if notional > MAX_PROBE_NOTIONAL_USDT:
        raise BinanceDemoError(
            f"Minimum valid quantity implies {notional:.8f} USDT notional, above audit cap {MAX_PROBE_NOTIONAL_USDT}."
        )
    return quantity, notional


async def _probe_one(client, symbol, side, order_type, entry, trigger, quantity, suffix):
    client_id = f"bulk{suffix}{symbol}"[:36]
    accepted = False
    try:
        row = await client.place_pre_entry_protection_probe_order(
            symbol=symbol, side=side, order_type=order_type,
            entry_price=float(entry), stop_price=float(trigger),
            quantity=float(quantity), client_algo_id=client_id,
        )
        accepted = True
        return {"accepted": True, "algo_id": str(row.get("orderId") or ""),
                "client_algo_id": client_id, "error": None}
    except Exception as exc:
        return {"accepted": False, "algo_id": None, "client_algo_id": client_id,
                "error": f"{type(exc).__name__}: {str(exc)[:350]}"}
    finally:
        # Even a verification exception can occur after Binance accepted the POST.
        # Always inspect the authoritative open list by clientAlgoId and clean up
        # any matching order; never assume a raised placement call means no order exists.
        try:
            live = await client.get_open_algo_orders(symbol=symbol)
            matches = [x for x in live if str(x.get("clientOrderId") or "") == client_id]
            if len(matches) > 1:
                raise BinanceDemoError("Duplicate probe clientAlgoId found in openAlgoOrders.")
            if matches:
                await client.cancel_algo_order(symbol=symbol, client_algo_id=client_id)
            remaining = await client.get_open_algo_orders(symbol=symbol)
            if any(str(x.get("clientOrderId") or "") == client_id for x in remaining):
                raise BinanceDemoError("Probe remains in openAlgoOrders after cancellation.")
        except Exception as exc:
            raise BinanceDemoError(
                f"CRITICAL CLEANUP FAILURE for {symbol}/{client_id}: {type(exc).__name__}: {str(exc)[:250]}"
            ) from exc


async def run_audit(resume_report=None, progress_callback=None, symbol_filter=None):
    """Run protection-only probes, publishing a checkpoint after every symbol."""
    client = BinanceDemoClient()
    previous = resume_report if isinstance(resume_report, dict) else {}
    rows = {str(x.get("symbol", "")).upper(): x for x in previous.get("symbols", []) if isinstance(x, dict) and x.get("symbol")}
    report = {
        "exchange": "BINANCE_USDM_FUTURES_DEMO",
        "started_at_utc": previous.get("started_at_utc") or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "probe_only": True, "market_entries_submitted": 0,
        "probe_notional_cap_usdt": str(MAX_PROBE_NOTIONAL_USDT),
        "universe_count": previous.get("universe_count", 0),
        "universe_symbols": previous.get("universe_symbols", []),
        "symbols": list(rows.values()), "status": "RUNNING",
    }
    def summary():
        values = list(rows.values())
        return {
            "completed": sum(x.get("status") in {"PASS", "FAIL", "FAIL_OR_UNTESTABLE", "SKIPPED_OPEN_POSITION", "SKIPPED_EXISTING_ORDERS"} for x in values),
            "passed": sum(x.get("status") == "PASS" for x in values),
            "failed_or_untestable": sum(x.get("status") in {"FAIL", "FAIL_OR_UNTESTABLE"} for x in values),
            "skipped_positions": sum(x.get("status") == "SKIPPED_OPEN_POSITION" for x in values),
            "skipped_orders": sum(x.get("status") == "SKIPPED_EXISTING_ORDERS" for x in values),
        }
    async def publish(current=None):
        report["symbols"] = list(rows.values())
        report["summary"] = summary()
        report["current_symbol"] = current
        report["remaining"] = max(0, report.get("universe_count", 0) - report["summary"]["completed"])
        if progress_callback:
            await progress_callback(json.loads(json.dumps(report)))
    try:
        mode = await client.get_position_mode(force_refresh=True)
        if mode.get("dualSidePosition") is not False:
            raise BinanceDemoError("Bulk audit requires One-way position mode; no orders submitted.")
        exchange_info = await client.get_exchange_info()
        symbols = [x for x in exchange_info.get("symbols", []) if isinstance(x, dict) and x.get("status") == "TRADING" and x.get("contractType") == "PERPETUAL" and x.get("quoteAsset") == "USDT"]
        if symbol_filter:\n            wanted = str(symbol_filter).strip().upper()\n            symbols = [x for x in symbols if str(x.get("symbol", "")).upper() == wanted]\n            if not symbols:\n                raise BinanceDemoError(f"Symbol {wanted} is not an eligible TRADING USDT PERPETUAL contract.")\n        report["universe_count"] = len(symbols)
        report["universe_symbols"] = [str(x.get("symbol", "")).upper() for x in symbols]
        await publish()
        for info in symbols:
            symbol = str(info.get("symbol") or "").upper()
            prior = rows.get(symbol)
            if prior and prior.get("status") == "PASS":
                continue
            result = {"symbol": symbol, "status": "IN_PROGRESS", "directions": {}}
            rows[symbol] = result
            await publish(symbol)
            try:
                positions = await client.get_position_risk(symbol=symbol)
                if any(abs(float(p.get("positionAmt") or 0)) > 0 for p in positions):
                    result.update(status="SKIPPED_OPEN_POSITION", reason="Existing position; untouched.")
                else:
                    existing = await client.get_open_orders(symbol=symbol)
                    if existing:
                        result.update(status="SKIPPED_EXISTING_ORDERS", reason="Existing standard/Algo orders; untouched.")
                    else:
                        mark = await client.get_mark_price(symbol)
                        quantity, notional = _probe_quantity(info, mark)
                        result.update(mark_price=str(mark), probe_quantity=str(quantity), estimated_notional_usdt=str(notional))
                        all_passed = True
                        for side, sl_factor, tp_factor in (("SELL", Decimal("1") - TRIGGER_SL_PCT / 100, Decimal("1") + TRIGGER_TP_PCT / 100), ("BUY", Decimal("1") + TRIGGER_SL_PCT / 100, Decimal("1") - TRIGGER_TP_PCT / 100)):
                            sl = Decimal(await client.normalize_protective_trigger(symbol=symbol, side=side, order_type="STOP_MARKET", stop_price=float(mark * sl_factor)))
                            tp = Decimal(await client.normalize_protective_trigger(symbol=symbol, side=side, order_type="TAKE_PROFIT_MARKET", stop_price=float(mark * tp_factor)))
                            sl_result = await _probe_one(client, symbol, side, "STOP_MARKET", mark, sl, quantity, f"{side[0]}S{int(time.time()*1000)%1000000}")
                            await asyncio.sleep(REQUEST_DELAY_SECONDS)
                            tp_result = await _probe_one(client, symbol, side, "TAKE_PROFIT_MARKET", mark, tp, quantity, f"{side[0]}T{int(time.time()*1000)%1000000}")
                            await asyncio.sleep(REQUEST_DELAY_SECONDS)
                            result["directions"][side] = {"stop_loss": sl_result, "take_profit": tp_result}
                            all_passed = all_passed and sl_result["accepted"] and tp_result["accepted"]
                        result["status"] = "PASS" if all_passed else "FAIL"
            except Exception as exc:
                result.update(status="FAIL_OR_UNTESTABLE", reason=f"{type(exc).__name__}: {str(exc)[:400]}")
                rows[symbol] = result
                await publish(symbol)
                if "CRITICAL CLEANUP FAILURE" in str(exc):
                    report["status"] = "FAILED"
                    report["error"] = result["reason"]
                    await publish(symbol)
                    raise
            rows[symbol] = result
            await publish(None)
            await asyncio.sleep(REQUEST_DELAY_SECONDS)
        report["status"] = "COMPLETED"
        report["completed_at_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        await publish(None)
        return report
    finally:
        await client.aclose()

async def main():
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    report = await run_audit()
    output = Path(os.getenv("PROTECTION_AUDIT_OUTPUT", "binance_bulk_protection_audit.json"))
    output.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    print(json.dumps(report.get("summary", {}), sort_keys=True))
    print(f"Detailed report: {output.resolve()}")


if __name__ == "__main__":
    asyncio.run(main())
