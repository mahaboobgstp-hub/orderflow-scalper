"""Read-only, exchange-authoritative trade replay. No Supabase or persistent disk dependency."""
from __future__ import annotations
import asyncio
import hashlib
import hmac
import os
import time
from urllib.parse import urlencode
from fastapi import APIRouter, Header, HTTPException, Query, Request
import httpx
from app.services.operator_control import _auth as control_auth
from app.services.decision_history_store import find_decision_by_entry_order

router = APIRouter(prefix="/api/trade-replay", tags=["trade-replay"])


def _entry_protection_ids(entry_order_id: str, symbol: str, side: str) -> set[str]:
    """Return only the two Algo client IDs derived from this exact Flow entry."""
    entry_side = "BUY" if str(side).upper() == "LONG" else "SELL"
    digest = hashlib.sha256(
        (str(entry_order_id) + "|" + str(symbol).upper() + "|" + entry_side).encode()
    ).hexdigest()[:18]
    return {"pxsl" + digest, "pxtp" + digest}


def _select_entry_protective_orders(algo_orders: list, *, entry_order_id: str,
                                    symbol: str, side: str, exit_time: int) -> list[dict]:
    """Select at most one SL and one TP belonging to this exact entry identity."""
    expected = _entry_protection_ids(entry_order_id, symbol, side)
    by_leg = {}
    for row in algo_orders:
        client_id = str(row.get("clientAlgoId") or row.get("clientOrderId") or "")
        if client_id not in expected:
            continue
        created = int(row.get("createTime") or row.get("time") or 0)
        if created > int(exit_time):
            continue
        leg = "STOP" if client_id.startswith("pxsl") else "TAKE_PROFIT"
        if leg not in by_leg or created >= by_leg[leg][0]:
            by_leg[leg] = (created, row)
    selected = []
    for leg, (_, row) in by_leg.items():
        typ = str(row.get("orderType") or row.get("type") or "").upper()
        try:
            price = float(row.get("triggerPrice") or row.get("stopPrice") or 0)
        except (TypeError, ValueError):
            continue
        if price > 0:
            selected.append({
                "type": typ or ("STOP_MARKET" if leg == "STOP" else "TAKE_PROFIT_MARKET"),
                "price": price, "status": row.get("algoStatus") or row.get("status"),
                "order_id": row.get("algoId") or row.get("orderId"),
                "trigger_time": int(row.get("triggerTime") or 0) or None,
                "working_type": row.get("workingType"),
                "client_algo_id": client_id,
                "entry_order_id": entry_order_id,
            })
    return selected



def _classify_exit_reason(order: dict, algo_order: dict | None = None,
                         *, side: str | None = None, entry_price: float | None = None,
                         exit_price: float | None = None) -> dict:
    """Classify the exact close trigger using Binance order identity and trade direction."""
    algo = algo_order if isinstance(algo_order, dict) else {}
    order_type = str(order.get("type") or "").upper()
    algo_type = str(algo.get("orderType") or algo.get("type") or "").upper()
    client_id = str(order.get("clientOrderId") or "")
    algo_client_id = str(algo.get("clientAlgoId") or algo.get("clientOrderId") or "")
    if algo_type in {"TAKE_PROFIT", "TAKE_PROFIT_MARKET"} or algo_client_id.startswith("pxtp"):
        return {"exit_reason": "TAKE_PROFIT", "exit_reason_label": "Take profit",
                "exit_reason_detail": "Binance triggered the entry-matched take-profit Algo order.",
                "exit_reason_verified": True, "exit_reason_motive": "TARGET_REACHED"}
    if algo_type in {"STOP", "STOP_MARKET", "STOP_LOSS", "STOP_LOSS_LIMIT"} or algo_client_id.startswith("pxsl"):
        return {"exit_reason": "STOP_LOSS", "exit_reason_label": "Stop loss",
                "exit_reason_detail": "Binance triggered the entry-matched stop-loss Algo order.",
                "exit_reason_verified": True, "exit_reason_motive": "RISK_LIMIT_REACHED"}
    if order_type == "MARKET" and client_id.startswith("msv"):
        code = client_id[3:5]
        subtype = {"MC": "Critical adverse momentum probability",
                   "MP": "Persistent adverse momentum confirmation",
                   "HZ": "Hazardous entry / emergency adverse-state signal",
                   "OT": "Other Momentum Survival trigger"}.get(code, "Legacy Momentum Survival trigger (subtype unavailable)")
        profitable = False
        if entry_price and exit_price and side in {"LONG", "SHORT"}:
            profitable = (exit_price > entry_price) if side == "LONG" else (exit_price < entry_price)
        motive = "PROTECT_FAVOURABLE_PNL" if profitable else "LIMIT_ADVERSE_LOSS"
        motive_label = "Protect favourable P&L" if profitable else "Limit adverse loss"
        return {"exit_reason": "MOMENTUM_SURVIVAL_MARKET_EXIT",
                "exit_reason_label": "Momentum Survival — " + motive_label,
                "exit_reason_detail": subtype + ". " + ("Exit price was favourable versus entry." if profitable else "Exit price was adverse versus entry."),
                "exit_reason_verified": True, "exit_reason_motive": motive}
    if order_type == "MARKET" and client_id.startswith(("pstfail_", "protfail_", "protection_fallback_", "emg")):
        return {"exit_reason": "PROTECTION_FAILURE_FALLBACK",
                "exit_reason_label": "Protection failure — fallback market close",
                "exit_reason_detail": "Emergency safety controller submitted the deterministic emergency market-close order after required protection could not be established.",
                "exit_reason_verified": True, "exit_reason_motive": "UNPROTECTED_POSITION_EMERGENCY_CLOSE"}
    return {"exit_reason": "UNVERIFIED", "exit_reason_label": "Exit reason unverified",
            "exit_reason_detail": "Closing fill is not linked to a confirmed TP, SL, Momentum Survival, or protection-failure fallback order.",
            "exit_reason_verified": False, "exit_reason_motive": "UNKNOWN"}


def _filter_replay_samples(samples: list[dict], *, entry_time: int | None, exit_time: int) -> list[dict]:
    """Keep ordered contract-price observations inside the selected trade only."""
    start = int(entry_time) if entry_time else 0
    return sorted(
        (point for point in samples
         if start <= int(point.get("time") or 0) <= int(exit_time)),
        key=lambda point: int(point["time"]),
    )


def _authorize_replay(research_token: str | None, control_token: str | None,
                      request: Request | None = None, signed_exp: int | None = None,
                      signed_sig: str | None = None) -> None:
    """Authorize the read-only replay endpoints with a header token or expiring URL signature."""
    if isinstance(signed_exp, int) or isinstance(signed_sig, str):
        secret = os.getenv("CHATGPT_RESEARCH_SIGNING_SECRET", "").strip()
        now = int(time.time())
        if (not secret or request is None or signed_exp is None or not signed_sig
                or signed_exp < now or signed_exp > now + 300):
            raise HTTPException(401, "Invalid or expired research link.")
        query = urlencode(sorted((key, value) for key, value in request.query_params.multi_items()
                                 if key != "sig"))
        message = f"{request.url.path}?{query}".encode()
        expected = hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(signed_sig, expected):
            raise HTTPException(401, "Invalid or expired research link.")
        return
    configured = os.getenv("ORDERFLOW_RESEARCH_TOKEN", "").strip()
    if research_token is not None:
        if not configured or not hmac.compare_digest(research_token, configured):
            raise HTTPException(401, "Invalid research credentials.")
        return
    control_auth(control_token)


def _client(request: Request, research_token: str | None, control_token: str | None,
            signed_exp: int | None = None, signed_sig: str | None = None):
    _authorize_replay(research_token, control_token, request, signed_exp, signed_sig)
    service = getattr(request.app.state, "demo_order_service", None)
    client = getattr(service, "client", None)
    if client is None:
        raise HTTPException(503, "Binance Demo history client is unavailable.")
    return client


@router.get("/signed-links")
async def issue_research_access(
    request: Request,
    x_control_token: str | None = Header(default=None),
):
    """Return stable read-only endpoint locations; every data request is authenticated by header."""
    control_auth(x_control_token)
    base = str(request.base_url).rstrip("/")
    return {
        "access_mode": "PERSISTENT_HEADER_AUTHENTICATION",
        "authentication_header": "x-control-token",
        "trades_endpoint": f"{base}/api/trade-replay/trades",
        "chart_endpoint": f"{base}/api/trade-replay/chart",
        "url_expiry": None,
        "data_access": "Read-only; each request is authenticated independently.",
        "note": "Use the endpoint URLs with the existing control token in the x-control-token header. No expiring URL or reusable URL signature is issued."
    }

@router.get("/trades")
async def replay_trades(request: Request,
                        x_control_token: str | None = Header(default=None),
                        x_orderflow_research_token: str | None = Header(default=None),
                        start_ms: int = Query(default=0, ge=0),
                        end_ms: int = Query(default=0, ge=0),
                        symbol: str | None = Query(default=None, max_length=30),
                        signed_exp: int | None = Query(default=None, alias="exp"),
                        signed_sig: str | None = Query(default=None, alias="sig")):
    client = _client(request, x_orderflow_research_token, x_control_token, signed_exp, signed_sig)
    now = int(time.time() * 1000)
    end_ms = end_ms or now
    start_ms = start_ms or end_ms - 24 * 60 * 60 * 1000
    if end_ms <= start_ms or end_ms - start_ms > 7 * 24 * 60 * 60 * 1000:
        raise HTTPException(400, "Select a valid replay window of at most seven days.")
    symbols = [str(symbol).upper()] if symbol else []
    if not symbols:
        income = await client._signed_request("GET", "/fapi/v1/income",
            {"startTime": start_ms, "endTime": end_ms, "limit": 1000})
        symbols = sorted({str(x.get("symbol", "")).upper() for x in income
                          if isinstance(x, dict) and str(x.get("symbol", "")).upper().endswith("USDT")})
    rows = []
    for sym in symbols[:40]:
        fills = await client.get_user_trades(symbol=sym, start_time_ms=start_ms, end_time_ms=end_ms, limit=1000)
        orders = await client.get_all_orders(symbol=sym, start_time_ms=start_ms, end_time_ms=end_ms, limit=1000)
        algo_orders = await client.get_all_algo_orders(
            symbol=sym, start_time_ms=start_ms, end_time_ms=end_ms, limit=1000,
        )
        # A triggered Binance conditional order creates a standard MARKET fill.
        # Link that fill back to its original TP/SL Algo through actualOrderId.
        by_id = {str(o.get("orderId")): o for o in orders if isinstance(o, dict)}
        algo_by_actual_order_id = {
            str(o.get("actualOrderId")): o for o in algo_orders
            if isinstance(o, dict) and str(o.get("actualOrderId") or "").strip() not in {"", "0"}
        }
        for fill in fills:
            pnl = float(fill.get("realizedPnl") or 0)
            if abs(pnl) < 1e-12:
                continue
            close_time = int(fill.get("time") or 0)
            close_qty = abs(float(fill.get("qty") or 0))
            close_buyer = bool(fill.get("buyer"))
            entries = [x for x in fills if int(x.get("time") or 0) <= close_time
                       and bool(x.get("buyer")) != close_buyer
                       and abs(abs(float(x.get("qty") or 0)) - close_qty) <= max(1e-10, close_qty * .02)]
            entry = max(entries, key=lambda x: int(x.get("time") or 0), default=None)
            order = by_id.get(str(fill.get("orderId")), {})
            algo_order = algo_by_actual_order_id.get(str(fill.get("orderId")), {})
            exit_classification = _classify_exit_reason(
                order, algo_order, side="LONG" if not close_buyer else "SHORT",
                entry_price=float(entry.get("price") or 0) if entry else None,
                exit_price=float(fill.get("price") or 0),
            )
            algo_client_id = str(algo_order.get("clientAlgoId") or algo_order.get("clientOrderId") or "")
            rows.append({
                "id": f"{sym}:{fill.get('id')}", "symbol": sym,
                "side": "LONG" if not close_buyer else "SHORT",
                "entry_price": float(entry.get("price") or 0) if entry else None,
                "exit_price": float(fill.get("price") or 0),
                "entry_time": int(entry.get("time") or 0) if entry else None,
                "exit_time": close_time, "quantity": close_qty, "realized_pnl": pnl,
                "exit_order_type": order.get("type"), "exit_order_id": fill.get("orderId"),
                "exit_algo_type": algo_order.get("orderType") or algo_order.get("type"),
                "exit_algo_client_id": algo_client_id or None,
                **exit_classification,
                "entry_trade_id": entry.get("id") if entry else None,
                "entry_order_id": str(entry.get("orderId")) if entry and entry.get("orderId") is not None else None,
                "exit_trade_id": fill.get("id"), "entry_missing": entry is None,
            })
    # Attach decision identity only through the exact Binance entry order ID.
    # Symbol/time similarity is deliberately insufficient to avoid cross-trade links.
    for trade in rows:
        match = find_decision_by_entry_order(
            trade.get("entry_order_id"), symbol=trade.get("symbol"), side=trade.get("side")
        ) if trade.get("entry_order_id") else None
        trade["decision_id"] = match.get("decision_id") if match else None
        trade["decision_link_status"] = "LINKED_EXACT_ENTRY_ORDER" if match else "NO_EXACT_RETAINED_DECISION"
    rows.sort(key=lambda x: x["exit_time"], reverse=True)
    return {"source": "BINANCE_FUTURES_DEMO_USER_TRADES", "persistent_storage": False,
            "window_start_ms": start_ms, "window_end_ms": end_ms, "trades": rows[:500]}


@router.get("/chart")
async def replay_chart(request: Request,
                       x_control_token: str | None = Header(default=None),
                       x_orderflow_research_token: str | None = Header(default=None),
                       symbol: str = Query(min_length=3, max_length=30),
                       exit_time: int = Query(ge=1),
                       exit_price: float = Query(gt=0),
                       side: str = Query(pattern="^(LONG|SHORT)$"),
                       entry_time: int | None = Query(default=None, ge=1),
                       entry_price: float | None = Query(default=None, gt=0),
                       entry_order_id: str | None = Query(default=None, min_length=1, max_length=32),
                       exit_order_id: str | None = Query(default=None, min_length=1, max_length=32),
                       extended: bool = Query(default=False),
                       signed_exp: int | None = Query(default=None, alias="exp"),
                       signed_sig: str | None = Query(default=None, alias="sig")):
    client = _client(request, x_orderflow_research_token, x_control_token, signed_exp, signed_sig)
    if entry_time and exit_time <= entry_time:
        raise HTTPException(400, "Exit time must be later than entry time.")
    if entry_time and exit_time - entry_time > 6 * 60 * 60 * 1000:
        raise HTTPException(400, "Replay duration must be no longer than six hours.")
    sym = client._validate_symbol(symbol)
    start = max(0, (entry_time - 5000) if entry_time else (exit_time - 15 * 60 * 1000))
    end = exit_time + 5000
    try:
        points = await client._public_get("/fapi/v1/aggTrades", {
            "symbol": sym, "startTime": start, "endTime": end, "limit": 1000})
        history_start = max(0, start-60000)
        history_end = min(int(time.time()*1000), exit_time+60000)
        algo_orders = await client.get_all_algo_orders(
            symbol=sym, start_time_ms=history_start,
            end_time_ms=history_end, limit=1000,
        )
        protective = _select_entry_protective_orders(
            algo_orders, entry_order_id=entry_order_id, symbol=sym,
            side=side, exit_time=exit_time,
        ) if entry_order_id else []
        exit_order = {}
        exit_algo = {}
        if isinstance(exit_order_id, str) and exit_order_id:
            closing_orders = await client.get_all_orders(
                symbol=sym, start_time_ms=max(0, exit_time-120000),
                end_time_ms=exit_time+120000, limit=1000,
            )
            exit_order = next((row for row in closing_orders
                               if str(row.get("orderId")) == str(exit_order_id)), {})
            exit_algo = next((row for row in algo_orders
                              if str(row.get("actualOrderId") or "") == str(exit_order_id)), {})
        exit_classification = _classify_exit_reason(
            exit_order, exit_algo, side=side, entry_price=entry_price, exit_price=exit_price,
        ) if isinstance(exit_order_id, str) and exit_order_id else _classify_exit_reason({})
        mark_price_candles = []
        try:
            raw_mark = await client._public_get("/fapi/v1/markPriceKlines", {
                "symbol": sym, "interval": "1m", "startTime": start,
                "endTime": end, "limit": 1000,
            })
            for candle in raw_mark if isinstance(raw_mark, list) else []:
                try:
                    mark_price_candles.append({
                        "open_time": int(candle[0]), "open": float(candle[1]),
                        "high": float(candle[2]), "low": float(candle[3]),
                        "close": float(candle[4]), "close_time": int(candle[6]),
                    })
                except (IndexError, TypeError, ValueError):
                    continue
        except Exception:
            mark_price_candles = []
        # Contract-price OHLC is an independent, lower-resolution replay source.
        # Keep it separate from aggregate trades; never manufacture tick samples
        # from candle OHLC values or silently mix the two resolutions.
        contract_price_candles = []
        try:
            raw_contract = await client._public_get("/fapi/v1/klines", {
                "symbol": sym, "interval": "1m", "startTime": start,
                "endTime": end, "limit": 1000,
            })
            for candle in raw_contract if isinstance(raw_contract, list) else []:
                try:
                    contract_price_candles.append({
                        "open_time": int(candle[0]), "open": float(candle[1]),
                        "high": float(candle[2]), "low": float(candle[3]),
                        "close": float(candle[4]), "close_time": int(candle[6]),
                    })
                except (IndexError, TypeError, ValueError):
                    continue
        except Exception:
            contract_price_candles = []
    except Exception as exc:
        raise HTTPException(502, f"Binance replay history unavailable: {type(exc).__name__}") from exc
    all_samples = []
    for item in points if isinstance(points, list) else []:
        try:
            all_samples.append({"time": int(item["T"]), "price": float(item["p"]), "quantity": float(item["q"])})
        except (KeyError, TypeError, ValueError):
            continue
    # Metrics and trade evidence are always calculated strictly entry-to-exit.
    trade_samples = _filter_replay_samples(all_samples, entry_time=entry_time, exit_time=exit_time)
    extended_samples = (sorted((point for point in all_samples
                                if max(0, int(entry_time or start) - 5000) <= point["time"] <= exit_time + 5000),
                               key=lambda point: point["time"])
                        if extended and entry_time else trade_samples)
    calculation_start = int(entry_time) if entry_time else start
    adverse = [((entry_price-p["price"])/entry_price*100 if side == "LONG"
                else (p["price"]-entry_price)/entry_price*100) for p in trade_samples] if entry_price else []
    favorable = [((p["price"]-entry_price)/entry_price*100 if side == "LONG"
                  else (entry_price-p["price"])/entry_price*100) for p in trade_samples] if entry_price else []
    return {"symbol": sym, "side": side, "entry_price": entry_price, "entry_available": bool(entry_time and entry_price),
            "exit_price": exit_price, "entry_time": entry_time, "exit_time": exit_time, "points": extended_samples,
            "trade_points": trade_samples, "extended": bool(extended and entry_time),
            "extended_window_start": max(0, int(entry_time)-5000) if extended and entry_time else entry_time,
            "extended_window_end": exit_time+5000 if extended and entry_time else exit_time,
            **exit_classification, "exit_order_id": exit_order_id if isinstance(exit_order_id, str) else None,
            "max_adverse_pct": max(0.0, max(adverse, default=0.0)) if entry_price else None,
            "max_favorable_pct": max(0.0, max(favorable, default=0.0)) if entry_price else None,
            "protective_orders": protective,
            "mark_price_candles": mark_price_candles,
            "mark_price_source": "BINANCE_MARK_PRICE_1M_OHLC" if mark_price_candles else "UNAVAILABLE",
            "mark_price_resolution": "1m",
            "contract_price_candles": contract_price_candles,
            "contract_price_source": "BINANCE_CONTRACT_KLINES_1M_OHLC" if contract_price_candles else "UNAVAILABLE",
            "contract_price_resolution": "1m",
            "replay_diagnostics": {
                "aggregate_trade_status": "AVAILABLE" if trade_samples else "NO_AGGREGATE_TRADES_IN_WINDOW",
                "contract_candle_status": "AVAILABLE" if contract_price_candles else "UNAVAILABLE",
                "mark_candle_status": "AVAILABLE" if mark_price_candles else "UNAVAILABLE",
                "protection_status": ("ENTRY_ID_MISSING" if not entry_order_id else
                                      "MATCHED" if protective else "NO_MATCHING_ENTRY_PROTECTION"),
            },
            "protection_scope": "ENTRY_SPECIFIC" if entry_order_id else "UNAVAILABLE_ENTRY_ID",
            "entry_order_id": entry_order_id, "sample_count": len(trade_samples),
            "display_sample_count": len(extended_samples),
            "sample_source": "BINANCE_AGG_TRADES_POST_ENTRY",
            "calculation_window_start": calculation_start,
            "truncated": len(all_samples) >= 1000}


@router.get("/diagnostics")
async def replay_gateway_diagnostics(
    x_control_token: str | None = Header(default=None),
):
    """Run bounded, read-only end-to-end checks using the backend's own control secret."""
    control_auth(x_control_token)
    token = os.getenv("CONTROL_API_TOKEN", "").strip()
    if not token:
        raise HTTPException(503, "Control token is not configured.")

    # Use the known Render service origin rather than the incoming Host header.
    base = "https://orderflow-scalper.onrender.com"
    headers = {"x-control-token": token}
    results: dict = {
        "mode": "READ_ONLY",
        "origin": base,
        "checks": {},
        "trade_count": 0,
        "chart": {"attempted": False},
    }
    timeout = httpx.Timeout(25.0, connect=10.0)
    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=False) as client:
            # Confirm that the public gateway rejects requests without credentials.
            unauth = await client.get(f"{base}/api/trade-replay/signed-links")
            results["checks"]["unauthenticated_rejected"] = {
                "passed": unauth.status_code in (401, 403),
                "status_code": unauth.status_code,
            }

            access = await client.get(
                f"{base}/api/trade-replay/signed-links", headers=headers
            )
            results["checks"]["authenticated_gateway"] = {
                "passed": access.status_code == 200,
                "status_code": access.status_code,
            }
            if access.status_code != 200:
                results["overall"] = "FAILED"
                return results

            access_data = access.json()
            results["access_mode"] = access_data.get("access_mode")
            trades_url = access_data.get("trades_endpoint")
            chart_url = access_data.get("chart_endpoint")
            if not trades_url or not chart_url:
                results["checks"]["stable_endpoint_urls"] = {"passed": False}
                results["overall"] = "FAILED"
                return results
            results["checks"]["stable_endpoint_urls"] = {"passed": True}

            trades_response = await client.get(trades_url, headers=headers)
            results["checks"]["trade_history"] = {
                "passed": trades_response.status_code == 200,
                "status_code": trades_response.status_code,
            }
            if trades_response.status_code != 200:
                results["overall"] = "FAILED"
                return results

            payload = trades_response.json()
            trades = payload.get("trades", []) if isinstance(payload, dict) else []
            results["trade_count"] = len(trades) if isinstance(trades, list) else 0
            results["trade_source"] = payload.get("source") if isinstance(payload, dict) else None
            candidate = next((
                row for row in trades
                if isinstance(row, dict)
                and row.get("symbol") and row.get("side") in ("LONG", "SHORT")
                and row.get("exit_time") and row.get("exit_price")
            ), None)

            if candidate is None:
                results["chart"] = {
                    "attempted": False,
                    "reason": "No usable trade record was returned in the default 24-hour window.",
                }
                results["overall"] = (
                    "PASSED_NO_TRADE_FOR_CHART" if results["trade_count"] == 0
                    else "PARTIAL_NO_CHART_CANDIDATE"
                )
                return results

            params = {
                "symbol": candidate["symbol"],
                "side": candidate["side"],
                "exit_time": candidate["exit_time"],
                "exit_price": candidate["exit_price"],
            }
            if candidate.get("entry_time"):
                params["entry_time"] = candidate["entry_time"]
            if candidate.get("entry_price"):
                params["entry_price"] = candidate["entry_price"]
            if candidate.get("entry_order_id"):
                params["entry_order_id"] = candidate["entry_order_id"]

            chart_response = await client.get(
                chart_url, params=params, headers=headers
            )
            chart_ok = chart_response.status_code == 200
            chart_summary = {"attempted": True, "passed": chart_ok,
                             "status_code": chart_response.status_code}
            if chart_ok:
                chart_data = chart_response.json()
                chart_summary.update({
                    "symbol": chart_data.get("symbol"),
                    "side": chart_data.get("side"),
                    "sample_count": chart_data.get("sample_count", 0),
                    "mark_price_candle_count": len(chart_data.get("mark_price_candles", [])),
                    "contract_price_candle_count": len(chart_data.get("contract_price_candles", [])),
                    "protective_order_count": len(chart_data.get("protective_orders", [])),
                })
            results["chart"] = chart_summary
            results["overall"] = "PASSED" if chart_ok and results["checks"]["unauthenticated_rejected"]["passed"] else "FAILED"
            return results
    except httpx.TimeoutException:
        results["overall"] = "FAILED"
        results["error"] = "Internal diagnostic request timed out."
        return results
    except httpx.RequestError as exc:
        results["overall"] = "FAILED"
        results["error"] = f"Internal diagnostic network error: {type(exc).__name__}"
        return results
    except Exception as exc:
        results["overall"] = "FAILED"
        results["error"] = f"Diagnostic failed: {type(exc).__name__}"
        return results
