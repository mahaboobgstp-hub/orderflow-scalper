"""Read-only, exchange-authoritative trade replay. No Supabase or persistent disk dependency."""
from __future__ import annotations
import time
from fastapi import APIRouter, Header, HTTPException, Query, Request
from app.services.operator_control import _auth as control_auth

router = APIRouter(prefix="/api/trade-replay", tags=["trade-replay"])

def _client(request: Request, token: str | None):
    control_auth(token)
    service = getattr(request.app.state, "demo_order_service", None)
    client = getattr(service, "client", None)
    if client is None:
        raise HTTPException(503, "Binance Demo history client is unavailable.")
    return client

@router.get("/trades")
async def replay_trades(request: Request, x_control_token: str | None = Header(default=None),
                        start_ms: int = Query(default=0, ge=0),
                        end_ms: int = Query(default=0, ge=0),
                        symbol: str | None = Query(default=None, max_length=30)):
    client = _client(request, x_control_token)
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
        by_id = {str(o.get("orderId")): o for o in orders if isinstance(o, dict)}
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
            rows.append({
                "id": f"{sym}:{fill.get('id')}", "symbol": sym,
                "side": "LONG" if not close_buyer else "SHORT",
                "entry_price": float(entry.get("price") or 0) if entry else None,
                "exit_price": float(fill.get("price") or 0),
                "entry_time": int(entry.get("time") or 0) if entry else None,
                "exit_time": close_time, "quantity": close_qty, "realized_pnl": pnl,
                "exit_order_type": order.get("type"), "exit_order_id": fill.get("orderId"),
                "entry_trade_id": entry.get("id") if entry else None,
                "exit_trade_id": fill.get("id"), "entry_missing": entry is None,
            })
    rows.sort(key=lambda x: x["exit_time"], reverse=True)
    return {"source": "BINANCE_FUTURES_DEMO_USER_TRADES", "persistent_storage": False,
            "window_start_ms": start_ms, "window_end_ms": end_ms, "trades": rows[:500]}

@router.get("/chart")
async def replay_chart(request: Request, x_control_token: str | None = Header(default=None),
                       symbol: str = Query(min_length=3, max_length=30),
                       exit_time: int = Query(ge=1),
                       exit_price: float = Query(gt=0),
                       side: str = Query(pattern="^(LONG|SHORT)$"),
                       entry_time: int | None = Query(default=None, ge=1),
                       entry_price: float | None = Query(default=None, gt=0)):
    client = _client(request, x_control_token)
    if entry_time and exit_time <= entry_time:
        raise HTTPException(400, "Exit time must be later than entry time.")
    if entry_time and exit_time - entry_time > 6 * 60 * 60 * 1000:
        raise HTTPException(400, "Replay duration must be no longer than six hours.")
    sym = client._validate_symbol(symbol)
    # If entry reconstruction failed, still provide a useful exit-centred replay.
    start = max(0, (entry_time - 5000) if entry_time else (exit_time - 15 * 60 * 1000))
    end = exit_time + 5000
    try:
        points = await client._public_get("/fapi/v1/aggTrades", {
            "symbol": sym, "startTime": start, "endTime": end, "limit": 1000})
        history_start = max(0, start-60000)
        history_end = min(int(time.time()*1000), exit_time+60000)
        import asyncio
        orders, algo_orders = await asyncio.gather(
            client.get_all_orders(symbol=sym, start_time_ms=history_start,
                                  end_time_ms=history_end, limit=1000),
            client.get_all_algo_orders(symbol=sym, start_time_ms=history_start,
                                       end_time_ms=history_end, limit=1000),
        )
        orders = list(orders) + list(algo_orders)
    except Exception as exc:
        raise HTTPException(502, f"Binance replay history unavailable: {type(exc).__name__}") from exc
    samples = []
    for item in points if isinstance(points, list) else []:
        try:
            samples.append({"time": int(item["T"]), "price": float(item["p"]), "quantity": float(item["q"])})
        except (KeyError, TypeError, ValueError):
            continue
    samples = [x for x in samples if start <= x["time"] <= exit_time]
    if not samples:
        samples = [{"time": exit_time, "price": exit_price, "quantity": 0}]
    protective = []
    for order in orders:
        typ = str(order.get("type") or "").upper()
        if "STOP" in typ or "TAKE_PROFIT" in typ:
            try:
                protective.append({"type": typ, "price": float(order.get("stopPrice") or 0),
                                   "status": order.get("status"), "order_id": order.get("orderId")})
            except (TypeError, ValueError):
                pass
    adverse = [((entry_price-p["price"])/entry_price*100 if side == "LONG"
                else (p["price"]-entry_price)/entry_price*100) for p in samples] if entry_price else []
    favorable = [((p["price"]-entry_price)/entry_price*100 if side == "LONG"
                  else (entry_price-p["price"])/entry_price*100) for p in samples] if entry_price else []
    return {"symbol": sym, "side": side, "entry_price": entry_price, "entry_available": bool(entry_time and entry_price),
            "exit_price": exit_price, "entry_time": entry_time, "exit_time": exit_time, "points": samples,
            "max_adverse_pct": max(0.0, max(adverse, default=0.0)) if entry_price else None,
            "max_favorable_pct": max(0.0, max(favorable, default=0.0)) if entry_price else None,
            "protective_orders": protective, "sample_count": len(samples),
            "sample_source": "BINANCE_AGG_TRADES", "truncated": len(samples) >= 1000}
