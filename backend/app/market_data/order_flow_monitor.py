"""Isolated, read-only Binance Futures Demo/production order-flow monitor."""
import asyncio
import time
from collections import deque
from typing import Any

from app.market_data.backend_stream import BinanceOrderBookStream

ENVIRONMENTS = {
    "demo": {
        "rest": "https://demo-fapi.binance.com",
        "ws": "wss://demo-fstream.binance.com",
        "label": "BINANCE_FUTURES_DEMO",
    },
    "live": {
        "rest": "https://fapi.binance.com",
        "ws": "wss://fstream.binance.com",
        "label": "BINANCE_FUTURES_LIVE_PUBLIC",
    },
}


class OrderFlowMonitor:
    """Owns separate environment streams; never publishes into the trading engine."""

    def __init__(self):
        self._streams: dict[str, BinanceOrderBookStream] = {}
        self._trades: dict[str, deque] = {}
        self._lock = asyncio.Lock()
        self._symbols: dict[str, str] = {}
        self._previous_books: dict[str, dict[str, float]] = {}
        # A compact 250 ms OHLC/flow tape supports Flow's five-second entry
        # predictors without retaining an unbounded raw aggTrade stream.
        self._price_samples: dict[str, deque] = {}

    async def select(self, environment: str, symbol: str) -> dict[str, Any]:
        env = str(environment).lower()
        pair = str(symbol).upper().strip()
        if env not in ENVIRONMENTS:
            raise ValueError("Environment must be demo or live.")
        if not pair.endswith("USDT") or not pair.isalnum() or len(pair) > 24:
            raise ValueError("Select a valid Binance USD-M USDT perpetual symbol.")
        async with self._lock:
            current = self._streams.get(env)
            if current and self._symbols.get(env) == pair:
                return await self.status(env)
            if current:
                await current.stop()
            # Time-bounded rolling tape: do not truncate busy symbols by event count.
            tape = deque()
            samples = deque(maxlen=1200)
            cfg = ENVIRONMENTS[env]

            def on_trade(event):
                try:
                    price = float(event["p"])
                    qty = float(event["q"])
                    timestamp = int(event.get("T") or time.time() * 1000)
                    if price <= 0 or qty <= 0:
                        return
                    # Binance aggTrade m=true means buyer was maker, hence seller taker.
                    aggressor = "SELL" if event.get("m") is True else "BUY"
                    quote = price * qty
                    tape.append({
                        "price": price, "quantity": qty, "quote_quantity": quote,
                        "aggressor": aggressor, "timestamp_ms": timestamp,
                        "trade_id": event.get("a"),
                    })
                    bucket_ms = timestamp // 250 * 250
                    if not samples:
                        samples.append({
                            "timestamp_ms": bucket_ms, "open": price, "high": price,
                            "low": price, "close": price,
                            "buy_quote_usdt": quote if aggressor == "BUY" else 0.0,
                            "sell_quote_usdt": quote if aggressor == "SELL" else 0.0,
                            "trade_count": 1,
                        })
                    elif bucket_ms == samples[-1]["timestamp_ms"]:
                        row = samples[-1]
                        row["high"] = max(float(row["high"]), price)
                        row["low"] = min(float(row["low"]), price)
                        row["close"] = price
                        row["buy_quote_usdt"] += quote if aggressor == "BUY" else 0.0
                        row["sell_quote_usdt"] += quote if aggressor == "SELL" else 0.0
                        row["trade_count"] += 1
                    elif bucket_ms > samples[-1]["timestamp_ms"]:
                        prior_price = float(samples[-1]["close"])
                        missing = (bucket_ms - samples[-1]["timestamp_ms"]) // 250 - 1
                        if missing > samples.maxlen:
                            samples.clear()
                        else:
                            for offset in range(1, int(missing) + 1):
                                carry = prior_price
                                samples.append({
                                    "timestamp_ms": samples[-1]["timestamp_ms"] + 250,
                                    "open": carry, "high": carry, "low": carry, "close": carry,
                                    "buy_quote_usdt": 0.0, "sell_quote_usdt": 0.0,
                                    "trade_count": 0,
                                })
                        samples.append({
                            "timestamp_ms": bucket_ms, "open": price, "high": price,
                            "low": price, "close": price,
                            "buy_quote_usdt": quote if aggressor == "BUY" else 0.0,
                            "sell_quote_usdt": quote if aggressor == "SELL" else 0.0,
                            "trade_count": 1,
                        })
                    cutoff_ms = timestamp - 30000
                    while tape and int(tape[0].get("timestamp_ms") or 0) < cutoff_ms:
                        tape.popleft()
                except (KeyError, TypeError, ValueError, OverflowError):
                    return

            stream = BinanceOrderBookStream(
                symbol=pair,
                snapshot_limit=1000,
                stale_after_seconds=3.0,
                on_trade=on_trade,
                rest_base_url=cfg["rest"],
                websocket_base_url=cfg["ws"],
                max_book_levels=1000,
            )
            self._trades[env] = tape
            self._price_samples[env] = samples
            self._streams[env] = stream
            self._symbols[env] = pair
            await stream.start()
        return await self.status(env)

    async def status(self, environment: str) -> dict[str, Any]:
        env = str(environment).lower()
        stream = self._streams.get(env)
        if env not in ENVIRONMENTS:
            raise ValueError("Environment must be demo or live.")
        if not stream:
            return {"environment": env, "connected": False, "synchronized": False,
                    "stale": True, "status": "NOT_STARTED"}
        result = await stream.get_status()
        return {"environment": env, "venue": ENVIRONMENTS[env]["label"],
                **result, "depth_capacity": 1000,
                "execution_enabled": False, "read_only": True}

    @staticmethod
    def _depth_metrics(book: dict[str, Any], levels: int) -> dict[str, Any]:
        bids = book.get("bids", [])[:levels]
        asks = book.get("asks", [])[:levels]
        bid_qty = sum(float(x[1]) for x in bids)
        ask_qty = sum(float(x[1]) for x in asks)
        bid_usd = sum(float(x[0]) * float(x[1]) for x in bids)
        ask_usd = sum(float(x[0]) * float(x[1]) for x in asks)
        total = bid_qty + ask_qty
        return {
            "levels_requested": levels, "bid_levels": len(bids), "ask_levels": len(asks),
            "bid_quantity": bid_qty, "ask_quantity": ask_qty,
            "bid_notional_usdt": bid_usd, "ask_notional_usdt": ask_usd,
            "bid_share_pct": (bid_qty / total * 100) if total else None,
            "imbalance_pct": ((bid_qty - ask_qty) / total * 100) if total else None,
        }

    async def snapshot(self, environment: str, symbol: str, *, include_price_samples: bool = False) -> dict[str, Any]:
        env = str(environment).lower()
        pair = str(symbol).upper().strip()
        await self.select(env, pair)
        stream = self._streams[env]
        status = await stream.get_status()
        book = await stream.get_order_book(depth=1000)
        if book is None:
            return {
                "environment": env, "symbol": pair, "venue": ENVIRONMENTS[env]["label"],
                "feed": status, "book_ready": False, "read_only": True,
                "execution_enabled": False,
                "message": "Waiting for a synchronized, fresh REST/WebSocket depth bridge.",
            }
        bids, asks = book["bids"], book["asks"]
        best_bid = float(bids[0][0]) if bids else None
        best_ask = float(asks[0][0]) if asks else None
        mid = (best_bid + best_ask) / 2 if best_bid and best_ask else None
        # Compare visible depth levels with the previous snapshot. A level
        # disappearing from the visible book is only a book change; it is not
        # evidence that the resting order was executed.
        previous = self._previous_books.get(env, {})
        current = {}
        for side, levels in (("BID", bids), ("ASK", asks)):
            for level_price, level_qty in levels:
                level_price = float(level_price)
                level_qty = float(level_qty)
                current[f"{side}:{level_price}"] = {
                    "side": side,
                    "price": level_price,
                    "quantity": level_qty,
                    "notional_usdt": level_price * level_qty,
                }
        wall_changes = []
        for side in ("BID", "ASK"):
            candidates = [v for v in current.values() if v["side"] == side]
            candidates.sort(key=lambda item: item["notional_usdt"], reverse=True)
            for level in candidates[:5]:
                key = f"{side}:{level['price']}"
                prior = previous.get(key)
                if prior is None:
                    change = "NEW"
                    delta_quantity = None
                else:
                    delta_quantity = level["quantity"] - prior["quantity"]
                    if abs(delta_quantity) < 1e-12:
                        change = "UNCHANGED"
                    elif delta_quantity > 0:
                        change = "INCREASED"
                    else:
                        change = "DECREASED"
                wall_changes.append({**level, "change": change,
                                     "delta_quantity": delta_quantity})
        self._previous_books[env] = current

        tape = list(self._trades.get(env, []))
        now_ms = int(time.time() * 1000)
        # Retain a time window, not a fixed number of trades.
        tape = [t for t in tape if 0 <= now_ms - int(t["timestamp_ms"]) <= 30000]
        tape.sort(key=lambda item: int(item["timestamp_ms"]))
        recent = [t for t in tape if now_ms - t["timestamp_ms"] <= 15000]
        buys = sum(t["quantity"] for t in recent if t["aggressor"] == "BUY")
        sells = sum(t["quantity"] for t in recent if t["aggressor"] == "SELL")
        buy_quote = sum(t["quote_quantity"] for t in recent if t["aggressor"] == "BUY")
        sell_quote = sum(t["quote_quantity"] for t in recent if t["aggressor"] == "SELL")
        delta = buys - sells
        cvd = sum((t["quantity"] if t["aggressor"] == "BUY" else -t["quantity"]) for t in tape)
        absorption = "INSUFFICIENT_DATA"
        if len(recent) >= 20 and mid and len(tape) >= 2:
            start_candidates = [t for t in recent if t["timestamp_ms"] <= now_ms - 10000]
            if start_candidates:
                start_price = start_candidates[0]["price"]
                move_pct = abs((mid - start_price) / start_price) * 100 if start_price else 0
                gross = buys + sells
                delta_share = abs(delta) / gross if gross else 0
                if move_pct <= 0.02 and delta_share >= 0.25:
                    absorption = "POSSIBLE_BUY_ABSORPTION" if delta < 0 else "POSSIBLE_SELL_ABSORPTION"
                else:
                    absorption = "NO_CLEAR_ABSORPTION"
        return {
            "environment": env, "venue": ENVIRONMENTS[env]["label"], "symbol": pair,
            "feed": status, "book_ready": True, "read_only": True, "execution_enabled": False,
            "price": recent[-1]["price"] if recent else mid, "mid_price": mid,
            "best_bid": best_bid, "best_ask": best_ask,
            "best_bid_quantity": float(bids[0][1]) if bids else None,
            "best_ask_quantity": float(asks[0][1]) if asks else None,
            "bid_levels": [[float(p), float(q)] for p, q in bids[:10]],
            "ask_levels": [[float(p), float(q)] for p, q in asks[:10]],
            "spread": (best_ask - best_bid) if best_bid is not None and best_ask is not None else None,
            "spread_bps": ((best_ask - best_bid) / mid * 10000) if mid else None,
            "depth": {str(n): self._depth_metrics(book, n) for n in (10, 100, 1000)},
            "trade_flow_15s": {"aggressive_buy_qty": buys, "aggressive_sell_qty": sells,
                               "aggressive_buy_usdt": buy_quote, "aggressive_sell_usdt": sell_quote,
                               "delta": delta, "delta_usdt": buy_quote - sell_quote,
                               "trade_count": len(recent)},
            "cvd_quantity": cvd, "absorption_watch": absorption,
            "liquidity_wall_changes": wall_changes,
            "recent_trades": recent,
            **({
                "price_samples_250ms": list(self._price_samples.get(env, [])),
                "price_sample_interval_ms": 250,
                "price_sample_history_ms": 300000,
            } if include_price_samples else {}),
            "trade_window_start_ms": now_ms - 15000,
            "trade_window_end_ms": now_ms,
            "trade_window_retention_ms": 30000,
            "trade_window_mode": "TIME_BOUNDED_DYNAMIC_COUNT",
            "captured_at_ms": now_ms,
            "notes": ["Order-book quantities are displayed resting liquidity, not executed volume.",
                      "Absorption is a heuristic watch, not a confirmed signal.",
                      "Demo and production market data can differ; compare them, do not assume identity."],
        }

    async def stop(self):
        for stream in list(self._streams.values()):
            await stream.stop()
        self._streams.clear()
        self._trades.clear()
        self._symbols.clear()
        self._previous_books.clear()
        self._price_samples.clear()
