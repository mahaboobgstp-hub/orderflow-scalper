"""Independent Binance Futures Demo Momentum Survival exit executor.

This process owns its own Binance account scan, market-data subscriptions,
decision state and reduce-only close lifecycle. It does not call Flow,
Five-Equation entry engines, the timer executor, or Supabase.
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
import secrets
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Header, HTTPException

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.momentum_survival_execution import (
    MomentumSurvivalConfig,
    MomentumSurvivalExecutionEngine,
    MomentumSurvivalExecutionState,
)
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder

logger = logging.getLogger("momentum-survival-executor")
TOKEN = os.getenv("MOMENTUM_SURVIVAL_EXECUTOR_TOKEN", "")
ENABLED = os.getenv("MOMENTUM_SURVIVAL_EXECUTION_ENABLED", "false").lower() in {"1", "true", "yes", "on"}
SCAN_SECONDS = max(0.5, min(5.0, float(os.getenv("MOMENTUM_SURVIVAL_SCAN_SECONDS", "1"))))
MAX_SYMBOLS = max(1, min(800, int(os.getenv("MOMENTUM_SURVIVAL_MAX_SYMBOLS", "800"))))


class IndependentMomentumSurvivalExecutor:
    """Independent account-wide monitor. All closes are reduce-only and verified."""

    def __init__(self, client: BinanceDemoClient):
        self.client = client
        self.engine = MomentumSurvivalExecutionEngine(MomentumSurvivalConfig())
        self.enabled = ENABLED
        self.positions: dict[str, dict[str, Any]] = {}
        self.states: dict[str, MomentumSurvivalExecutionState] = {}
        self.books: dict[str, dict[str, Any]] = {}
        self.trades: dict[str, deque] = defaultdict(lambda: deque(maxlen=512))
        self.pressure_history: dict[str, deque] = defaultdict(lambda: deque(maxlen=80))
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._task: asyncio.Task | None = None
        self._stopping = False
        self._last_scan_ms = 0
        self._scan_errors = 0
        self._close_count = 0
        self._last_error: str | None = None
        self._last_decisions: dict[str, dict[str, Any]] = {}

    def ingest_book(self, book: dict[str, Any]) -> None:
        symbol = str(book.get("symbol") or "").upper()
        bids, asks = book.get("bids"), book.get("asks")
        if not symbol.endswith("USDT") or not isinstance(bids, list) or not isinstance(asks, list) or not bids or not asks:
            return
        try:
            bid_rows = [(float(x[0]), float(x[1])) for x in bids[:10]]
            ask_rows = [(float(x[0]), float(x[1])) for x in asks[:10]]
            if not all(math.isfinite(p) and math.isfinite(q) and p > 0 and q >= 0 for p, q in bid_rows + ask_rows):
                return
            if bid_rows[0][0] >= ask_rows[0][0]:
                return
        except (TypeError, ValueError, IndexError, OverflowError):
            return
        self.books[symbol] = {
            "bids": bid_rows, "asks": ask_rows,
            "ts": int(book.get("received_at_ms") or time.time() * 1000),
            "mid": (bid_rows[0][0] + ask_rows[0][0]) / 2,
        }

    def ingest_trade(self, trade: dict[str, Any]) -> None:
        symbol = str(trade.get("s") or trade.get("symbol") or "").upper()
        if not symbol.endswith("USDT"):
            return
        try:
            qty = float(trade.get("q", trade.get("quantity")))
            ts = int(trade.get("T", trade.get("timestamp_ms")) or time.time() * 1000)
            buyer_maker = trade.get("m", trade.get("buyer_is_maker"))
            if not math.isfinite(qty) or qty <= 0 or not isinstance(buyer_maker, bool):
                return
        except (TypeError, ValueError, OverflowError):
            return
        self.trades[symbol].append((ts, qty, buyer_maker))

    @staticmethod
    def _safe_rate(events: list[tuple[int, float, bool]], now: int, *, buyer_maker: bool, window_ms: int = 5000) -> float:
        cutoff = now - window_ms
        return sum(q for ts, q, maker in events if cutoff <= ts <= now and maker is buyer_maker) / (window_ms / 1000)

    def _evidence(self, symbol: str, side: str, now: int) -> dict[str, Any] | None:
        book = self.books.get(symbol)
        if not book or now - book["ts"] > 1200:
            return None
        events = list(self.trades[symbol])
        if not events or now - events[-1][0] > 2500:
            return None
        long_position = side == "BUY"
        support = book["bids"] if long_position else book["asks"]
        opposing_market = self._safe_rate(events, now, buyer_maker=long_position)
        supportive_market = self._safe_rate(events, now, buyer_maker=not long_position)
        support_qty = sum(q for _, q in support[:5])
        previous = getattr(self, "_last_support", {}).get(symbol) if hasattr(self, "_last_support") else None
        if not hasattr(self, "_last_support"):
            self._last_support = {}
        add_rate = max(0.0, support_qty - previous[0]) / max(0.001, (now - previous[1]) / 1000) if previous else 0.0
        self._last_support[symbol] = (support_qty, now)
        total_depth = sum(q for _, q in book["bids"][:5]) + sum(q for _, q in book["asks"][:5])
        imbalance = (sum(q for _, q in book["bids"][:5]) - sum(q for _, q in book["asks"][:5])) / max(total_depth, 1e-12)
        aggressive_buy = self._safe_rate(events, now, buyer_maker=False)
        aggressive_sell = self._safe_rate(events, now, buyer_maker=True)
        # Keep OFI in exchange BUY-positive convention. Position-side alignment
        # is applied only to survival states, not to the regression coefficient.
        raw_pressure = aggressive_buy - aggressive_sell + imbalance * max(total_depth, 1e-9)
        aligned_pressure = raw_pressure if long_position else -raw_pressure
        history = self.pressure_history[symbol]
        history.append((now, raw_pressure, book["mid"]))
        if len(history) < 8:
            return None
        aligned = [p if long_position else -p for _, p, _ in history]
        signs = [1 if x > 0 else -1 if x < 0 else 0 for x in aligned]
        flips = sum(1 for a, b in zip(signs, signs[1:]) if a and b and a != b)
        stays = sum(1 for a, b in zip(signs, signs[1:]) if a and b and a == b)
        span_s = max(1.0, (history[-1][0] - history[0][0]) / 1000)
        flip_rate = flips / span_s
        stay_rate = stays / span_s
        adverse_samples = sum(1 for x in aligned[-8:] if x < 0)
        hazard_pressure = adverse_samples / 8
        adverse_events = [ts for ts, qty, maker in events if now - 5000 <= ts <= now and maker is long_position]
        own_events = [ts for ts, qty, maker in events if now - 5000 <= ts <= now and maker is not long_position]
        ofi = raw_pressure / max(total_depth, 1e-9)
        prices = [p for _, _, p in history]
        impacts = [((prices[i] - prices[i-1]) / prices[i-1]) * 10000 for i in range(1, len(prices))]
        raw_ofi_history = [(-x if not long_position else x) for x in aligned]
        ofi_changes = [raw_ofi_history[i] - raw_ofi_history[i-1] for i in range(1, len(raw_ofi_history))]
        beta = 0.0
        if len(impacts) >= 3 and len(ofi_changes) == len(impacts):
            xbar, ybar = sum(ofi_changes)/len(ofi_changes), sum(impacts)/len(impacts)
            denom = sum((x-xbar)**2 for x in ofi_changes)
            if denom > 1e-12:
                beta = sum((x-xbar)*(y-ybar) for x,y in zip(ofi_changes,impacts))/denom
        # Signed beta and OFI are both oriented to the position direction.
        return {
            "captured_at_ms": now, "ofi": ofi, "ofi_beta": beta,
            "opposing_queue_qty": support_qty,
            "opposing_market_rate": opposing_market,
            "opposing_limit_add_rate": add_rate,
            "current_to_opposite_rate": flip_rate,
            "opposite_to_current_rate": stay_rate,
            "hazard_base_rate": max(0.001, flip_rate),
            "hazard_pressure": hazard_pressure,
            "opposing_event_alpha": 0.25,
            "own_event_alpha": 0.25,
            "opposing_event_times_ms": adverse_events,
            "own_event_times_ms": own_events,
            "consecutive_sample_count": min(len(history), 80),
        }

    async def _positions_snapshot(self) -> list[dict[str, Any]]:
        rows = await self.client.get_position_risk()
        active = []
        for row in rows:
            try:
                amount = float(row.get("positionAmt", 0))
                entry = float(row.get("entryPrice", 0))
                symbol = str(row.get("symbol") or "").upper()
            except (TypeError, ValueError, OverflowError):
                continue
            if symbol.endswith("USDT") and math.isfinite(amount) and math.isfinite(entry) and abs(amount) > 1e-12 and entry > 0:
                active.append({"symbol": symbol, "amount": amount, "entry_price": entry,
                               "side": "BUY" if amount > 0 else "SELL", "quantity": abs(amount)})
        return active

    async def _close(self, position: dict[str, Any], decision: dict[str, Any]) -> dict[str, Any]:
        symbol, side = position["symbol"], position["side"]
        async with self._locks[symbol]:
            fresh = await self.client.get_position_risk(symbol=symbol)
            matches = [r for r in fresh if str(r.get("symbol", "")).upper() == symbol]
            if len(matches) != 1:
                raise BinanceDemoError("Cannot uniquely identify position before close")
            amount = float(matches[0].get("positionAmt", 0))
            if abs(amount) <= 1e-12:
                return {"status": "ALREADY_FLAT", "verified_flat": True}
            if (amount > 0) != (side == "BUY"):
                raise BinanceDemoError("Position direction changed before close; refusing close")
            close_side = "SELL" if amount > 0 else "BUY"
            digest = __import__("hashlib").sha256(f"{symbol}:{side}:{int(position['entry_price']*1e8)}".encode()).hexdigest()[:24]
            client_id = f"msv{digest}"
            try:
                await self.client.close_position_market_order(
                    symbol=symbol, position_side="LONG" if amount > 0 else "SHORT",
                    side=close_side, quantity=abs(amount), client_order_id=client_id,
                )
            except Exception as submit_error:
                # A timed-out POST may have reached Binance. Never blindly retry;
                # reconcile the authoritative position before deciding the result.
                after_ambiguous = await self.client.get_position_risk(symbol=symbol)
                ambiguous_rows = [r for r in after_ambiguous if str(r.get("symbol", "")).upper() == symbol]
                ambiguous_amount = float(ambiguous_rows[0].get("positionAmt", 0)) if len(ambiguous_rows) == 1 else float("nan")
                if not math.isfinite(ambiguous_amount) or abs(ambiguous_amount) > 1e-12:
                    raise submit_error
            after = await self.client.get_position_risk(symbol=symbol)
            remain = [r for r in after if str(r.get("symbol", "")).upper() == symbol]
            remaining = float(remain[0].get("positionAmt", 0)) if len(remain) == 1 else 0.0
            if abs(remaining) > 1e-12:
                raise BinanceDemoError(f"Close not verified; remaining positionAmt={remaining}")
            # Cancel sibling protective orders only after Binance confirms flat.
            cleanup = {"standard_cancelled": 0, "algo_cancelled": 0, "errors": []}
            try:
                orders = await self.client.get_open_orders(symbol=symbol)
                close_side = "SELL" if side == "BUY" else "BUY"
                for order in orders:
                    order_side = str(order.get("side") or "").upper()
                    order_type = str(order.get("type") or order.get("origType") or "").upper()
                    reduce_only = str(order.get("reduceOnly", "")).lower() == "true"
                    protective = reduce_only or order_type in {"STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}
                    if order_side != close_side or not protective:
                        continue
                    try:
                        if order.get("algoId") is not None:
                            await self.client.cancel_algo_order(symbol=symbol, algo_id=order["algoId"])
                            cleanup["algo_cancelled"] += 1
                        elif order.get("orderId") is not None:
                            await self.client.cancel_order(symbol=symbol, order_id=order["orderId"])
                            cleanup["standard_cancelled"] += 1
                    except Exception as cancel_error:
                        cleanup["errors"].append(f"{type(cancel_error).__name__}:{str(cancel_error)[:100]}")
            except Exception as cleanup_error:
                cleanup["errors"].append(f"{type(cleanup_error).__name__}:{str(cleanup_error)[:100]}")
            self._close_count += 1
            logger.warning("MOMENTUM_SURVIVAL_CLOSE_VERIFIED symbol=%s side=%s reason=%s score=%s cleanup=%s",
                           symbol, side, decision.get("reason"), decision.get("composite_deterioration_score"), cleanup)
            return {"status": "CLOSED_VERIFIED", "verified_flat": True, "client_order_id": client_id,
                    "sibling_order_cleanup": cleanup}

    async def scan_once(self) -> None:
        positions = await self._positions_snapshot()
        now = int(time.time() * 1000)
        self._last_scan_ms = now
        live_symbols = {p["symbol"] for p in positions}
        self.positions = {p["symbol"]: p for p in positions}
        for symbol in list(self.states):
            if symbol not in live_symbols:
                self.states.pop(symbol, None)
        for p in positions:
            symbol, side = p["symbol"], p["side"]
            state = self.states.get(symbol)
            if state is None or state.side != side:
                state = MomentumSurvivalExecutionState(symbol=symbol, side=side, entry_price=p["entry_price"])
                self.states[symbol] = state
            evidence = self._evidence(symbol, side, now)
            if evidence is None:
                self._last_decisions[symbol] = {"action": "HOLD", "reason": "MARKET_DATA_NOT_READY"}
                continue
            state.opposing_event_times_ms.clear()
            state.opposing_event_times_ms.extend(evidence.get("opposing_event_times_ms", [])[-128:])
            state.own_event_times_ms.clear()
            state.own_event_times_ms.extend(evidence.get("own_event_times_ms", [])[-128:])
            decision = self.engine.evaluate(state, evidence, now_ms=now)
            self._last_decisions[symbol] = decision
            if decision.get("status") == "EXIT_RECOMMENDED" and self.enabled:
                await self._close(p, decision)

    async def _run(self) -> None:
        while not self._stopping:
            try:
                await self.scan_once()
                self._last_error = None
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._scan_errors += 1
                self._last_error = f"{type(exc).__name__}: {str(exc)[:200]}"
                logger.exception("MOMENTUM_SURVIVAL_SCAN_FAILED")
            await asyncio.sleep(SCAN_SECONDS)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopping = False
            self._task = asyncio.create_task(self._run(), name="independent-momentum-survival-executor")

    async def stop(self) -> None:
        self._stopping = True
        task, self._task = self._task, None
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def status(self) -> dict[str, Any]:
        return {
            "worker_running": self._task is not None and not self._task.done(),
            "enabled": self.enabled, "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "independent_position_discovery": True,
            "open_positions": list(self.positions.values()),
            "last_scan_ms": self._last_scan_ms, "scan_errors": self._scan_errors,
            "verified_closes": self._close_count, "last_error": self._last_error,
            "decisions": self._last_decisions,
        }


@asynccontextmanager
async def lifespan(app: FastAPI):
    if len(TOKEN) < 32:
        raise RuntimeError("MOMENTUM_SURVIVAL_EXECUTOR_TOKEN_MUST_BE_AT_LEAST_32_CHARACTERS")
    client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
    executor = IndependentMomentumSurvivalExecutor(client)
    feeder = MultiSymbolOrderBookFeeder(on_book=executor.ingest_book, on_trade=executor.ingest_trade, max_symbols=MAX_SYMBOLS)
    app.state.executor, app.state.feeder, app.state.client = executor, feeder, client
    try:
        info = await client.get_exchange_info()
        symbols = sorted({str(x.get("symbol") or "").upper() for x in info.get("symbols", [])
                          if isinstance(x, dict) and x.get("status") == "TRADING"
                          and x.get("contractType") == "PERPETUAL" and x.get("quoteAsset") == "USDT"})
        if not symbols:
            raise RuntimeError("BINANCE_DEMO_USDT_PERPETUAL_UNIVERSE_EMPTY")
        await feeder.start(symbols[:MAX_SYMBOLS])
        executor.start()
        logger.info("INDEPENDENT_MOMENTUM_SURVIVAL_STARTED symbols=%d enabled=%s", min(len(symbols), MAX_SYMBOLS), ENABLED)
        yield
    finally:
        await executor.stop()
        await feeder.stop()
        await client.aclose()


app = FastAPI(title="Independent Momentum Survival Executor", lifespan=lifespan)


def _auth(token: str | None) -> None:
    if not TOKEN or not token or not secrets.compare_digest(TOKEN, token):
        raise HTTPException(status_code=401, detail="Invalid or missing executor token")


@app.get("/health")
async def health():
    executor = getattr(app.state, "executor", None)
    feeder = getattr(app.state, "feeder", None)
    if executor is None or feeder is None:
        return {"status": "STARTING"}
    status = executor.status()
    feed = feeder.status(set(executor.positions))
    healthy = status["worker_running"] and feed.get("synchronized_symbols", 0) >= len(executor.positions)
    return {"status": "HEALTHY" if healthy else "DEGRADED", "executor": status,
            "market_data": {"synchronized_symbols": feed.get("synchronized_symbols", 0),
                            "fresh_symbols": feed.get("fresh_symbols", 0)}}


@app.get("/api/momentum-survival-executor/status")
async def get_status(x_momentum_executor_token: str | None = Header(default=None)):
    _auth(x_momentum_executor_token)
    return app.state.executor.status()


@app.post("/api/momentum-survival-executor/configure")
async def configure(payload: dict[str, Any], x_momentum_executor_token: str | None = Header(default=None)):
    _auth(x_momentum_executor_token)
    enabled = payload.get("enabled")
    if enabled is not None and not isinstance(enabled, bool):
        raise HTTPException(status_code=422, detail="enabled must be boolean")
    # Explicitly keep execution disabled unless the server deployment has opted in.
    if enabled is True and not ENABLED:
        raise HTTPException(status_code=403, detail="Server-side MOMENTUM_SURVIVAL_EXECUTION_ENABLED is false")
    app.state.executor.enabled = bool(enabled) if enabled is not None else app.state.executor.enabled
    return app.state.executor.status()
