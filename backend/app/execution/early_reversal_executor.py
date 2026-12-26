"""Independent, opt-in early-reversal exit executor for Binance Futures Demo."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import time
from collections import defaultdict, deque
from typing import Any

from app.execution.binance_demo_client import BinanceDemoError
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder

logger = logging.getLogger("early-reversal-executor")


class IndependentEarlyReversalExecutor:
    """Account-wide exit monitor; independent of entry engines and other executors."""

    def __init__(self, client: Any, *, interval_seconds: float = 1.0,
                 max_book_age_ms: int = 1500, max_trade_age_ms: int = 1500):
        self.client = client
        self.feeder: MultiSymbolOrderBookFeeder | None = None
        self.interval_seconds = max(0.5, float(interval_seconds))
        self.max_book_age_ms = max(250, int(max_book_age_ms))
        self.max_trade_age_ms = max(250, int(max_trade_age_ms))
        self.enabled = False
        self.positions: dict[str, dict[str, Any]] = {}
        self.books: dict[str, dict[str, Any]] = {}
        self.trades: dict[str, deque] = defaultdict(lambda: deque(maxlen=256))
        self.confirmations: dict[str, int] = defaultdict(int)
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._task: asyncio.Task | None = None
        self._stopping = False
        self._last_reconcile_ms = 0
        self._last_error: str | None = None
        self._close_count = 0
        self._evaluation_count = 0
        self._last_latency_ms = 0.0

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

    def configure(self, *, enabled: bool) -> dict[str, Any]:
        if not isinstance(enabled, bool):
            raise ValueError("enabled must be boolean")
        self.enabled = enabled
        if not enabled:
            self.confirmations.clear()
            self.positions.clear()
        logger.info("EARLY_REVERSAL_EXECUTOR_CONFIGURED enabled=%s", enabled)
        return self.status()

    async def _reconcile_positions(self) -> None:
        rows = await self.client.get_position_risk()
        found: dict[str, dict[str, Any]] = {}
        for row in rows:
            try:
                symbol = str(row.get("symbol") or "").upper()
                amount = float(row.get("positionAmt") or 0)
                entry = float(row.get("entryPrice") or 0)
                if symbol.endswith("USDT") and math.isfinite(amount) and math.isfinite(entry) and abs(amount) > 1e-12 and entry > 0:
                    found[symbol] = {"symbol": symbol, "side": "BUY" if amount > 0 else "SELL",
                                     "quantity": abs(amount), "entry_price": entry,
                                     "updated_at_ms": int(time.time() * 1000)}
            except (TypeError, ValueError, OverflowError):
                continue
        self.positions = found
        self._last_reconcile_ms = int(time.time() * 1000)
        if self.feeder is not None:
            await self.feeder.set_symbols(sorted(found))

    def _opposing_evidence(self, symbol: str, side: str, now_ms: int) -> tuple[bool, dict[str, Any]]:
        book = self.books.get(symbol)
        trades = list(self.trades.get(symbol, ()))
        if not book or now_ms - int(book["ts"]) > self.max_book_age_ms:
            return False, {"reason": "BOOK_STALE_OR_MISSING"}
        fresh = [(ts, qty, maker) for ts, qty, maker in trades
                 if 0 <= now_ms - ts <= self.max_trade_age_ms]
        if len(fresh) < 4:
            return False, {"reason": "INSUFFICIENT_FRESH_TRADES", "fresh_trades": len(fresh)}
        buy_qty = sum(qty for _, qty, maker in fresh if not maker)
        sell_qty = sum(qty for _, qty, maker in fresh if maker)
        total = buy_qty + sell_qty
        if total <= 0:
            return False, {"reason": "NO_TRADE_VOLUME"}
        delta = (buy_qty - sell_qty) / total
        bid_depth = sum(q for _, q in book["bids"])
        ask_depth = sum(q for _, q in book["asks"])
        depth_total = bid_depth + ask_depth
        imbalance = (bid_depth - ask_depth) / depth_total if depth_total > 0 else 0.0
        # Both independent trade-flow and depth evidence must oppose the position.
        confirmed = (delta <= -0.25 and imbalance <= -0.03) if side == "BUY" else (delta >= 0.25 and imbalance >= 0.03)
        return confirmed, {"reason": "OPPOSING_FLOW_CONFIRMED" if confirmed else "NO_CONFIRMED_REVERSAL",
                           "delta_share": round(delta, 5), "book_imbalance": round(imbalance, 5),
                           "fresh_trades": len(fresh), "book_age_ms": now_ms - int(book["ts"])}

    async def _close(self, symbol: str, evidence: dict[str, Any]) -> dict[str, Any]:
        async with self._locks[symbol]:
            if not self.enabled:
                return {"status": "DISABLED"}
            current = await self.client.get_position_risk(symbol=symbol)
            # The operator may uncheck this executor while the Binance read is
            # in flight. Revoke authority again after that await and directly
            # before any close-order preparation/submission.
            if not self.enabled:
                return {"status": "DISABLED", "reason": "EXECUTOR_DISABLED_BEFORE_SUBMISSION"}
            matches = [r for r in current if str(r.get("symbol") or "").upper() == symbol]
            amount = float(matches[0].get("positionAmt") or 0) if matches else 0.0
            if abs(amount) <= 1e-12:
                self.positions.pop(symbol, None)
                return {"status": "CLOSED_EXTERNALLY", "verified_flat": True}
            side = "BUY" if amount > 0 else "SELL"
            client_id = "erv" + hashlib.sha256((symbol + str(int(time.time() * 1000))).encode()).hexdigest()[:20]
            row = self.positions.get(symbol, {})
            row["status"] = "CLOSING"
            row["exit_reason"] = "EARLY_REVERSAL_CONFIRMED"
            row["evidence"] = evidence
            try:
                await self.client.close_position_market_order(
                    symbol=symbol, position_side="LONG" if amount > 0 else "SHORT",
                    side="SELL" if amount > 0 else "BUY", quantity=abs(amount),
                    client_order_id=client_id)
                after = await self.client.get_position_risk(symbol=symbol)
                remaining = next((float(x.get("positionAmt") or 0) for x in after
                                  if str(x.get("symbol") or "").upper() == symbol), 0.0)
                if abs(remaining) > 1e-12:
                    row["status"] = "CLOSE_UNVERIFIED"
                    row["last_error"] = f"Binance position remains open: {remaining}"
                    return dict(row)
                row.update({"status": "CLOSED_VERIFIED", "verified_flat": True,
                            "closed_at_ms": int(time.time() * 1000), "close_client_order_id": client_id})
                self.positions.pop(symbol, None)
                self._close_count += 1
                logger.warning("EARLY_REVERSAL_CLOSE_VERIFIED symbol=%s side=%s evidence=%s", symbol, side, evidence)
                return dict(row)
            except Exception as exc:
                row["status"] = "CLOSE_FAILED"
                row["last_error"] = f"{type(exc).__name__}: {str(exc)[:240]}"
                logger.exception("EARLY_REVERSAL_CLOSE_FAILED symbol=%s", symbol)
                return dict(row)

    async def _run(self) -> None:
        while not self._stopping:
            try:
                if not self.enabled:
                    if self.feeder is not None:
                        await self.feeder.set_symbols([])
                    self.positions.clear()
                    await asyncio.sleep(self.interval_seconds)
                    continue
                await self._reconcile_positions()
                now = int(time.time() * 1000)
                for symbol, position in list(self.positions.items()):
                    confirmed, evidence = self._opposing_evidence(symbol, position["side"], now)
                    self._evaluation_count += 1
                    self.confirmations[symbol] = self.confirmations[symbol] + 1 if confirmed else 0
                    if self.confirmations[symbol] >= 2:
                        started = time.perf_counter_ns()
                        await self._close(symbol, evidence)
                        self._last_latency_ms = (time.perf_counter_ns() - started) / 1_000_000
                        self.confirmations[symbol] = 0
                self._last_error = None
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = f"{type(exc).__name__}: {str(exc)[:200]}"
                logger.exception("EARLY_REVERSAL_MONITOR_FAILED")
            await asyncio.sleep(self.interval_seconds)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopping = False
            self._task = asyncio.create_task(self._run(), name="independent-early-reversal-executor")

    async def stop(self) -> None:
        self._stopping = True
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def status(self) -> dict[str, Any]:
        return {"enabled": self.enabled, "worker_running": self._task is not None and not self._task.done(),
                "open_positions_monitored": len(self.positions), "positions": list(self.positions.values()),
                "evaluations": self._evaluation_count, "verified_closes": self._close_count,
                "last_reconcile_ms": self._last_reconcile_ms, "last_close_latency_ms": self._last_latency_ms,
                "last_error": self._last_error, "mode": "BINANCE_FUTURES_DEMO_ONLY",
                "independent_of_entry_engines": True}
