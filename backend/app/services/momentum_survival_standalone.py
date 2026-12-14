"""Resource-bounded, standalone Momentum Survival research service.

Market callbacks only coalesce data into bounded per-symbol buffers. A single
research worker samples at a capped rate; persistence has its own bounded queue.
No research task can block or authorize order execution.
"""
from __future__ import annotations

import asyncio
import math
import time
import uuid
from collections import defaultdict, deque
from typing import Any

from app.services.momentum_survival import MomentumSurvivalEngine


class StandaloneMomentumSurvivalService:
    def __init__(
        self,
        repository=None,
        max_symbols: int = 800,
        max_event_age_ms: int = 5000,
        min_symbol_interval_ms: int = 2000,
        persistence_queue_capacity: int = 256,
        max_trade_buckets_per_symbol: int = 10,
    ):
        self.repository = repository
        self.max_symbols = max(1, min(1000, int(max_symbols)))
        self.max_event_age_ms = max(1000, min(30000, int(max_event_age_ms)))
        self.min_symbol_interval_ms = max(1000, min(10000, int(min_symbol_interval_ms)))
        self.max_trade_buckets_per_symbol = max(5, min(30, int(max_trade_buckets_per_symbol)))

        # 40 observations at a 2-second cadence cover the full 60-second forward
        # horizon plus tolerance while bounding per-symbol estimator memory.
        self.engine = MomentumSurvivalEngine(
            max_samples_per_symbol=50,
            max_pending_per_symbol=40,
            max_observation_gap_ms=8000,
        )

        # One queued token per symbol. New books replace the pending book rather
        # than appending another event; queue size can never exceed max_symbols.
        self._book_queue: asyncio.Queue[str] = asyncio.Queue(maxsize=self.max_symbols)
        self._pending_books: dict[str, dict[str, Any]] = {}
        self._known_symbols: set[str] = set()
        self._queued_symbols: set[str] = set()
        self._prices: dict[str, deque] = defaultdict(lambda: deque(maxlen=80))
        self._trades: dict[str, deque] = defaultdict(
            lambda: deque(maxlen=self.max_trade_buckets_per_symbol)
        )
        self._latest_features: dict[str, dict[str, float]] = {}
        self._latest_event_ms: dict[str, int] = {}
        self._last_processed_ms: dict[str, int] = {}
        self._last_origin_ms: dict[str, int] = {}
        self._last_global_origin_ms = 0
        self.origin_min_interval_ms = 30000
        self.global_origin_min_interval_ms = 5000

        self._persist_queue: asyncio.Queue = asyncio.Queue(
            maxsize=max(32, min(2048, int(persistence_queue_capacity)))
        )
        self._worker_task: asyncio.Task | None = None
        self._persist_task: asyncio.Task | None = None
        self._hydrate_task: asyncio.Task | None = None
        self._running = False
        self._compute_semaphore = asyncio.Semaphore(1)

        self._received_books = 0
        self._received_trades = 0
        self._processed_books = 0
        self._coalesced_books = 0
        self._dropped_symbols = 0
        self._dropped_persistence = 0
        self._invalid = 0
        self._stale_skipped = 0
        self._persisted_origins = 0
        self._persisted_labels = 0
        self._persistence_failures = 0
        self._loaded_samples = 0
        self._interrupted_origins = 0
        self._history_loaded = False
        self._history_load_failed = False
        self._last_worker_error: str | None = None
        self._last_queue_wait_ms = 0.0
        self._max_queue_wait_ms = 0.0
        self._last_processing_ms = 0.0
        self._max_processing_ms = 0.0
        self._processing_time_total_ms = 0.0
        self._processing_time_count = 0

    @staticmethod
    def _number(value):
        try:
            number = float(value)
            return number if math.isfinite(number) else None
        except (TypeError, ValueError, OverflowError):
            return None

    def _symbol_admitted(self, symbol: str) -> bool:
        if symbol in self._known_symbols:
            return True
        if len(self._known_symbols) >= self.max_symbols:
            return False
        self._known_symbols.add(symbol)
        return True

    def ingest_book(self, book: dict[str, Any]) -> bool:
        """O(1), non-blocking callback: validate, coalesce, enqueue one symbol token."""
        if not self._running or not isinstance(book, dict):
            return False
        symbol = str(book.get("symbol") or "").upper()
        bids, asks = book.get("bids"), book.get("asks")
        if not symbol or not symbol.isalnum() or not symbol.endswith("USDT"):
            self._invalid += 1
            return False
        if not isinstance(bids, list) or not isinstance(asks, list) or not bids or not asks:
            self._invalid += 1
            return False
        bid = self._number(bids[0][0] if isinstance(bids[0], (list, tuple)) and len(bids[0]) > 1 else None)
        ask = self._number(asks[0][0] if isinstance(asks[0], (list, tuple)) and len(asks[0]) > 1 else None)
        if bid is None or ask is None or bid <= 0 or ask <= bid:
            self._invalid += 1
            return False
        if not self._symbol_admitted(symbol):
            self._dropped_symbols += 1
            return False

        event_ms = self._number(book.get("received_at_ms")) or int(time.time() * 1000)
        event = {
            "symbol": symbol,
            "timestamp_ms": int(event_ms),
            "mid": (bid + ask) / 2.0,
            "spread_pct": (ask - bid) / ((ask + bid) / 2.0) * 100.0,
            # Keep only the depth needed by the research feature calculator.
            "bids": bids[:20],
            "asks": asks[:20],
            "enqueued_monotonic": time.monotonic(),
        }
        if symbol in self._pending_books:
            previous = self._pending_books[symbol]
            if event["timestamp_ms"] <= previous["timestamp_ms"]:
                return False
            self._coalesced_books += 1
        self._pending_books[symbol] = event
        self._received_books += 1
        if symbol not in self._queued_symbols:
            try:
                self._book_queue.put_nowait(symbol)
                self._queued_symbols.add(symbol)
            except asyncio.QueueFull:
                self._pending_books.pop(symbol, None)
                self._dropped_symbols += 1
                return False
        return True

    def ingest_trade(self, trade: dict[str, Any]) -> bool:
        """Aggregate public trade events in a bounded per-symbol ring buffer."""
        if not self._running or not isinstance(trade, dict):
            return False
        symbol = str(trade.get("symbol") or trade.get("s") or "").upper()
        qty = self._number(trade.get("quantity", trade.get("q")))
        timestamp = self._number(trade.get("timestamp_ms", trade.get("T"))) or int(time.time() * 1000)
        buyer_is_maker = trade.get("buyer_is_maker", trade.get("m"))
        if (not symbol or not symbol.isalnum() or not symbol.endswith("USDT")
                or qty is None or qty <= 0 or not isinstance(buyer_is_maker, bool)):
            self._invalid += 1
            return False
        if not self._symbol_admitted(symbol):
            self._dropped_symbols += 1
            return False
        bucket_ms = (int(timestamp) // 1000) * 1000
        buckets = self._trades[symbol]
        if buckets and bucket_ms < buckets[-1][0]:
            self._invalid += 1
            return False
        if not buckets or buckets[-1][0] != bucket_ms:
            buckets.append([bucket_ms, 0.0, 0.0])
        if buyer_is_maker:
            buckets[-1][2] += qty
        else:
            buckets[-1][1] += qty
        self._received_trades += 1
        return True

    async def start(self):
        if self._worker_task and not self._worker_task.done():
            return
        self._running = True
        self._worker_task = asyncio.create_task(self._worker(), name="momentum-survival-research")
        self._persist_task = asyncio.create_task(self._persistence_worker(), name="momentum-survival-persistence")
        # History hydration is deliberately background work and cannot delay app startup.
        if self.repository and not self._history_loaded:
            self._hydrate_task = asyncio.create_task(self._hydrate_history(), name="momentum-survival-hydration")

    async def stop(self):
        self._running = False
        tasks = [task for task in (self._worker_task, self._persist_task, self._hydrate_task) if task]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._worker_task = self._persist_task = self._hydrate_task = None

    async def _hydrate_history(self):
        try:
            expire_pending = getattr(self.repository, "mark_interrupted_momentum_survival_samples", None)
            if callable(expire_pending):
                interrupted = await expire_pending()
                if interrupted < 0:
                    self._persistence_failures += 1
                else:
                    self._interrupted_origins = interrupted
            rows = await self.repository.load_recent_momentum_survival_samples(limit=500)
            if rows is None:
                self._history_load_failed = True
                self._persistence_failures += 1
                return
            async with self._compute_semaphore:
                self._loaded_samples = await asyncio.to_thread(
                    self.engine.load_pooled_completed_samples, rows
                )
            self._history_loaded = True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._history_load_failed = True
            self._persistence_failures += 1
            self._last_worker_error = f"HISTORY_LOAD_{type(exc).__name__}"

    def _enqueue_persistence(self, kind: str, sample: dict[str, Any]):
        if not self.repository:
            return
        try:
            self._persist_queue.put_nowait((kind, sample))
        except asyncio.QueueFull:
            # Never make market processing wait for database I/O.
            self._dropped_persistence += 1

    async def _persistence_worker(self):
        while self._running:
            kind, sample = await self._persist_queue.get()
            try:
                if kind == "origin":
                    saved = await self.repository.save_momentum_survival_sample(sample)
                    if saved:
                        self._persisted_origins += 1
                    else:
                        self._persistence_failures += 1
                else:
                    saved = await self.repository.complete_momentum_survival_sample(sample)
                    if saved and sample.get("label_status") == "COMPLETE":
                        self._persisted_labels += 1
                    elif not saved:
                        self._persistence_failures += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._persistence_failures += 1
                self._last_worker_error = f"PERSIST_{type(exc).__name__}"
            finally:
                self._persist_queue.task_done()

    def _compute_observation(self, symbol: str, event: dict[str, Any], features: dict[str, float]):
        ts, mid = event["timestamp_ms"], event["mid"]
        observed = self.engine.observe(symbol, ts, mid, features)
        side = "BUY" if features["price_move_pct"] > 0 and features["book_imbalance"] > 0 and features["delta_ratio"] > 0 else (
            "SELL" if features["price_move_pct"] < 0 and features["book_imbalance"] < 0 and features["delta_ratio"] < 0 else None
        )
        origin = None
        if (side
                and ts - self._last_origin_ms.get(symbol, 0) >= self.origin_min_interval_ms
                and ts - self._last_global_origin_ms >= self.global_origin_min_interval_ms):
            sample_id = str(uuid.uuid4())
            origin = self.engine.mark_candidate(
                symbol, side, ts, sample_id,
                {
                    "price": mid,
                    "feature_vector": features,
                    "decision_snapshot": {"origin": "STANDALONE_MARKET_FEED", "side": side},
                    "market_evidence": {
                        "spread_pct": event["spread_pct"],
                        "depth_imbalance": features["book_imbalance"],
                        "trade_delta_ratio": features["delta_ratio"],
                    },
                },
            )
            self._last_origin_ms[symbol] = ts
            self._last_global_origin_ms = ts
        return observed.get("completed_samples", []), origin

    async def _worker(self):
        while self._running:
            symbol = await self._book_queue.get()
            self._queued_symbols.discard(symbol)
            event = self._pending_books.pop(symbol, None)
            processing_started = time.perf_counter()
            try:
                if event is None:
                    continue
                queue_wait_ms = max(0.0, (time.monotonic() - event.get("enqueued_monotonic", time.monotonic())) * 1000.0)
                self._last_queue_wait_ms = queue_wait_ms
                self._max_queue_wait_ms = max(self._max_queue_wait_ms, queue_wait_ms)
                ts = event["timestamp_ms"]
                last = self._last_processed_ms.get(symbol, 0)
                if ts <= last:
                    continue
                if ts - last < self.min_symbol_interval_ms:
                    # Feed callback will replace this symbol's pending snapshot;
                    # skip excess updates instead of accumulating CPU work.
                    self._stale_skipped += 1
                    continue
                now = int(time.time() * 1000)
                if now - ts > self.max_event_age_ms:
                    self._stale_skipped += 1
                    continue
                await self._process_book(event)
                self._last_processed_ms[symbol] = ts
                self._processed_books += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._invalid += 1
                self._last_worker_error = f"WORKER_{type(exc).__name__}"
            finally:
                processing_ms = max(0.0, (time.perf_counter() - processing_started) * 1000.0)
                self._last_processing_ms = processing_ms
                self._max_processing_ms = max(self._max_processing_ms, processing_ms)
                self._processing_time_total_ms += processing_ms
                self._processing_time_count += 1
                self._book_queue.task_done()
                # If a newer book arrived while this symbol was being processed,
                # ensure at most one additional token exists.
                if symbol in self._pending_books and symbol not in self._queued_symbols:
                    try:
                        self._book_queue.put_nowait(symbol)
                        self._queued_symbols.add(symbol)
                    except asyncio.QueueFull:
                        self._pending_books.pop(symbol, None)
                        self._dropped_symbols += 1

    async def _process_book(self, event):
        symbol, ts, mid = event["symbol"], event["timestamp_ms"], event["mid"]
        prices = self._prices[symbol]
        if prices and ts <= prices[-1][0]:
            return
        prices.append((ts, mid))
        cutoff = ts - 5000
        while prices and prices[0][0] < cutoff:
            prices.popleft()
        depth_bid = sum(
            (self._number(level[0]) or 0.0) * (self._number(level[1]) or 0.0)
            for level in event["bids"] if isinstance(level, (list, tuple)) and len(level) >= 2
        )
        depth_ask = sum(
            (self._number(level[0]) or 0.0) * (self._number(level[1]) or 0.0)
            for level in event["asks"] if isinstance(level, (list, tuple)) and len(level) >= 2
        )
        depth_total = depth_bid + depth_ask
        imbalance = (depth_bid - depth_ask) / depth_total if depth_total > 0 else 0.0

        recent_prices = list(prices)
        move = ((mid / recent_prices[0][1]) - 1.0) * 100.0 if len(recent_prices) > 1 else 0.0
        path = sum(
            abs((right / left - 1.0) * 100.0)
            for (_, left), (_, right) in zip(recent_prices, recent_prices[1:])
        )
        efficiency = min(1.0, abs(move) / path) if path > 0 else 0.0

        trades = self._trades[symbol]
        while trades and trades[0][0] < cutoff:
            trades.popleft()
        buy_qty = sum(bucket[1] for bucket in trades)
        sell_qty = sum(bucket[2] for bucket in trades)
        delta_total = buy_qty + sell_qty
        delta_ratio = (buy_qty - sell_qty) / delta_total if delta_total > 0 else 0.0
        features = {
            "price_move_pct": move,
            "delta_ratio": delta_ratio,
            "book_imbalance": imbalance,
            "path_efficiency": efficiency,
            "spread_pct": event["spread_pct"],
        }
        self._latest_features[symbol] = features
        self._latest_event_ms[symbol] = ts

        # One bounded CPU offload per sampled book; the semaphore prevents
        # concurrent estimator work from multiplying CPU pressure.
        async with self._compute_semaphore:
            completed, origin = await asyncio.to_thread(
                self._compute_observation, symbol, event, features
            )
        for sample in completed:
            self._enqueue_persistence("label", sample)
        if origin and origin.get("label_status") == "PENDING":
            self._enqueue_persistence("origin", origin)

    async def assess(
        self, symbol: str, side: str,
        take_profit_pct: float | None = None, stop_loss_pct: float | None = None,
        fee_round_trip_pct: float | None = None,
        slippage_round_trip_pct: float | None = None,
        funding_cost_pct: float | None = None,
    ) -> dict[str, Any]:
        symbol, side = str(symbol or "").upper(), str(side or "").upper()
        if side not in {"BUY", "SELL"} or not symbol.endswith("USDT"):
            return {"engine": "momentum_survival", "status": "INVALID_REQUEST",
                    "symbol": symbol, "side": side, "mode": "SHADOW_ONLY",
                    "execution_authorized": False}
        features = self._latest_features.get(symbol)
        observed_at = self._latest_event_ms.get(symbol)
        now = int(time.time() * 1000)
        if not features or observed_at is None:
            return {"engine": "momentum_survival", "status": "NO_LIVE_MARKET_DATA",
                    "reason": "NO_STANDALONE_OBSERVATION", "symbol": symbol, "side": side,
                    "mode": "SHADOW_ONLY", "execution_authorized": False}
        age = max(0, now - observed_at)
        if age > self.max_event_age_ms:
            return {"engine": "momentum_survival", "status": "STALE_MARKET_DATA",
                    "reason": "MARKET_OBSERVATION_TOO_OLD", "symbol": symbol, "side": side,
                    "age_ms": age, "mode": "SHADOW_ONLY", "execution_authorized": False}
        async with self._compute_semaphore:
            result = await asyncio.to_thread(self.engine.predict, symbol, side, features, now)
            tp = self._number(take_profit_pct)
            sl = self._number(stop_loss_pct)
            if tp is not None and sl is not None and tp > 0 and sl > 0:
                result["barrier_assessment"] = await asyncio.to_thread(
                    self.engine.barrier_assessment,
                    symbol, side, tp, sl, features,
                    (5, 10, 15, 20, 30, 60),
                    fee_round_trip_pct, slippage_round_trip_pct, funding_cost_pct,
                )
        result.update({"mode": "SHADOW_ONLY", "execution_authorized": False, "age_ms": age})
        return result

    def status(self):
        return {
            "engine": "momentum_survival",
            "architecture": "STANDALONE_PARALLEL_SERVICE",
            "mode": "SHADOW_ONLY",
            "running": self._running,
            "worker_running": bool(self._worker_task and not self._worker_task.done()),
            "persistence_worker_running": bool(self._persist_task and not self._persist_task.done()),
            "queue_depth": self._book_queue.qsize(),
            "queue_capacity": self._book_queue.maxsize,
            "pending_symbols": len(self._pending_books),
            "persistence_queue_depth": self._persist_queue.qsize(),
            "persistence_queue_capacity": self._persist_queue.maxsize,
            "received_books": self._received_books,
            "received_trades": self._received_trades,
            "processed_books": self._processed_books,
            "coalesced_books": self._coalesced_books,
            "dropped_symbols": self._dropped_symbols,
            "dropped_persistence": self._dropped_persistence,
            "stale_skipped": self._stale_skipped,
            "invalid_events": self._invalid,
            "symbols_with_data": len(self._latest_features),
            "persisted_origins": self._persisted_origins,
            "persisted_labels": self._persisted_labels,
            "persistence_failures": self._persistence_failures,
            "loaded_samples": self._loaded_samples,
            "interrupted_origins_marked_incomplete": self._interrupted_origins,
            "training_history_loaded": self._history_loaded,
            "history_load_failed": self._history_load_failed,
            "last_worker_error": self._last_worker_error,
            "last_queue_wait_ms": round(self._last_queue_wait_ms, 3),
            "max_queue_wait_ms": round(self._max_queue_wait_ms, 3),
            "last_processing_ms": round(self._last_processing_ms, 3),
            "max_processing_ms": round(self._max_processing_ms, 3),
            "average_processing_ms": round(
                self._processing_time_total_ms / self._processing_time_count, 3
            ) if self._processing_time_count else 0.0,
            "min_symbol_interval_ms": self.min_symbol_interval_ms,
            "origin_min_interval_ms": self.origin_min_interval_ms,
            "global_origin_min_interval_ms": self.global_origin_min_interval_ms,
            "max_symbols": self.max_symbols,
            "max_pending_per_symbol": self.engine.max_pending_per_symbol,
            **self.engine.status(),
        }
