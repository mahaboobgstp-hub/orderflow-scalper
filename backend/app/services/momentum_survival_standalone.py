"""Standalone market-data-driven Momentum Survival service.

This service is deliberately independent of Stage 2/3/4 runtime objects. A market
feed adapter publishes synchronized books and trades; both automatic and manual
execution clients call the same read-only assess() interface.
"""
from __future__ import annotations

import asyncio
import math
import time
import uuid
from collections import defaultdict, deque
from typing import Any, Callable

from app.services.momentum_survival import MomentumSurvivalEngine


class StandaloneMomentumSurvivalService:
    def __init__(self, repository=None, queue_capacity: int = 8192,
                 max_symbols: int = 800, max_event_age_ms: int = 5000):
        self.repository = repository
        self.engine = MomentumSurvivalEngine(max_pending_per_symbol=1024)
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=max(256, min(50000, int(queue_capacity))))
        self.max_symbols = max(1, min(2000, int(max_symbols)))
        self.max_event_age_ms = max(1000, min(30000, int(max_event_age_ms)))
        self._prices: dict[str, deque] = defaultdict(lambda: deque(maxlen=120))
        self._trades: dict[str, deque] = defaultdict(lambda: deque(maxlen=1000))
        self._latest_features: dict[str, dict[str, float]] = {}
        self._latest_price: dict[str, float] = {}
        self._latest_event_ms: dict[str, int] = {}
        self._last_origin_ms: dict[str, int] = {}
        self._task: asyncio.Task | None = None
        self._running = False
        self._received = 0
        self._processed = 0
        self._dropped = 0
        self._invalid = 0
        self._persisted_origins = 0
        self._persisted_labels = 0
        self._persistence_failures = 0
        self._loaded_samples = 0
        self._history_loaded = False

    @staticmethod
    def _number(value):
        try:
            number = float(value)
            return number if math.isfinite(number) else None
        except (TypeError, ValueError, OverflowError):
            return None

    def ingest_book(self, book: dict[str, Any]) -> bool:
        """Non-blocking callback for a synchronized best-bid/ask/depth snapshot."""
        if not isinstance(book, dict):
            return False
        symbol = str(book.get("symbol") or "").upper()
        bids, asks = book.get("bids"), book.get("asks")
        if not symbol or not isinstance(bids, list) or not isinstance(asks, list) or not bids or not asks:
            self._invalid += 1
            return False
        bid = self._number(bids[0][0] if isinstance(bids[0], (list, tuple)) else None)
        ask = self._number(asks[0][0] if isinstance(asks[0], (list, tuple)) else None)
        bid_qty = self._number(bids[0][1] if isinstance(bids[0], (list, tuple)) and len(bids[0]) > 1 else None)
        ask_qty = self._number(asks[0][1] if isinstance(asks[0], (list, tuple)) and len(asks[0]) > 1 else None)
        if None in (bid, ask, bid_qty, ask_qty) or bid <= 0 or ask <= bid or bid_qty < 0 or ask_qty < 0:
            self._invalid += 1
            return False
        event_ms = self._number(book.get("received_at_ms")) or int(time.time() * 1000)
        event = {"kind": "book", "symbol": symbol, "timestamp_ms": int(event_ms),
                 "mid": (bid + ask) / 2.0, "spread_pct": (ask - bid) / ((ask + bid) / 2.0) * 100.0,
                 "bid_qty": bid_qty, "ask_qty": ask_qty,
                 "bids": bids[:20], "asks": asks[:20]}
        return self._enqueue(event)

    def ingest_trade(self, trade: dict[str, Any]) -> bool:
        """Non-blocking callback for Binance aggregate/public trade events."""
        if not isinstance(trade, dict):
            return False
        symbol = str(trade.get("symbol") or trade.get("s") or "").upper()
        qty = self._number(trade.get("quantity", trade.get("q")))
        timestamp = self._number(trade.get("timestamp_ms", trade.get("T"))) or int(time.time() * 1000)
        buyer_is_maker = trade.get("buyer_is_maker", trade.get("m"))
        if not symbol or qty is None or qty <= 0 or not isinstance(buyer_is_maker, bool):
            self._invalid += 1
            return False
        return self._enqueue({"kind": "trade", "symbol": symbol, "timestamp_ms": int(timestamp),
                              "signed_qty": -qty if buyer_is_maker else qty})

    def _enqueue(self, event: dict[str, Any]) -> bool:
        if not self._running:
            return False
        if event["symbol"] not in self._latest_event_ms and len(self._latest_event_ms) >= self.max_symbols:
            self._dropped += 1
            return False
        try:
            self.queue.put_nowait(event)
            self._received += 1
            return True
        except asyncio.QueueFull:
            self._dropped += 1
            return False

    async def start(self):
        if self._task and not self._task.done():
            return
        self._running = True
        self._task = asyncio.create_task(self._worker(), name="standalone-momentum-survival")
        await self._hydrate_history()

    async def stop(self):
        self._running = False
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _hydrate_history(self):
        if self._history_loaded or not self.repository:
            return
        try:
            rows = await self.repository.load_recent_momentum_survival_samples(limit=500)
            if rows is None:
                self._persistence_failures += 1
                return
            self._loaded_samples += await asyncio.to_thread(self.engine.load_pooled_completed_samples, rows)
            self._history_loaded = True
        except Exception:
            self._persistence_failures += 1

    async def _worker(self):
        while self._running:
            event = await self.queue.get()
            try:
                if event["kind"] == "trade":
                    self._trades[event["symbol"]].append((event["timestamp_ms"], event["signed_qty"]))
                else:
                    await self._process_book(event)
                self._processed += 1
            except asyncio.CancelledError:
                raise
            except Exception:
                self._invalid += 1
            finally:
                self.queue.task_done()

    async def _process_book(self, event):
        symbol, ts, mid = event["symbol"], event["timestamp_ms"], event["mid"]
        prices = self._prices[symbol]
        if prices and ts <= prices[-1][0]:
            return
        prices.append((ts, mid))
        self._latest_price[symbol] = mid
        self._latest_event_ms[symbol] = ts
        depth_bid = sum(self._number(level[0]) * self._number(level[1]) for level in event["bids"] if len(level) >= 2)
        depth_ask = sum(self._number(level[0]) * self._number(level[1]) for level in event["asks"] if len(level) >= 2)
        depth_total = depth_bid + depth_ask
        imbalance = (depth_bid - depth_ask) / depth_total if depth_total > 0 else 0.0
        cutoff = ts - 5000
        recent_prices = [(t, p) for t, p in prices if t >= cutoff]
        move = ((mid / recent_prices[0][1]) - 1.0) * 100.0 if len(recent_prices) > 1 else 0.0
        path = sum(abs((b / a - 1.0) * 100.0) for (_, a), (_, b) in zip(recent_prices, recent_prices[1:]))
        efficiency = min(1.0, abs(move) / path) if path > 0 else 0.0
        trades = [qty for t, qty in self._trades[symbol] if t >= cutoff]
        buy_qty = sum(q for q in trades if q > 0)
        sell_qty = sum(-q for q in trades if q < 0)
        delta_total = buy_qty + sell_qty
        delta_ratio = (buy_qty - sell_qty) / delta_total if delta_total > 0 else 0.0
        features = {"price_move_pct": move, "delta_ratio": delta_ratio,
                    "book_imbalance": imbalance, "path_efficiency": efficiency,
                    "spread_pct": event["spread_pct"]}
        self._latest_features[symbol] = features
        observed = await asyncio.to_thread(self.engine.observe, symbol, ts, mid, features)
        for sample in observed.get("completed_samples", []):
            if self.repository:
                saved = await self.repository.complete_momentum_survival_sample(sample)
                if saved and sample.get("label_status") == "COMPLETE":
                    self._persisted_labels += 1
                elif not saved:
                    self._persistence_failures += 1
        # Independent research origins are generated from the standalone feed,
        # not from Stage 3 decisions or Stage 4 candidate callbacks.
        side = "BUY" if move > 0 and imbalance > 0 and delta_ratio >= 0 else (
            "SELL" if move < 0 and imbalance < 0 and delta_ratio <= 0 else None)
        # Bound origin density to one sample per symbol per five seconds so a
        # 60-second horizon cannot evict its own pending labels at high feed rates.
        if side and ts - self._last_origin_ms.get(symbol, 0) >= 5000:
            self._last_origin_ms[symbol] = ts
            sample_id = str(uuid.uuid4())
            sample = await asyncio.to_thread(
                self.engine.mark_candidate, symbol, side, ts, sample_id,
                {"price": mid, "feature_vector": features,
                 "decision_snapshot": {"origin": "STANDALONE_MARKET_FEED", "side": side},
                 "market_evidence": {"spread_pct": event["spread_pct"], "depth_imbalance": imbalance,
                                     "trade_delta_ratio": delta_ratio}})
            if self.repository and sample.get("label_status") == "PENDING":
                if await self.repository.save_momentum_survival_sample(sample):
                    self._persisted_origins += 1
                else:
                    self._persistence_failures += 1
        for side in ("BUY", "SELL"):
            prediction = await asyncio.to_thread(self.engine.predict_and_cache, symbol, side, features, ts)
            # The estimator's own response remains SHADOW_ONLY until separately certified.
            if prediction.get("status") not in ("WARMING_UP", "RESEARCH_READY"):
                continue

    async def assess(self, symbol: str, side: str) -> dict[str, Any]:
        symbol, side = str(symbol or "").upper(), str(side or "").upper()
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
        return await asyncio.to_thread(self.engine.predict, symbol, side, features, now)

    def status(self):
        return {"engine": "momentum_survival", "architecture": "STANDALONE_PARALLEL_SERVICE",
                "mode": "SHADOW_ONLY", "running": self._running,
                "worker_running": bool(self._task and not self._task.done()),
                "queue_depth": self.queue.qsize(), "queue_capacity": self.queue.maxsize,
                "received_events": self._received, "processed_events": self._processed,
                "dropped_events": self._dropped, "invalid_events": self._invalid,
                "symbols_with_data": len(self._latest_features),
                "persisted_origins": self._persisted_origins,
                "persisted_labels": self._persisted_labels,
                "persistence_failures": self._persistence_failures,
                "loaded_samples": self._loaded_samples,
                "training_history_loaded": self._history_loaded,
                **self.engine.status()}
