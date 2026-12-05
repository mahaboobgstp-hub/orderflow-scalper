"""Bounded multi-symbol Binance USD-M Futures demo order-book feeder.

Each symbol uses the existing sequence-synchronized REST snapshot + depth WebSocket
implementation. This module manages symbol streams only; it never places orders.
"""
from __future__ import annotations

import asyncio
import math
import time
from typing import Callable, Any

from app.market_data.backend_stream import BinanceOrderBookStream


class MultiSymbolOrderBookFeeder:
    def __init__(
        self,
        on_book: Callable[[dict[str, Any]], None],
        on_trade: Callable[[dict[str, Any]], None] | None = None,
        max_symbols: int | None = None,
        max_concurrent_handshakes: int = 12,
    ):
        self.on_book = on_book
        self.on_trade = on_trade
        self.max_symbols = max(1, int(max_symbols)) if max_symbols is not None else None
        self.max_concurrent_handshakes = max(1, int(max_concurrent_handshakes))
        self.connection_semaphore = asyncio.Semaphore(self.max_concurrent_handshakes)
        self.streams: dict[str, BinanceOrderBookStream] = {}
        self._lock = asyncio.Lock()

    @staticmethod
    def normalize(symbol: str) -> str:
        return str(symbol or "").upper().strip()

    async def set_symbols(self, symbols: list[str]) -> dict[str, Any]:
        requested = []
        for raw in symbols:
            symbol = self.normalize(raw)
            if symbol and symbol.isalnum() and symbol.endswith("USDT") and symbol not in requested:
                requested.append(symbol)
        if self.max_symbols is not None:
            requested = requested[: self.max_symbols]
        async with self._lock:
            to_stop = [s for s in self.streams if s not in requested]
            to_start = [s for s in requested if s not in self.streams]
            for symbol in to_stop:
                stream = self.streams.pop(symbol)
                await stream.stop()
            for symbol in to_start:
                stream = BinanceOrderBookStream(
                    symbol=symbol, on_book=self.on_book, on_trade=self.on_trade,
                    connection_semaphore=self.connection_semaphore,
                )
                self.streams[symbol] = stream
                await stream.start()
        return {"requested": requested, "started": to_start, "stopped": to_stop, "active": sorted(self.streams)}

    async def start(self, symbols: list[str] | None = None):
        await self.set_symbols(symbols or ["BTCUSDT"])

    async def stop(self):
        async with self._lock:
            streams = list(self.streams.values())
            self.streams.clear()
            await asyncio.gather(*(s.stop() for s in streams), return_exceptions=True)

    @staticmethod
    def _stream_diagnostics(stream: BinanceOrderBookStream, now: float) -> dict[str, Any]:
        book_age = (
            max(0.0, now - stream.last_book_update_at)
            if stream.last_book_update_at is not None
            else None
        )
        event_age = (
            max(0.0, now - stream.last_event_at)
            if stream.last_event_at is not None
            else None
        )
        sync_age = (
            max(0.0, now - stream.last_sync_at)
            if stream.last_sync_at is not None
            else None
        )
        connected_duration = (
            max(0.0, now - stream.connected_at)
            if stream.connected and stream.connected_at is not None
            else None
        )
        synchronized_duration = (
            max(0.0, now - stream.synchronized_since)
            if stream.synchronized and stream.synchronized_since is not None
            else None
        )
        # Copy each live level map before iterating. WebSocket callbacks can
        # mutate the original dictionaries from another task/thread while the
        # operator status endpoint is being rendered.
        bids_snapshot = dict(stream.bids)
        asks_snapshot = dict(stream.asks)
        best_bid = max(bids_snapshot) if bids_snapshot else None
        best_ask = min(asks_snapshot) if asks_snapshot else None
        levels_valid = all(
            math.isfinite(float(price)) and float(price) > 0
            and math.isfinite(float(quantity)) and float(quantity) > 0
            for side in (bids_snapshot, asks_snapshot)
            for price, quantity in side.items()
        )
        book_valid = bool(
            bids_snapshot and asks_snapshot and levels_valid
            and best_bid is not None and best_ask is not None
            and best_bid < best_ask
        )
        stale = (
            not stream.connected
            or not stream.synchronized
            or book_age is None
            or book_age > stream.stale_after_seconds
        )
        return {
            "connected": stream.connected,
            "synchronized": stream.synchronized,
            "stale": stale,
            "fresh": not stale,
            "healthy": stream.connected and stream.synchronized and not stale,
            "stale_after_seconds": stream.stale_after_seconds,
            "last_update_id": stream.last_update_id,
            "last_book_update_age_seconds": round(book_age, 3) if book_age is not None else None,
            "last_event_age_seconds": round(event_age, 3) if event_age is not None else None,
            "last_sync_age_seconds": round(sync_age, 3) if sync_age is not None else None,
            "connected_duration_seconds": round(connected_duration, 3) if connected_duration is not None else None,
            "synchronized_duration_seconds": round(synchronized_duration, 3) if synchronized_duration is not None else None,
            "connected_at": stream.connected_at,
            "synchronized_since": stream.synchronized_since,
            "last_sync_at": stream.last_sync_at,
            "last_book_update_at": stream.last_book_update_at,
            "last_disconnect_at": stream.last_disconnect_at,
            "last_disconnect_reason": stream.last_disconnect_reason,
            "last_reconnect_at": stream.last_reconnect_at,
            "last_recovery_at": stream.last_recovery_at,
            "last_recovery_age_seconds": (
                round(max(0.0, now - stream.last_recovery_at), 3)
                if stream.last_recovery_at is not None
                else None
            ),
            "connection_attempt_count": stream.connection_attempt_count,
            "successful_connection_count": stream.successful_connection_count,
            "reconnect_count": stream.reconnect_count,
            "recovery_count": stream.recovery_count,
            "messages_received": stream.messages_received,
            "snapshot_count": stream.snapshot_count,
            "sequence_gaps": stream.sequence_gap_count,
            "error": stream.last_error,
            "book_valid": book_valid,
            "best_bid": best_bid,
            "best_ask": best_ask,
            "bid_level_count": len(bids_snapshot),
            "ask_level_count": len(asks_snapshot),
        }

    def status(self) -> dict[str, Any]:
        now = time.time()
        return {
            "mode": "BINANCE_USDM_DEMO_PUBLIC_BOOKS",
            "observed_at_ms": int(now * 1000),
            "max_symbols": self.max_symbols,
            "max_concurrent_handshakes": self.max_concurrent_handshakes,
            "active_symbols": sorted(list(self.streams.keys())),
            "symbol_status": {
                symbol: self._stream_diagnostics(stream, now)
                for symbol, stream in list(self.streams.items())
            },
        }
