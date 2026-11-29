"""Bounded multi-symbol Binance USD-M Futures demo order-book feeder.

Each symbol uses the existing sequence-synchronized REST snapshot + depth WebSocket
implementation. This module manages symbol streams only; it never places orders.
"""
from __future__ import annotations

import asyncio
import time
from typing import Callable, Any

from app.market_data.backend_stream import BinanceOrderBookStream


class MultiSymbolOrderBookFeeder:
    def __init__(self, on_book: Callable[[dict[str, Any]], None], on_trade: Callable[[dict[str, Any]], None] | None = None, max_symbols: int = 20):
        self.on_book = on_book
        self.on_trade = on_trade
        self.max_symbols = max(1, min(int(max_symbols), 50))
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
        requested = requested[: self.max_symbols]
        async with self._lock:
            to_stop = [s for s in self.streams if s not in requested]
            to_start = [s for s in requested if s not in self.streams]
            for symbol in to_stop:
                stream = self.streams.pop(symbol)
                await stream.stop()
            for symbol in to_start:
                stream = BinanceOrderBookStream(symbol=symbol, on_book=self.on_book, on_trade=self.on_trade)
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

    def status(self) -> dict[str, Any]:
        return {
            "mode": "BINANCE_USDM_DEMO_PUBLIC_BOOKS",
            "max_symbols": self.max_symbols,
            "active_symbols": sorted(self.streams),
            "symbol_status": {
                symbol: {
                    "connected": stream.connected,
                    "synchronized": stream.synchronized,
                    "stale": stream.last_book_update_at is None or
                        (time.time() - stream.last_book_update_at) > stream.stale_after_seconds,
                    "messages_received": stream.messages_received,
                    "last_update_id": stream.last_update_id,
                    "sequence_gaps": stream.sequence_gap_count,
                    "error": stream.last_error,
                }
                for symbol, stream in self.streams.items()
            },
        }
