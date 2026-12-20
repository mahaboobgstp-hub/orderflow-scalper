"""Standalone read-only Binance USD-M Demo event recorder for research.

Run as a separate process/service. It has no trading client or order credentials.
It records depth deltas and aggregate trades with exchange and receive timestamps.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
import websockets

LOG = logging.getLogger("research_lab.collector")
REST = "https://demo-fapi.binance.com"
WS = "wss://demo-fstream.binance.com"


class ResearchEventStore:
    def __init__(self, url: str, key: str, client: httpx.AsyncClient | None = None):
        if not url or not key:
            raise ValueError("SUPABASE_URL and service-role key are required")
        headers = {
            "apikey": key,
            "Content-Type": "application/json",
            "Accept-Profile": "research_lab",
            "Content-Profile": "research_lab",
        }
        if not key.startswith("sb_secret_"):
            headers["Authorization"] = f"Bearer {key}"
        self.client = client or httpx.AsyncClient(
            base_url=(url.rstrip("/").removesuffix("/rest/v1") + "/rest/v1/"), headers=headers,
            timeout=httpx.Timeout(15.0, connect=5.0),
        )
        self.owns_client = client is None

    async def append(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        response = await self.client.post("market_events", json=rows, headers={"Prefer": "return=minimal"})
        if response.is_error:
            LOG.error("Supabase research write rejected: status=%s body=%s",
                      response.status_code, response.text[:2000])
            response.raise_for_status()

    async def close(self):
        if self.owns_client:
            await self.client.aclose()


class BinanceResearchCollector:
    def __init__(self, store: ResearchEventStore, symbols: list[str], batch_size: int = 100):
        self.store = store
        self.symbols = sorted({s.strip().upper() for s in symbols if s.strip()})
        if not self.symbols or any(not s.isalnum() or not s.endswith("USDT") for s in self.symbols):
            raise ValueError("symbols must be valid USDT perpetual symbols")
        self.batch_size = max(1, min(500, int(batch_size)))
        self.session_id = str(uuid.uuid4())
        self.buffer: list[dict[str, Any]] = []
        self._flush_lock = asyncio.Lock()
        self.events = 0
        self.gaps = 0
        self.errors = 0

    def _row(self, symbol: str, kind: str, payload: dict[str, Any], *,
             event_ms: int | None = None, first: int | None = None,
             final: int | None = None, previous: int | None = None) -> dict[str, Any]:
        return {
            "session_id": self.session_id, "symbol": symbol, "event_type": kind,
            "exchange_event_ms": event_ms,
            "received_at": datetime.now(timezone.utc).isoformat(),
            "first_update_id": first, "final_update_id": final,
            "previous_final_update_id": previous, "payload": payload,
        }

    async def _append(self, row: dict[str, Any]):
        self.buffer.append(row)
        self.events += 1
        if len(self.buffer) >= self.batch_size:
            await self.flush()

    async def flush(self):
        async with self._flush_lock:
            if not self.buffer:
                return
            batch, self.buffer = self.buffer, []
            try:
                await self.store.append(batch)
            except Exception:
                self.errors += 1
                # Fail closed on persistence: restore the batch at the front.
                # A bounded buffer prevents an unavailable API from exhausting RAM.
                self.buffer = batch + self.buffer
                if len(self.buffer) > self.batch_size * 3:
                    raise RuntimeError("persistence unavailable; bounded buffer reached") from None
                raise

    async def _snapshot(self, symbol: str) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(f"{REST}/fapi/v1/depth",
                                        params={"symbol": symbol, "limit": 1000})
            response.raise_for_status()
            return response.json()

    async def _symbol_stream(self, symbol: str):
        stream = f"{symbol.lower()}@depth@100ms/{symbol.lower()}@aggTrade"
        url = f"{WS}/stream?streams={stream}"
        while True:
            try:
                snapshot = await self._snapshot(symbol)
                snapshot_id = int(snapshot["lastUpdateId"])
                await self._append(self._row(symbol, "SESSION", {
                    "kind": "SNAPSHOT", "last_update_id": snapshot_id,
                    "bids": snapshot.get("bids", []), "asks": snapshot.get("asks", []),
                }))
                synced = False
                last_update = snapshot_id
                async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                              close_timeout=5, max_size=2**20) as socket:
                    async for raw in socket:
                        received_ms = int(time.time() * 1000)
                        message = json.loads(raw)
                        data = message.get("data", message)
                        event_type = data.get("e")
                        if event_type == "aggTrade":
                            await self._append(self._row(
                                symbol, "AGG_TRADE", data,
                                event_ms=int(data.get("T", data.get("E", received_ms))),
                            ))
                            continue
                        if event_type != "depthUpdate":
                            continue
                        first, final = int(data["U"]), int(data["u"])
                        previous = int(data.get("pu", 0)) or None
                        if not synced:
                            if final <= snapshot_id:
                                continue
                            if not (first <= snapshot_id + 1 <= final):
                                await self._append(self._row(symbol, "FEED_GAP", {
                                    "reason": "SNAPSHOT_BRIDGE_MISSED", "snapshot_id": snapshot_id,
                                    "first": first, "final": final,
                                }, event_ms=int(data.get("E", received_ms)), first=first,
                                   final=final, previous=previous))
                                self.gaps += 1
                                raise RuntimeError("depth snapshot bridge missed")
                            synced = True
                        elif previous is not None and previous != last_update:
                            await self._append(self._row(symbol, "FEED_GAP", {
                                "reason": "DEPTH_SEQUENCE_GAP", "expected_previous": last_update,
                                "received_previous": previous,
                            }, event_ms=int(data.get("E", received_ms)), first=first,
                               final=final, previous=previous))
                            self.gaps += 1
                            raise RuntimeError("depth sequence gap")
                        last_update = final
                        await self._append(self._row(
                            symbol, "DEPTH", data, event_ms=int(data.get("E", received_ms)),
                            first=first, final=final, previous=previous,
                        ))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if isinstance(exc, RuntimeError) and str(exc).startswith("persistence unavailable"):
                    LOG.critical("%s", exc)
                    raise
                self.errors += 1
                LOG.warning("research stream reconnect %s: %s", symbol, type(exc).__name__)
                try:
                    await self._append(self._row(symbol, "FEED_GAP", {
                        "reason": "STREAM_RECONNECT", "error_type": type(exc).__name__,
                    }))
                    await self.flush()
                except Exception:
                    LOG.exception("research event persistence failed")
                    await asyncio.sleep(5)
                await asyncio.sleep(1)

    async def run(self):
        await asyncio.gather(*(self._symbol_stream(s) for s in self.symbols))

    async def status(self):
        await self.flush()
        return {"session_id": self.session_id, "symbols": len(self.symbols),
                "events": self.events, "feed_gaps": self.gaps,
                "persistence_or_stream_errors": self.errors, "buffered": len(self.buffer)}


async def main():
    url = os.getenv("SUPABASE_URL", "")
    key = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "") or os.getenv("SUPABASE_SECRET_KEY", "")
    symbols = os.getenv("RESEARCH_SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",")
    store = ResearchEventStore(url, key)
    collector = BinanceResearchCollector(store, symbols)
    try:
        await collector.run()
    finally:
        await collector.flush()
        await store.close()


if __name__ == "__main__":
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    asyncio.run(main())
