"""Isolated, read-only Stage 1 certification endpoint. No Supabase or private exchange credentials."""
from __future__ import annotations

import asyncio
import time
from collections import Counter
from contextlib import asynccontextmanager

from fastapi import FastAPI
from app.services.coin_scanner import CoinMarketScanner


class RecordingScanner(CoinMarketScanner):
    def __init__(self):
        super().__init__(min_quote_volume_usdt=1_000_000)
        self.request_paths: list[str] = []

    async def _get(self, client, path, params=None):
        self.request_paths.append(path)
        return await super()._get(client, path, params)


async def run_stage1_certification() -> dict:
    scanner = RecordingScanner()
    started = time.perf_counter()
    snapshot = await scanner.discover_universe()
    duration = time.perf_counter() - started

    expected = Counter({
        "/fapi/v1/exchangeInfo": 1,
        "/fapi/v1/ticker/24hr": 1,
    })
    if Counter(scanner.request_paths) != expected:
        raise AssertionError(f"Unexpected Stage 1 REST calls: {scanner.request_paths!r}")

    universe_count = int(snapshot.get("universe_count", 0))
    symbols = snapshot.get("symbols")
    markets = snapshot.get("markets")
    if universe_count <= 0 or not isinstance(symbols, list) or not isinstance(markets, list):
        raise AssertionError("Invalid Demo contract-universe snapshot")
    if len(symbols) != len(set(symbols)):
        raise AssertionError("Duplicate eligible symbols")
    if symbols != [row.get("symbol") for row in markets]:
        raise AssertionError("Eligible symbols do not match market records")
    if len(symbols) > universe_count:
        raise AssertionError("Eligible count exceeds contract universe")

    score_eligible = [
        row for row in markets
        if float(row.get("suitability_score", 0) or 0) >= 70.0
    ]
    if not score_eligible:
        raise AssertionError("No symbols passed the configured suitability threshold")
    if duration > 15.0:
        raise AssertionError(f"Discovery took too long: {duration:.3f}s")

    return {
        "certification": "STAGE1_LIVE_DEMO_DISCOVERY",
        "result": "PASS",
        "exchange": snapshot.get("exchange"),
        "universe_count": universe_count,
        "basic_eligible_count": len(symbols),
        "configured_score_eligible_count": len(score_eligible),
        "missing_ticker_count": snapshot.get("missing_ticker_count", 0),
        "duration_seconds": round(duration, 3),
        "request_paths": scanner.request_paths,
        "order_book_or_websocket_requests": 0,
        "sample_eligible_symbols": [row["symbol"] for row in score_eligible[:10]],
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        app.state.stage1_result = await run_stage1_certification()
    except Exception as exc:
        app.state.stage1_result = {
            "certification": "STAGE1_LIVE_DEMO_DISCOVERY",
            "result": "FAILED",
            "error_type": type(exc).__name__,
            "error": str(exc)[:300],
        }
    yield


app = FastAPI(title="OrderFlow Stage 1 Certification", lifespan=lifespan)


@app.get("/health")
async def health():
    result = getattr(app.state, "stage1_result", None)
    return {"status": "READY" if result else "STARTING"}


@app.get("/result")
async def result():
    return getattr(app.state, "stage1_result", {"result": "STARTING"})
