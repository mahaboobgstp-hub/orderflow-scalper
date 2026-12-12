"""Live, read-only Stage 1 certification against Binance Futures Demo public REST."""
from __future__ import annotations

import asyncio
import json
import time
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.services.coin_scanner import CoinMarketScanner


class RecordingScanner(CoinMarketScanner):
    def __init__(self):
        super().__init__(min_quote_volume_usdt=1_000_000)
        self.request_paths: list[str] = []

    async def _get(self, client, path, params=None):
        self.request_paths.append(path)
        return await super()._get(client, path, params)


async def certify() -> None:
    scanner = RecordingScanner()
    started = time.perf_counter()
    snapshot = await scanner.discover_universe()
    duration = time.perf_counter() - started

    expected = Counter({
        "/fapi/v1/exchangeInfo": 1,
        "/fapi/v1/ticker/24hr": 1,
    })
    actual = Counter(scanner.request_paths)
    if actual != expected:
        raise AssertionError(
            f"Stage 1 made unexpected REST calls: {scanner.request_paths!r}"
        )

    universe_count = int(snapshot.get("universe_count", 0))
    symbols = snapshot.get("symbols")
    markets = snapshot.get("markets")
    if universe_count <= 0 or not isinstance(symbols, list) or not isinstance(markets, list):
        raise AssertionError("Stage 1 returned an invalid Demo universe/eligibility snapshot")
    if len(symbols) != len(set(symbols)):
        raise AssertionError("Stage 1 returned duplicate eligible symbols")
    if symbols != [row.get("symbol") for row in markets]:
        raise AssertionError("Stage 1 symbol list does not match its market records")
    if len(symbols) > universe_count:
        raise AssertionError("Stage 1 eligible count exceeds the tradable contract universe")

    min_score = 70.0
    score_eligible = [
        row for row in markets
        if float(row.get("suitability_score", 0) or 0) >= min_score
    ]
    if not score_eligible:
        raise AssertionError("No Demo symbols passed the configured suitability threshold")
    if duration > 15.0:
        raise AssertionError(f"Stage 1 discovery exceeded 15 seconds: {duration:.3f}s")

    print(json.dumps({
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
    }, indent=2))


if __name__ == "__main__":
    asyncio.run(certify())
