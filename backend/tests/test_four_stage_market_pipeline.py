import asyncio

from app.services.coin_scanner import CoinMarketScanner


class FakeClient:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


def run(coro):
    return asyncio.run(coro)


def test_stage1_discovers_only_trading_usdt_perpetual_contracts():
    scanner = CoinMarketScanner()
    async def fake_get(client, path, params=None):
        return {"symbols": [
            {"symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
            {"symbol": "ETHUSDT", "status": "TRADING", "contractType": "CURRENT_QUARTER", "quoteAsset": "USDT"},
            {"symbol": "SOLUSDC", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDC"},
            {"symbol": "OLDUSDT", "status": "BREAK", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
        ]}
    scanner._get = fake_get
    result = run(scanner.discover_universe())
    assert result["symbols"] == ["BTCUSDT"]
    assert result["count"] == 1
    assert result["refreshed_at_ms"] > 0


def test_stage2_uses_bulk_tickers_and_returns_eligible_pairs_without_klines():
    scanner = CoinMarketScanner(min_quote_volume_usdt=1_000_000)
    calls = []
    async def fake_get(client, path, params=None):
        calls.append(path)
        if path.endswith("/ticker/24hr"):
            return [{"symbol": "BTCUSDT", "lastPrice": "100", "highPrice": "103",
                     "lowPrice": "97", "quoteVolume": "50000000", "count": "50000",
                     "priceChangePercent": "2"}]
        if path.endswith("/ticker/bookTicker"):
            # A wide spread is reported for Stage 3 to validate against current feed;
            # Stage 2 must not discard a pair on this fast-changing condition.
            return [{"symbol": "BTCUSDT", "bidPrice": "99", "askPrice": "101"}]
        raise AssertionError(f"Unexpected REST request: {path}")
    scanner._get = fake_get
    result = run(scanner.filter_universe({"symbols": ["BTCUSDT"], "count": 1}))
    assert calls == ["/fapi/v1/ticker/24hr", "/fapi/v1/ticker/bookTicker"]
    assert result["universe_count"] == 1
    assert result["total_symbols_scanned"] == 1
    assert result["candidate_count"] == 1
    assert result["markets"][0]["symbol"] == "BTCUSDT"
    assert result["markets"][0]["spread_pct"] > scanner.max_spread_pct
    assert result["markets"][0]["status"] == "CANDIDATE"
