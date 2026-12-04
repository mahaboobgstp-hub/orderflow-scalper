import pytest
import httpx

from app.services.coin_scanner import CoinMarketScanner


class ScanClient:
    def __init__(self, responses):
        self.responses = responses

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None


def valid_exchange_info():
    return {"symbols": [{"symbol": "TESTUSDT", "status": "TRADING",
                        "contractType": "PERPETUAL", "quoteAsset": "USDT"}]}


def valid_ticker():
    return {"symbol": "TESTUSDT", "lastPrice": "10", "highPrice": "11",
            "lowPrice": "9.5", "quoteVolume": "10000000", "count": "20000",
            "priceChangePercent": "2"}


def valid_book():
    return {"symbol": "TESTUSDT", "bidPrice": "9.999", "askPrice": "10.001"}


@pytest.mark.asyncio
async def test_scan_fails_closed_for_malformed_exchange_info(monkeypatch):
    scanner = CoinMarketScanner()
    async def fake_get(client, path, params=None):
        if path.endswith("exchangeInfo"):
            return {"symbols": "not-a-list"}
        return []
    monkeypatch.setattr(scanner, "_get", fake_get)
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: ScanClient({}))
    with pytest.raises(ValueError, match="Invalid exchangeInfo"):
        await scanner.scan()


@pytest.mark.asyncio
async def test_scan_retains_trading_symbol_when_book_data_is_crossed(monkeypatch):
    scanner = CoinMarketScanner()
    async def fake_get(client, path, params=None):
        if path.endswith("exchangeInfo"):
            return valid_exchange_info()
        if path.endswith("ticker/24hr"):
            return [None, {"symbol": "TESTUSDT"}, valid_ticker()]
        if path.endswith("bookTicker"):
            return [{"symbol": "TESTUSDT", "bidPrice": "10.1", "askPrice": "10.0"}]
        return []
    monkeypatch.setattr(scanner, "_get", fake_get)
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: ScanClient({}))
    result = await scanner.scan()
    assert len(result["markets"]) == 1
    assert result["candidate_count"] == 1
    assert result["markets"][0]["spread_pct"] is None


@pytest.mark.asyncio
async def test_scan_handles_malformed_kline_rows_without_crashing(monkeypatch):
    scanner = CoinMarketScanner()
    async def fake_get(client, path, params=None):
        if path.endswith("exchangeInfo"):
            return valid_exchange_info()
        if path.endswith("ticker/24hr"):
            return [valid_ticker()]
        if path.endswith("bookTicker"):
            return [valid_book()]
        if path.endswith("klines"):
            return [[0, 0, 0, 0, 0, 0, 0], [0, 0, 0, 0, 0, 0, 0], {"bad": "row"}]
        return []
    monkeypatch.setattr(scanner, "_get", fake_get)
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: ScanClient({}))
    result = await scanner.scan()
    assert len(result["markets"]) == 1
    market = result["markets"][0]
    assert market["volume_acceleration_ratio_5m"] is None
    assert market["activity_acceleration_label"] == "NOT_REQUESTED_IN_STAGE_1"



@pytest.mark.asyncio
async def test_stage1_does_not_make_per_symbol_kline_requests(monkeypatch):
    scanner = CoinMarketScanner()
    symbols = [f"COIN{i}USDT" for i in range(35)]
    exchange_info = {"symbols": [
        {"symbol": symbol, "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"}
        for symbol in symbols
    ]}
    tickers = [
        {"symbol": symbol, "lastPrice": "10", "highPrice": "10.2", "lowPrice": "9.8",
         "quoteVolume": "10000000", "count": "20000", "priceChangePercent": "2"}
        for symbol in symbols
    ]
    books = [
        {"symbol": symbol, "bidPrice": "9.999", "askPrice": "10.001"}
        for symbol in symbols
    ]
    requested_paths = []

    async def fake_get(client, path, params=None):
        requested_paths.append(path)
        if path.endswith("exchangeInfo"):
            return exchange_info
        if path.endswith("ticker/24hr"):
            return tickers
        if path.endswith("bookTicker"):
            return books
        raise AssertionError(f"Unexpected Stage 1 request: {path}")

    monkeypatch.setattr(scanner, "_get", fake_get)
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: ScanClient({}))
    result = await scanner.scan(limit=1)

    assert result["total_symbols_scanned"] == 35
    assert result["candidate_count"] == 35
    assert result["selected_count"] == 35
    assert result["criteria"]["per_symbol_requests"] == 0
    assert len(requested_paths) == 3
    assert all(market["activity_acceleration_label"] == "NOT_REQUESTED_IN_STAGE_1" for market in result["markets"])
