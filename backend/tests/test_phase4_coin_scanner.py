import unittest
from unittest.mock import patch
from app.services.coin_scanner import CoinMarketScanner

class ScannerTests(unittest.TestCase):
    def test_scanner_is_pinned_to_binance_futures_demo_host(self):
        self.assertEqual(CoinMarketScanner.BASE_URL, "https://demo-fapi.binance.com")

    def test_numeric_and_score_helpers(self):
        self.assertEqual(CoinMarketScanner._number("12.5"), 12.5)
        self.assertEqual(CoinMarketScanner._number("bad"), 0.0)
        self.assertEqual(CoinMarketScanner._clamp(150), 100)
        self.assertEqual(CoinMarketScanner._clamp(-2), 0)

    def test_activity_request_concurrency_is_bounded(self):
        scanner = CoinMarketScanner(activity_request_concurrency=999)
        self.assertEqual(scanner.activity_request_concurrency, 20)
        scanner = CoinMarketScanner(activity_request_concurrency=0)
        self.assertEqual(scanner.activity_request_concurrency, 1)

    def test_scan_includes_all_trading_contracts_without_symbol_or_quality_filters(self):
        class Response:
            def __init__(self, data):
                self.data = data
            def raise_for_status(self):
                pass
            def json(self):
                return self.data

        exchange_info = {"symbols": [
            {"symbol": "GOODUSDT", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
            {"symbol": "BADUSDT", "status": "BREAK", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
            {"symbol": "NONPERPUSDT", "status": "TRADING", "contractType": "CURRENT_QUARTER", "quoteAsset": "USDT"},
        ]}
        ticker_rows = [
            {"symbol": "GOODUSDT", "lastPrice": "100",
             "highPrice": "110", "lowPrice": "90", "quoteVolume": "8000000", "count": "15000",
             "priceChangePercent": "3"},
            {"symbol": "BADUSDT", "lastPrice": "100",
             "highPrice": "110", "lowPrice": "90", "quoteVolume": "8000000", "count": "15000",
             "priceChangePercent": "3"},
            {"symbol": "NONPERPUSDT", "lastPrice": "100",
             "highPrice": "110", "lowPrice": "90", "quoteVolume": "8000000", "count": "15000",
             "priceChangePercent": "3"},
            {"symbol": "INVALIDUSDT", "lastPrice": "0",
             "highPrice": "0", "lowPrice": "0", "quoteVolume": "1", "count": "0",
             "priceChangePercent": "0"},
        ]
        book_ticker_rows = [
            {"symbol": "GOODUSDT", "bidPrice": "99.95", "askPrice": "100.05"},
            {"symbol": "BADUSDT", "bidPrice": "99.9", "askPrice": "100.1"},
            {"symbol": "NONPERPUSDT", "bidPrice": "99.9", "askPrice": "100.1"},
            {"symbol": "INVALIDUSDT", "bidPrice": "0", "askPrice": "0"},
        ]
        kline_rows = [
            [0, "100", "101", "99", "100", "1", 0, "100"],
            [0, "100", "101", "99", "100", "1", 0, "150"],
            [0, "100", "101", "99", "100", "1", 0, "200"],
        ]

        class FakeClient:
            def __init__(self, *args, **kwargs):
                pass
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            async def get(self, url, params=None):
                if url.endswith("/fapi/v1/exchangeInfo"):
                    return Response(exchange_info)
                if url.endswith("/fapi/v1/ticker/24hr"):
                    return Response(ticker_rows)
                if url.endswith("/fapi/v1/ticker/bookTicker"):
                    return Response(book_ticker_rows)
                if url.endswith("/fapi/v1/klines"):
                    return Response(kline_rows)
                raise AssertionError("Unexpected URL: " + url)

        scanner = CoinMarketScanner()
        with patch("app.services.coin_scanner.httpx.AsyncClient", FakeClient):
            result = __import__("asyncio").run(scanner.scan(limit=10, include_rejected=True))

        symbols = [m["symbol"] for m in result["markets"]]
        self.assertIn("GOODUSDT", symbols)
        self.assertNotIn("BADUSDT", symbols)  # Exchange status is not TRADING.
        self.assertIn("NONPERPUSDT", symbols)  # Contract type is not restricted.
        self.assertEqual(result["total_symbols_scanned"], 2)
        self.assertEqual(result["candidate_count"], 2)
        self.assertEqual(result["selected_count"], 2)  # limit=10 never truncates discovery.
        good = next(m for m in result["markets"] if m["symbol"] == "GOODUSDT")
        self.assertEqual(good["status"], "CANDIDATE")
        self.assertIsNone(good["volume_acceleration_ratio_5m"])
        self.assertEqual(good["activity_acceleration_label"], "NOT_REQUESTED_IN_STAGE_1")
        self.assertGreater(good["suitability_score"], 0)
        components = good["score_components"]
        self.assertEqual(components["liquidity"], 35)
        self.assertEqual(components["spread"], 15)
        self.assertEqual(components["volatility"], 10)
        self.assertEqual(components["trade_activity"], 20)
        self.assertIsNone(good["activity_acceleration_score"])
        self.assertLessEqual(good["suitability_score"], 95)
        self.assertEqual(result["criteria"]["per_symbol_requests"], 0)
        self.assertEqual(scanner.last_scan, result)

    def test_get_retries_transient_5xx_and_succeeds(self):
        class Response:
            def __init__(self, status_code, data):
                self.status_code = status_code
                self.data = data
            def raise_for_status(self):
                if self.status_code >= 400:
                    request = __import__("httpx").Request("GET", "https://test.invalid")
                    response = __import__("httpx").Response(self.status_code, request=request)
                    raise __import__("httpx").HTTPStatusError("HTTP failure", request=request, response=response)
            def json(self):
                return self.data

        class Client:
            def __init__(self):
                self.calls = 0
            async def get(self, url, params=None):
                self.calls += 1
                if self.calls < 3:
                    return Response(503, {})
                return Response(200, {"ok": True})

        scanner = CoinMarketScanner()
        client = Client()
        result = __import__("asyncio").run(scanner._get(client, "/test"))
        self.assertEqual(result, {"ok": True})
        self.assertEqual(client.calls, 3)

    def test_get_does_not_retry_permanent_4xx(self):
        class Client:
            def __init__(self):
                self.calls = 0
            async def get(self, url, params=None):
                self.calls += 1
                request = __import__("httpx").Request("GET", url)
                response = __import__("httpx").Response(400, request=request)
                raise __import__("httpx").HTTPStatusError("bad request", request=request, response=response)

        scanner = CoinMarketScanner()
        client = Client()
        with self.assertRaises(__import__("httpx").HTTPStatusError):
            __import__("asyncio").run(scanner._get(client, "/test"))
        self.assertEqual(client.calls, 1)

    def test_candidate_qualification_and_rejection_threshold_boundaries(self):
        class Response:
            def __init__(self, data):
                self.data = data
            def raise_for_status(self):
                pass
            def json(self):
                return self.data

        symbols = ["BOUNDARYUSDT", "LOWVOLUSDT", "WIDEUSDT", "LOWRANGEUSDT", "EXTREMEUSDT"]
        exchange_info = {"symbols": [
            {"symbol": s, "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"}
            for s in symbols
        ]}
        ticker_rows = [
            {"symbol": "BOUNDARYUSDT", "lastPrice": "100", "highPrice": "100.5", "lowPrice": "99.5",
             "quoteVolume": "5000000", "count": "15000", "priceChangePercent": "2"},
            {"symbol": "LOWVOLUSDT", "lastPrice": "100", "highPrice": "102", "lowPrice": "98",
             "quoteVolume": "4999999", "count": "15000", "priceChangePercent": "2"},
            {"symbol": "WIDEUSDT", "lastPrice": "100", "highPrice": "102", "lowPrice": "98",
             "quoteVolume": "5100000", "count": "15000", "priceChangePercent": "2"},
            {"symbol": "LOWRANGEUSDT", "lastPrice": "100", "highPrice": "100.4", "lowPrice": "99.6",
             "quoteVolume": "5100000", "count": "15000", "priceChangePercent": "2"},
            {"symbol": "EXTREMEUSDT", "lastPrice": "100", "highPrice": "120", "lowPrice": "80",
             "quoteVolume": "5100000", "count": "15000", "priceChangePercent": "2"},
        ]
        books = [
            {"symbol": "BOUNDARYUSDT", "bidPrice": "99.94", "askPrice": "100.06"},
            {"symbol": "LOWVOLUSDT", "bidPrice": "99.975", "askPrice": "100.025"},
            {"symbol": "WIDEUSDT", "bidPrice": "99.935", "askPrice": "100.065"},
            {"symbol": "LOWRANGEUSDT", "bidPrice": "99.975", "askPrice": "100.025"},
            {"symbol": "EXTREMEUSDT", "bidPrice": "99.975", "askPrice": "100.025"},
        ]
        klines = [
            [0, "100", "101", "99", "100", "1", 0, "100"],
            [0, "100", "101", "99", "100", "1", 0, "150"],
            [0, "100", "101", "99", "100", "1", 0, "200"],
        ]

        class FakeClient:
            def __init__(self, *args, **kwargs):
                pass
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            async def get(self, url, params=None):
                if url.endswith("/fapi/v1/exchangeInfo"):
                    return Response(exchange_info)
                if url.endswith("/fapi/v1/ticker/24hr"):
                    return Response(ticker_rows)
                if url.endswith("/fapi/v1/ticker/bookTicker"):
                    return Response(books)
                if url.endswith("/fapi/v1/klines"):
                    return Response(klines)
                raise AssertionError("Unexpected URL: " + url)

        scanner = CoinMarketScanner()
        with patch("app.services.coin_scanner.httpx.AsyncClient", FakeClient):
            result = __import__("asyncio").run(scanner.scan(limit=100, include_rejected=True))

        by_symbol = {m["symbol"]: m for m in result["markets"]}
        self.assertEqual(result["total_symbols_scanned"], 5)
        self.assertEqual(result["candidate_count"], 5)
        self.assertEqual(result["selected_count"], 5)  # limit=100 is compatibility-only.
        for symbol in symbols:
            self.assertEqual(by_symbol[symbol]["status"], "CANDIDATE")
            self.assertEqual(by_symbol[symbol]["rejection_reasons"], [])
        self.assertEqual(result["criteria"]["stage1_quality_filters"], "DISABLED")
        self.assertEqual(result["criteria"]["symbol_limit"], "NONE")


    def test_scan_returns_more_than_100_trading_symbols_even_when_legacy_limit_is_100(self):
        class Response:
            def __init__(self, data):
                self.data = data
            def raise_for_status(self):
                pass
            def json(self):
                return self.data

        symbols = [f"PAIR{i:03d}USDT" for i in range(137)]
        exchange_info = {"symbols": [
            {"symbol": symbol, "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"}
            for symbol in symbols
        ]}
        tickers = [
            {"symbol": symbol, "lastPrice": "10", "highPrice": "11", "lowPrice": "9",
             "quoteVolume": "1000", "count": "10", "priceChangePercent": "0"}
            for symbol in symbols
        ]
        books = [
            {"symbol": symbol, "bidPrice": "9.99", "askPrice": "10.01"}
            for symbol in symbols
        ]

        class FakeClient:
            def __init__(self, *args, **kwargs):
                pass
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            async def get(self, url, params=None):
                if url.endswith("/fapi/v1/exchangeInfo"):
                    return Response(exchange_info)
                if url.endswith("/fapi/v1/ticker/24hr"):
                    return Response(tickers)
                if url.endswith("/fapi/v1/ticker/bookTicker"):
                    return Response(books)
                raise AssertionError("Unexpected Stage 1 request: " + url)

        scanner = CoinMarketScanner()
        with patch("app.services.coin_scanner.httpx.AsyncClient", FakeClient):
            result = __import__("asyncio").run(scanner.scan(limit=100))

        self.assertEqual(result["total_symbols_scanned"], 137)
        self.assertEqual(result["candidate_count"], 137)
        self.assertEqual(result["selected_count"], 137)
        self.assertEqual({m["symbol"] for m in result["markets"]}, set(symbols))
        self.assertEqual(result["criteria"]["symbol_limit"], "NONE")

if __name__ == "__main__":
    unittest.main()
