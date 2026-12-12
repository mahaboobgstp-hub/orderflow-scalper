import asyncio
import time
import unittest
from unittest.mock import patch

from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
from app.services.coin_scanner import CoinMarketScanner
from app.services.imbalance_detector import OrderBookImbalanceDetector
from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


class FakeStream:
    def __init__(self, symbol, on_book=None, on_trade=None):
        self.symbol = symbol
        self.started = False
        self._stop_event = asyncio.Event()

    def _record_disconnect(self, reason):
        self.started = False

    async def stop(self):
        self.started = False
        self._stop_event.set()


class UnboundedMarketPipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_feeder_accepts_more_than_fifty_symbols_without_implicit_cap(self):
        symbols = [f"T{i:03d}USDT" for i in range(75)]
        with patch("app.market_data.multi_symbol_feeder.BinanceOrderBookStream", FakeStream):
            feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)

            async def fake_group_runner(group_id, group_symbols, stop_event, update_queue):
                await stop_event.wait()

            feeder._run_group_forever = fake_group_runner
            result = await feeder.set_symbols(symbols)
            self.assertEqual(len(result["requested"]), 75)
            self.assertEqual(len(result["active"]), 75)
            self.assertIsNone(feeder.max_symbols)
            self.assertEqual(feeder.max_concurrent_handshakes, 4)
            self.assertLessEqual(result["websocket_group_count"], 8)
            self.assertLess(result["websocket_group_count"], len(symbols))
            self.assertEqual(sum(len(group) for group in feeder._group_symbols.values()), 75)
            await feeder.stop()

    async def test_same_membership_restarts_a_group_whose_task_exited(self):
        with patch("app.market_data.multi_symbol_feeder.BinanceOrderBookStream", FakeStream):
            feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)

            async def fake_group_runner(group_id, group_symbols, stop_event, update_queue):
                await stop_event.wait()

            feeder._run_group_forever = fake_group_runner
            symbols = ["BTCUSDT", "ETHUSDT"]
            await feeder.set_symbols(symbols)
            group_id = next(iter(feeder._group_tasks))
            original_task = feeder._group_tasks[group_id]
            original_task.cancel()
            await asyncio.gather(original_task, return_exceptions=True)

            result = await feeder.set_symbols(symbols)
            replacement_task = feeder._group_tasks[group_id]
            self.assertIsNot(replacement_task, original_task)
            self.assertFalse(replacement_task.done())
            self.assertEqual(result["active"], sorted(symbols))
            self.assertEqual(feeder._group_symbols[group_id], sorted(symbols))
            await feeder.stop()

    async def test_scanner_returns_all_candidates_when_limit_is_omitted(self):
        symbols = [f"T{i:03d}USDT" for i in range(125)]
        scanner = CoinMarketScanner(min_quote_volume_usdt=1_000_000)
        kline_calls = 0
        active_kline_calls = 0
        peak_kline_calls = 0

        async def fake_get(client, path, params=None):
            nonlocal kline_calls, active_kline_calls, peak_kline_calls
            if path.endswith("/klines"):
                kline_calls += 1
                active_kline_calls += 1
                peak_kline_calls = max(peak_kline_calls, active_kline_calls)
                await asyncio.sleep(0)
                active_kline_calls -= 1
                return [[0, 0, 0, 0, 0, 0, 0, 100], [0, 0, 0, 0, 0, 0, 0, 100], [0, 0, 0, 0, 0, 0, 0, 120]]
            if path.endswith("/exchangeInfo"):
                return {"symbols": [
                    {"symbol": symbol, "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"}
                    for symbol in symbols
                ]}
            if path.endswith("/ticker/24hr"):
                return [
                    {"symbol": symbol, "lastPrice": "100", "highPrice": "103", "lowPrice": "97",
                     "quoteVolume": "2000000", "count": "12000", "priceChangePercent": "2"}
                    for symbol in symbols
                ]
            if path.endswith("/ticker/bookTicker"):
                return [{"symbol": symbol, "bidPrice": "99.99", "askPrice": "100.01"} for symbol in symbols]
            raise AssertionError(f"Unexpected scanner endpoint: {path}")

        scanner._get = fake_get
        result = await scanner.scan()
        self.assertEqual(result["total_symbols_scanned"], 125)
        self.assertEqual(result["candidate_count"], 125)
        self.assertEqual(result["selected_count"], 125)
        self.assertEqual(len(result["markets"]), 125)
        self.assertEqual(kline_calls, 250)
        self.assertLessEqual(peak_kline_calls, 10)
        self.assertIsNone(scanner.shortlist_for_activity)

    def test_runtime_selects_every_qualified_symbol_without_top_n_cap(self):
        runtime = object.__new__(AutonomousPaperRuntime)
        markets = [{"symbol": f"T{i:03d}USDT"} for i in range(60)]
        selected = runtime._select_order_book_feed_symbols(markets)
        self.assertEqual(len(selected), 60)
        self.assertEqual(len(set(selected)), 60)

    def test_imbalance_detector_returns_all_supported_price_groupings(self):
        book = {
            "exchange": "binance",
            "symbol": "BTCUSDT",
            "synchronized": True,
            "stale": False,
            "age_seconds": 0.1,
            "integrity_error": None,
            "bids": [[100.0, 4.0], [99.9, 2.0], [99.8, 1.0]],
            "asks": [[100.1, 2.0], [100.2, 2.0], [100.3, 1.0]],
        }
        result = OrderBookImbalanceDetector().analyze(book, levels=3)
        self.assertEqual(
            [row["increment"] for row in result["price_grouping"]],
            list(OrderBookImbalanceDetector.SUPPORTED_PRICE_GROUPING_INCREMENTS),
        )
        self.assertEqual(len(result["price_grouping"]), 10)
        for grouping in result["price_grouping"]:
            self.assertGreater(grouping["bid_bucket_count"], 0)
            self.assertGreater(grouping["ask_bucket_count"], 0)
            self.assertGreaterEqual(grouping["imbalance"], -1)
            self.assertLessEqual(grouping["imbalance"], 1)

    def test_runtime_supplies_layer_one_imbalance_to_decision_engine(self):
        class MarketData:
            def get_book(self, exchange, symbol):
                return {
                    "exchange": exchange, "symbol": symbol, "synchronized": True,
                    "stale": False, "age_seconds": 0.1, "integrity_error": None,
                    "bids": [[100.0, 4.0], [99.9, 2.0]],
                    "asks": [[100.1, 2.0], [100.2, 2.0]],
                }

            def get_recent_trades(self, exchange, symbol, limit):
                return []

        class Imbalance:
            def analyze(self, book, levels=20):
                return {"metrics": {"weighted_imbalance": 0.25}, "quality": {"score": 90}}

        class Paper:
            positions = []
            orders = []
            closed_trades = []
            fee_rate = 0.0004

            def account(self):
                return {"equity": 1000, "initial_equity": 1000}

        class Risk:
            def evaluate_runtime_gate(self, **kwargs):
                return {"blockers": [], "allowed": True}

        class Decision:
            captured = None

            def evaluate(self, symbol, inputs, risk):
                self.captured = inputs
                return {"entry_eligible": False, "decision": "HOLD", "side": "NEUTRAL"}

        decision = Decision()
        runtime = AutonomousPaperRuntime(
            scanner=None, paper_engine=Paper(), config={},
            watchlist=[], market_data=MarketData(), imbalance=Imbalance(),
            risk_engine=Risk(), decision_engine=decision,
        )
        runtime._evaluate_symbol(
            {"symbol": "BTCUSDT", "last_price": 100, "spread_pct": 0.02,
             "quote_volume_24h": 1_000_000, "range_24h_pct": 2, "price_change_24h_pct": 1},
            None,
        )
        self.assertIsNotNone(decision.captured["imbalance"])
        self.assertEqual(decision.captured["imbalance"]["metrics"]["weighted_imbalance"], 0.25)


    async def test_runtime_waits_for_fresh_synchronized_books_before_evaluation(self):
        class MarketData:
            def __init__(self):
                self.ready = {"BTCUSDT": False, "ETHUSDT": True}

            def get_book(self, exchange, symbol):
                if not self.ready.get(symbol):
                    return {"synchronized": False, "stale": False}
                return {"synchronized": True, "stale": False, "integrity_error": None}

        runtime = object.__new__(AutonomousPaperRuntime)
        runtime.market_data = MarketData()

        async def make_ready():
            await asyncio.sleep(0.05)
            runtime.market_data.ready["BTCUSDT"] = True

        task = asyncio.create_task(make_ready())
        result = await runtime._wait_for_order_books(
            ["BTCUSDT", "ETHUSDT"], timeout_seconds=0.5
        )
        await task
        self.assertEqual(result["ready"], ["BTCUSDT", "ETHUSDT"])
        self.assertEqual(result["waiting"], [])

    async def test_runtime_reports_symbols_whose_books_do_not_synchronize(self):
        class MarketData:
            def get_book(self, exchange, symbol):
                return {"synchronized": False, "stale": False}

        runtime = object.__new__(AutonomousPaperRuntime)
        runtime.market_data = MarketData()
        result = await runtime._wait_for_order_books(
            ["BTCUSDT"], timeout_seconds=0.01
        )
        self.assertEqual(result["ready"], [])
        self.assertEqual(result["waiting"], ["BTCUSDT"])


    def test_feeder_status_reports_a_consistent_book_snapshot(self):
        class DiagnosticStream:
            symbol = "BTCUSDT"
            connected = True
            synchronized = True
            stale_after_seconds = 3.0
            last_book_update_at = time.time()
            last_event_at = time.time()
            last_sync_at = time.time()
            connected_at = time.time()
            synchronized_since = time.time()
            last_sync_at = time.time()
            last_disconnect_at = None
            last_disconnect_reason = None
            last_reconnect_at = None
            last_recovery_at = None
            connection_attempt_count = 1
            successful_connection_count = 1
            reconnect_count = 0
            recovery_count = 0
            messages_received = 2
            snapshot_count = 1
            sequence_gap_count = 0
            last_update_id = 10
            last_error = None
            bids = {100.0: 2.0, 99.0: 1.0}
            asks = {101.0: 3.0, 102.0: 1.0}

        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        feeder.streams["BTCUSDT"] = DiagnosticStream()
        status = feeder.status()
        btc = status["symbol_status"]["BTCUSDT"]
        self.assertTrue(btc["book_valid"])
        self.assertEqual(btc["best_bid"], 100.0)
        self.assertEqual(btc["best_ask"], 101.0)
        self.assertEqual(btc["bid_level_count"], 2)
        self.assertEqual(btc["ask_level_count"], 2)


if __name__ == "__main__":
    unittest.main()
