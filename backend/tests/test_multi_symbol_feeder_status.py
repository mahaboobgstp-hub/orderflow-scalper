import time
import unittest

from app.market_data.backend_stream import BinanceOrderBookStream
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder


class MultiSymbolFeederStatusTests(unittest.TestCase):
    def setUp(self):
        self.feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        self.stream = BinanceOrderBookStream("BTCUSDT")
        now = time.time()
        self.stream.connected = True
        self.stream.synchronized = True
        self.stream.connected_at = now - 30
        self.stream.synchronized_since = now - 30
        self.stream.last_sync_at = now - 30
        self.stream.last_event_at = now - 0.1
        self.stream.last_book_update_at = now - 0.2
        self.stream.last_update_id = 12345
        self.stream.bids = {100.0: 2.0, 99.9: 3.0}
        self.stream.asks = {100.1: 1.5, 100.2: 2.5}
        self.stream.connection_attempt_count = 1
        self.stream.successful_connection_count = 1
        self.stream.reconnect_count = 0
        self.stream.recovery_count = 0
        self.stream.snapshot_count = 1
        self.stream.sequence_gap_count = 0
        self.stream.messages_received = 500
        self.stream.depth_events_received = 420
        self.stream.last_depth_event_at = now - 0.15
        self.stream.last_depth_first_update_id = 12340
        self.stream.last_depth_final_update_id = 12345
        self.stream.last_depth_previous_final_id = 12339
        self.feeder.streams["BTCUSDT"] = self.stream

    def test_status_exposes_certification_counters_and_timestamps(self):
        status = self.feeder.status()["symbol_status"]["BTCUSDT"]
        self.assertTrue(status["connected"])
        self.assertTrue(status["synchronized"])
        self.assertFalse(status["stale"])
        self.assertTrue(status["book_valid"])
        self.assertEqual(status["last_update_id"], 12345)
        self.assertEqual(status["reconnect_count"], 0)
        self.assertEqual(status["recovery_count"], 0)
        self.assertEqual(status["snapshot_count"], 1)
        self.assertEqual(status["sequence_gaps"], 0)
        self.assertEqual(status["depth_events_received"], 420)
        self.assertLessEqual(status["last_depth_event_age_seconds"], 3.0)
        self.assertEqual(status["last_depth_first_update_id"], 12340)
        self.assertEqual(status["last_depth_final_update_id"], 12345)
        self.assertEqual(status["last_depth_previous_final_id"], 12339)
        self.assertIsNotNone(status["connected_at"])
        self.assertIsNotNone(status["synchronized_since"])
        self.assertLessEqual(status["last_book_update_age_seconds"], 3.0)
        self.assertLess(status["best_bid"], status["best_ask"])

    def test_crossed_book_is_marked_invalid(self):
        self.stream.asks = {99.0: 1.0}
        status = self.feeder.status()["symbol_status"]["BTCUSDT"]
        self.assertFalse(status["book_valid"])

    def test_nonfinite_level_is_marked_invalid(self):
        self.stream.bids = {float("nan"): 1.0}
        status = self.feeder.status()["symbol_status"]["BTCUSDT"]
        self.assertFalse(status["book_valid"])

    def test_disconnected_or_stale_stream_is_marked_stale(self):
        self.stream.connected = False
        self.stream.synchronized = False
        self.stream.last_book_update_at = time.time() - 5
        status = self.feeder.status()["symbol_status"]["BTCUSDT"]
        self.assertTrue(status["stale"])
        self.assertFalse(status["healthy"])


if __name__ == "__main__":
    unittest.main()
