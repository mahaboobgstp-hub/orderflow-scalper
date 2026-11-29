import unittest
from app.market_data.unified_engine import UnifiedMarketDataEngine

class BinanceUnifiedSnapshotRegressionTests(unittest.TestCase):
    def setUp(self):
        self.engine = UnifiedMarketDataEngine()

    def test_snapshot_loads_and_marks_valid_book_synchronized(self):
        raw = {"topic": "orderbook.BTCUSDT", "type": "snapshot", "data": {
            "s": "BTCUSDT", "b": [["100", "2"], ["99", "1"]],
            "a": [["101", "3"], ["102", "2"]], "u": 7}}
        result = self.engine.process("binance", raw)
        book = self.engine.get_book("binance", "BTCUSDT")
        self.assertTrue(result["synchronized"])
        self.assertTrue(book["synchronized"])
        self.assertEqual(book["best_bid"], 100.0)
        self.assertEqual(book["best_ask"], 101.0)
        self.assertEqual(book["sequence"], 7)

    def test_empty_snapshot_rejected(self):
        raw = {"topic": "orderbook.BTCUSDT", "type": "snapshot", "data": {
            "s": "BTCUSDT", "b": [], "a": [], "u": 8}}
        result = self.engine.process("binance", raw)
        book = self.engine.get_book("binance", "BTCUSDT")
        self.assertFalse(result["synchronized"])
        self.assertFalse(book["synchronized"])
        self.assertEqual(book["integrity_error"], "Invalid or crossed Binance snapshot")

    def test_crossed_snapshot_rejected(self):
        raw = {"topic": "orderbook.BTCUSDT", "type": "snapshot", "data": {
            "s": "BTCUSDT", "b": [["102", "1"]], "a": [["101", "1"]], "u": 9}}
        result = self.engine.process("binance", raw)
        book = self.engine.get_book("binance", "BTCUSDT")
        self.assertFalse(result["synchronized"])
        self.assertFalse(book["synchronized"])
        self.assertEqual(book["spread"], -1.0)

    def test_new_snapshot_replaces_old_levels(self):
        first = {"topic": "orderbook.BTCUSDT", "type": "snapshot", "data": {
            "s": "BTCUSDT", "b": [["100", "2"]], "a": [["101", "2"]], "u": 10}}
        second = {"topic": "orderbook.BTCUSDT", "type": "snapshot", "data": {
            "s": "BTCUSDT", "b": [["99", "1"]], "a": [["102", "1"]], "u": 11}}
        self.engine.process("binance", first)
        result = self.engine.process("binance", second)
        book = self.engine.get_book("binance", "BTCUSDT")
        self.assertTrue(result["synchronized"])
        self.assertEqual(book["best_bid"], 99.0)
        self.assertEqual(book["best_ask"], 102.0)
        self.assertEqual(book["sequence"], 11)

if __name__ == "__main__":
    unittest.main()
