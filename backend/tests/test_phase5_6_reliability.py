import unittest
from unittest.mock import patch

from app.services.imbalance_detector import OrderBookImbalanceDetector


def book(bid_qty, ask_qty, *, exchange="binance", symbol="BTCUSDT", age=0.2, stale=False, synchronized=True):
    return {
        "exchange": exchange,
        "symbol": symbol,
        "bids": [[100.0, bid_qty], [99.9, bid_qty]],
        "asks": [[100.1, ask_qty], [100.2, ask_qty]],
        "synchronized": synchronized,
        "stale": stale,
        "age_seconds": age,
        "integrity_error": None,
    }


class Phase56ReliabilityTests(unittest.TestCase):
    def test_buy_neutral_sell_transition_sequence(self):
        detector = OrderBookImbalanceDetector()
        with patch("app.services.imbalance_detector.time.monotonic", side_effect=[100.0, 101.0, 102.0]):
            buy = detector.analyze(book(10, 2), 2)["classification"]
            neutral = detector.analyze(book(5, 5), 2)["classification"]
            sell = detector.analyze(book(1, 10), 2)["classification"]
        self.assertEqual([buy, neutral, sell], ["BUY_PRESSURE", "NEUTRAL", "SELL_PRESSURE"])

    def test_persistence_window_expires_old_samples(self):
        detector = OrderBookImbalanceDetector(persistence_window_seconds=15.0)
        with patch("app.services.imbalance_detector.time.monotonic", side_effect=[100.0, 116.0]):
            first = detector.analyze(book(10, 2), 2)["persistence"]["samples"]
            second = detector.analyze(book(10, 2), 2)["persistence"]["samples"]
        self.assertEqual((first, second), (1, 1))

    def test_rejected_inputs_do_not_poison_history(self):
        detector = OrderBookImbalanceDetector()
        with patch("app.services.imbalance_detector.time.monotonic", side_effect=[100.0, 101.0]):
            detector.analyze(book(10, 2), 2)
            for invalid_book in (
                book(10, 2, stale=True),
                book(10, 2, synchronized=False),
                book(10, 2, age=5.0),
            ):
                with self.assertRaises(ValueError):
                    detector.analyze(invalid_book, 2)
            recovered_samples = detector.analyze(book(10, 2), 2)["persistence"]["samples"]
        self.assertEqual(recovered_samples, 2)

    def test_exchange_and_symbol_history_are_isolated(self):
        detector = OrderBookImbalanceDetector()
        with patch("app.services.imbalance_detector.time.monotonic", side_effect=[100.0, 101.0, 102.0]):
            binance_btc = detector.analyze(book(10, 2, exchange="binance"), 2)["persistence"]["samples"]
            bybit_btc = detector.analyze(book(10, 2, exchange="bybit"), 2)["persistence"]["samples"]
            binance_eth = detector.analyze(book(10, 2, exchange="binance", symbol="ETHUSDT"), 2)["persistence"]["samples"]
        self.assertEqual([binance_btc, bybit_btc, binance_eth], [1, 1, 1])


if __name__ == "__main__":
    unittest.main()
