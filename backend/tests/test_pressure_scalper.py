import unittest

from app.services.pressure_scalper import (
    PressureScalperService, PressureSettings, calculate_book_imbalance, evaluate_position_exit, trade_delta,
)


class PressureScalperMathTests(unittest.TestCase):
    def test_book_imbalance_uses_quote_notional(self):
        result = calculate_book_imbalance([[10, 10]], [[10, 2]])
        self.assertAlmostEqual(result["bid_share"], 100 / 120)
        self.assertAlmostEqual(result["imbalance"], 80 / 120)

    def test_agg_trade_maker_flag_maps_to_aggressor_side(self):
        result = trade_delta([
            {"p": "10", "q": "2", "m": False},
            {"p": "10", "q": "1", "m": True},
        ])
        self.assertEqual(result["buy_quote"], 20)
        self.assertEqual(result["sell_quote"], 10)
        self.assertEqual(result["delta_quote"], 10)

    def test_empty_book_and_flow_are_neutral(self):
        self.assertEqual(calculate_book_imbalance([], [])["imbalance"], 0)
        self.assertEqual(trade_delta([])["delta_ratio"], 0)

    def test_pressure_requires_time_persistence_and_resets_on_reversal(self):
        service = PressureScalperService()
        service.settings = PressureSettings(
            imbalance_threshold=0.2, delta_threshold=0.2,
            min_trade_quote_usdt=0, persistence_samples=2,
            persistence_seconds=0.5,
        )
        service.books["TESTUSDT"] = {
            "received_at_ms": 1000,
            "bids": [[100, 20]], "asks": [[100, 1]],
        }
        service.trades["TESTUSDT"] = __import__("collections").deque([
            {"p": 100.0, "q": 2.0, "m": False, "time_ms": 1000},
        ])
        first = service._evaluate_symbol("TESTUSDT", 1000)
        self.assertFalse(first["confirmed"])
        second = service._evaluate_symbol("TESTUSDT", 1300)
        self.assertFalse(second["confirmed"])
        third = service._evaluate_symbol("TESTUSDT", 1600)
        self.assertTrue(third["confirmed"])
        self.assertEqual(third["side"], "BUY")

        # A direction change must start a fresh persistence clock.
        service.books["TESTUSDT"] = {
            "received_at_ms": 1700,
            "bids": [[100, 1]], "asks": [[100, 20]],
        }
        service.trades["TESTUSDT"] = __import__("collections").deque([
            {"p": 100.0, "q": 2.0, "m": True, "time_ms": 1700},
        ])
        reversed_first = service._evaluate_symbol("TESTUSDT", 1700)
        self.assertFalse(reversed_first["confirmed"])
        self.assertEqual(reversed_first["side"], "SELL")


class PressureExitTests(unittest.TestCase):
    def test_pressure_reversal_closes_opposite_position(self):
        result = evaluate_position_exit("SELL", 0.4, 0.8, "BUY", True, PressureSettings())
        self.assertTrue(result["exit"])
        self.assertEqual(result["reason"], "CONFIRMED_PRESSURE_REVERSAL")

    def test_trailing_stop_tracks_peak_and_exits_after_retracement(self):
        settings = PressureSettings(trailing_activation_roi_pct=1.0, trailing_stop_roi_pct=0.4)
        result = evaluate_position_exit("BUY", 1.2, 1.2, "BUY", False, settings)
        self.assertFalse(result["exit"])
        exit_result = evaluate_position_exit("BUY", 0.7, result["peak_roi_pct"], "BUY", False, settings)
        self.assertTrue(exit_result["exit"])
        self.assertEqual(exit_result["reason"], "TRAILING_STOP")

    def test_stop_loss_and_take_profit_are_roi_based(self):
        settings = PressureSettings(stop_loss_roi_pct=1.0, take_profit_roi_pct=2.0)
        stop = evaluate_position_exit("BUY", -1.1, 0.2, "NONE", False, settings)
        take = evaluate_position_exit("SELL", 2.1, 2.1, "NONE", False, settings)
        self.assertEqual(stop["reason"], "STOP_LOSS")
        self.assertEqual(take["reason"], "TAKE_PROFIT")


if __name__ == "__main__":
    unittest.main()
