import unittest

from app.services.pressure_scalper import calculate_book_imbalance, trade_delta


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


if __name__ == "__main__":
    unittest.main()
