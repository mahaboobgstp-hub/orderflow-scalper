import pytest

from app.execution.five_equation_engine import FiveEquationFeatureBuilder


def test_feature_builder_estimates_ofi_price_impact_from_sequential_snapshots():
    builder = FiveEquationFeatureBuilder()
    result = None
    for index in range(8):
        result = builder.build({
            "symbol": "BTCUSDT",
            "captured_at_ms": 1000 + index * 1000,
            "mid_price": 100.0 + (index ** 2) * 0.001,
            "best_bid": 99.99, "best_ask": 100.01,
            "best_bid_quantity": 100.0, "best_ask_quantity": 80.0,
            "depth": {"10": {
                "bid_quantity": 100 + index,
                "ask_quantity": 80,
                "imbalance_pct": 10,
            }},
            "trade_flow_15s": {
                "aggressive_buy_qty": 30 + (index ** 2),
                "aggressive_sell_qty": 5,
            },
            "recent_trades": [
                {"aggressor": "BUY", "timestamp_ms": 1000 + index * 1000, "price": 100.01, "quantity": 10}
            ],
        })
    assert result is not None
    assert result["ofi_beta_price_per_unit"] > 0
    assert result["expected_move_bps"] > 0
    assert result["queue_consumption_rate"] > 0


def test_feature_builder_deduplicates_overlapping_recent_trade_windows():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "ETHUSDT",
        "mid_price": 3000,
        "depth": {"10": {"bid_quantity": 100, "ask_quantity": 90, "imbalance_pct": 5}},
        "trade_flow_15s": {"aggressive_buy_qty": 20, "aggressive_sell_qty": 2},
        "recent_trades": [{"aggressor": "BUY", "timestamp_ms": 1000, "quantity": 10}],
    }
    first = builder.build({**base, "captured_at_ms": 1000})
    second = builder.build({**base, "captured_at_ms": 2000})
    assert len(first["signed_events"]) == 1
    assert len(second["signed_events"]) == 1


def test_feature_builder_rejects_out_of_order_snapshots():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "ETHUSDT", "captured_at_ms": 2000, "mid_price": 3000,
        "depth": {"10": {"bid_quantity": 100, "ask_quantity": 90}},
        "trade_flow_15s": {},
    }
    builder.build(base)
    with __import__("pytest").raises(ValueError, match="strictly increasing"):
        builder.build({**base, "captured_at_ms": 1500})


def test_feature_builder_ignores_upstream_side_and_uses_its_own_ofi_for_queue():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "SOLUSDT",
        "mid_price": 150.0, "best_bid": 149.99, "best_ask": 150.01,
        "best_bid_quantity": 120.0, "best_ask_quantity": 80.0,
        "depth": {"10": {"bid_quantity": 120, "ask_quantity": 80, "imbalance_pct": 2}},
        "trade_flow_15s": {"aggressive_buy_qty": 18, "aggressive_sell_qty": 2},
    }
    # Positive raw OFI means Five-Equation BUY: consume asks, regardless of
    # a conflicting upstream SELL hint.
    builder.build({**base, "captured_at_ms": 1000}, proposed_side="SELL")
    result = builder.build({
        **base, "captured_at_ms": 2000,
        "recent_trades": [{"aggressor": "BUY", "timestamp_ms": 1500, "price": 150.01, "quantity": 30}],
    }, proposed_side="SELL")
    assert result["queue_ahead"] == 80
    assert result["queue_direction"] == "BUY"
    assert result["queue_direction_source"] == "OFI_WARMUP_ONLY"
    assert result["upstream_proposed_side_ignored"] is True
    assert result["queue_consumption_rate"] == 30


def test_queue_uses_opposing_best_price_and_same_price_executions_only():
    builder = FiveEquationFeatureBuilder()
    common = {
        "symbol": "BTCUSDT", "mid_price": 100.0,
        "best_bid": 99.0, "best_ask": 101.0,
        "best_bid_quantity": 500.0, "best_ask_quantity": 12.0,
        "depth": {"10": {"bid_quantity": 900.0, "ask_quantity": 800.0, "imbalance_pct": 5}},
        "trade_flow_15s": {"aggressive_buy_qty": 50.0, "aggressive_sell_qty": 5.0},
    }
    builder.build({**common, "captured_at_ms": 1000, "recent_trades": []})
    result = builder.build({**common, "captured_at_ms": 2000, "best_ask_quantity": 15.0, "recent_trades": [
        {"aggressor": "BUY", "timestamp_ms": 1500, "price": 101.0, "quantity": 2.0},
        {"aggressor": "BUY", "timestamp_ms": 1600, "price": 102.0, "quantity": 9.0},
    ]})
    assert result["queue_ahead"] == 15.0
    assert result["queue_price"] == 101.0
    assert result["queue_interval_complete"] is True
    assert result["queue_interval_consumed_quantity"] == 2.0
    assert result["queue_consumption_rate"] == 2.0
    assert result["queue_replenishment_rate"] == 5.0
    assert result["queue_cancellation_residual_rate"] == 0.0


def test_queue_interval_invalid_when_best_price_changes_or_snapshot_gap_is_long():
    builder = FiveEquationFeatureBuilder()
    base = {"symbol": "ETHUSDT", "mid_price": 3000.0, "best_bid": 2999.0, "best_ask": 3001.0,
            "best_bid_quantity": 10.0, "best_ask_quantity": 12.0,
            "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 90.0}}, "trade_flow_15s": {}}
    builder.build({**base, "captured_at_ms": 1000, "recent_trades": []})
    changed = builder.build({**base, "captured_at_ms": 2000, "best_ask": 3001.5,
        "recent_trades": [{"aggressor":"BUY","timestamp_ms":1500,"price":3001.0,"quantity":5.0}]})
    assert changed["queue_interval_complete"] is False
    assert changed["queue_consumption_rate"] == 0.0
    later = builder.build({**base, "captured_at_ms": 5000, "recent_trades": []})
    assert later["queue_interval_complete"] is False

def test_net_cancellations_reduce_queue_and_are_reflected_in_signed_replenishment():
    builder = FiveEquationFeatureBuilder()
    base = {"symbol": "XRPUSDT", "mid_price": 1.0, "best_bid": 0.999,
            "best_ask": 1.001, "best_bid_quantity": 100.0, "best_ask_quantity": 100.0,
            "depth": {"10": {"bid_quantity": 500.0, "ask_quantity": 500.0, "imbalance_pct": 10}},
            "trade_flow_15s": {"aggressive_buy_qty": 20.0, "aggressive_sell_qty": 1.0}}
    builder.build({**base, "captured_at_ms": 1000, "recent_trades": []})
    result = builder.build({**base, "captured_at_ms": 2000, "best_ask_quantity": 90.0,
        "recent_trades": [{"aggressor": "BUY", "timestamp_ms": 1500, "price": 1.001, "quantity": 2.0}]})
    assert result["queue_consumption_rate"] == 2.0
    assert result["queue_replenishment_rate"] == -8.0
    assert result["queue_cancellation_residual_rate"] == 8.0


def test_queue_interval_accepts_more_than_40_trades_and_filters_by_timestamp():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "BTCUSDT", "mid_price": 100.0,
        "best_bid": 99.0, "best_ask": 101.0,
        "best_bid_quantity": 500.0, "best_ask_quantity": 100.0,
        "depth": {"10": {"bid_quantity": 900.0, "ask_quantity": 800.0, "imbalance_pct": 5}},
        "trade_flow_15s": {"aggressive_buy_qty": 500.0, "aggressive_sell_qty": 5.0},
    }
    builder.build({**base, "captured_at_ms": 1000, "recent_trades": []})
    trades = [
        {"aggressor": "BUY", "timestamp_ms": 1100 + index * 10,
         "price": 101.0, "quantity": 1.0}
        for index in range(100)
    ]
    trades.extend([
        {"aggressor": "BUY", "timestamp_ms": 999, "price": 101.0, "quantity": 500.0},
        {"aggressor": "BUY", "timestamp_ms": 1500, "price": 102.0, "quantity": 500.0},
    ])
    result = builder.build({
        **base, "captured_at_ms": 2000, "best_ask_quantity": 100.0,
        "recent_trades": trades,
    })
    assert result["queue_interval_complete"] is True
    assert result["queue_interval_trade_count"] == 91
    assert result["queue_interval_consumed_quantity"] == 91.0
    assert result["queue_consumption_rate"] == 91.0
    assert result["queue_trade_window_mode"] == "TIMESTAMP_FILTERED_NO_COUNT_CAP"


def test_queue_interval_accepts_one_thousand_timestamped_trades():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "ETHUSDT", "mid_price": 3000.0,
        "best_bid": 2999.0, "best_ask": 3001.0,
        "best_bid_quantity": 50.0, "best_ask_quantity": 100.0,
        "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 90.0}},
        "trade_flow_15s": {"aggressive_buy_qty": 20.0, "aggressive_sell_qty": 1.0},
    }
    builder.build({**base, "captured_at_ms": 1000, "recent_trades": []})
    trades = [
        {"aggressor": "BUY", "timestamp_ms": 1001 + index,
         "price": 3001.0, "quantity": 0.1}
        for index in range(1000)
    ]
    result = builder.build({
        **base, "captured_at_ms": 2000, "recent_trades": trades,
    })
    assert result["queue_interval_complete"] is True
    assert result["queue_interval_trade_count"] == 1000
    assert abs(result["queue_interval_consumed_quantity"] - 100.0) < 1e-9



def test_queue_band_survives_best_price_change_when_levels_overlap():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "BTCUSDT", "mid_price": 100.0,
        "best_bid": 99.0, "best_ask": 101.0,
        "best_bid_quantity": 10.0, "best_ask_quantity": 10.0,
        "bid_levels": [[99.0, 10.0], [98.9, 20.0], [98.8, 30.0], [98.7, 40.0]],
        "ask_levels": [[101.0, 10.0], [101.1, 20.0], [101.2, 30.0], [101.3, 40.0]],
        "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 100.0, "imbalance_pct": 5}},
        "trade_flow_15s": {"aggressive_buy_qty": 20.0, "aggressive_sell_qty": 2.0},
    }
    builder.build({**base, "captured_at_ms": 1000, "recent_trades": []})
    result = builder.build({
        **base, "captured_at_ms": 1500,
        "best_ask": 101.1,
        "ask_levels": [[101.1, 18.0], [101.2, 25.0], [101.3, 35.0], [101.4, 12.0]],
        "recent_trades": [
            {"aggressor": "BUY", "timestamp_ms": 1200, "price": 101.1, "quantity": 3.0},
            {"aggressor": "BUY", "timestamp_ms": 1300, "price": 101.2, "quantity": 2.0},
        ],
    })
    assert result["queue_interval_complete"] is True
    assert result["queue_shared_level_count"] == 3
    assert result["queue_level_overlap_ratio"] == 0.75
    assert result["queue_interval_consumed_quantity"] == 5.0
    assert result["queue_ahead"] == 78.0
    assert result["queue_measurement_source"] == "TOP_10_OPPOSING_PRICE_LEVELS"


def test_queue_band_rejects_direction_switch_and_insufficient_overlap():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "ETHUSDT", "mid_price": 3000.0,
        "best_bid": 2999.0, "best_ask": 3001.0,
        "best_bid_quantity": 10.0, "best_ask_quantity": 10.0,
        "bid_levels": [[2999.0, 10.0], [2998.0, 20.0], [2997.0, 30.0]],
        "ask_levels": [[3001.0, 10.0], [3002.0, 20.0], [3003.0, 30.0]],
        "depth": {"10": {"bid_quantity": 60.0, "ask_quantity": 60.0, "imbalance_pct": 5}},
        "trade_flow_15s": {"aggressive_buy_qty": 20.0, "aggressive_sell_qty": 2.0},
    }
    builder.build({**base, "captured_at_ms": 1000, "recent_trades": []})
    switched = builder.build({
        **base, "captured_at_ms": 1500,
        "trade_flow_15s": {"aggressive_buy_qty": 2.0, "aggressive_sell_qty": 20.0},
        "recent_trades": [],
    })
    assert switched["queue_interval_complete"] is False
    assert switched["queue_consumption_rate"] == 0.0
    builder = FiveEquationFeatureBuilder()
    builder.build({**base, "captured_at_ms": 1000, "recent_trades": []})
    no_overlap = builder.build({
        **base, "captured_at_ms": 1500,
        "trade_flow_15s": {"aggressive_buy_qty": 20.0, "aggressive_sell_qty": 2.0},
        "ask_levels": [[3010.0, 10.0], [3011.0, 20.0], [3012.0, 30.0]],
        "recent_trades": [],
    })
    assert no_overlap["queue_interval_complete"] is False


def _build_signed_impact_series(price_sign=1.0):
    builder = FiveEquationFeatureBuilder()
    result = None
    for index in range(30):
        ofi = float(index * index + 10)
        price = 100.0 + price_sign * 0.00001 * (index * index)
        result = builder.build({
            "symbol": "BTCUSDT", "captured_at_ms": 1000 + index * 1000,
            "mid_price": price, "best_bid": price - 0.01, "best_ask": price + 0.01,
            "best_bid_quantity": 100.0, "best_ask_quantity": 100.0,
            "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 100.0,
                             "imbalance_pct": 0.0}},
            "trade_flow_15s": {"aggressive_buy_qty": ofi + 1.0,
                               "aggressive_sell_qty": 1.0},
            "recent_trades": [],
        })
    return result


def test_equation_two_uses_signed_price_impact_not_raw_ofi_for_queue_side():
    # Raw OFI remains positive, but the measured price impact is negative.
    # Queue depletion must therefore track BID liquidity for the SELL candidate.
    result = _build_signed_impact_series(-1.0)
    assert result["ofi"] > 0
    assert result["ofi_signed_expected_move_bps"] < 0
    assert result["queue_direction"] == "SELL"
    assert result["queue_direction_source"] == "SIGNED_OFI_PRICE_IMPACT"
    # Equation 3 must use the same signed candidate, not positive raw OFI.
    assert result["markov_direction"] == "SELL"
    assert result["markov_direction_source"] == "SIGNED_OFI_PRICE_IMPACT"
    assert result["markov_flip_count"] == 0
    assert result["markov_stay_count"] > 0


def test_equation_one_requires_statistically_supported_price_impact():
    positive = _build_signed_impact_series(1.0)
    assert positive["ofi_regression_observations"] >= 20
    assert positive["ofi_regression_valid"] is True
    assert positive["ofi_regression_r_squared"] >= 0.10
    assert positive["ofi_beta_t_stat"] >= 2.0
    assert positive["ofi_signed_expected_move_bps"] > 0


def test_equation_one_preserves_negative_price_impact_direction():
    negative = _build_signed_impact_series(-1.0)
    assert negative["ofi_regression_valid"] is True
    assert negative["ofi_beta_price_per_unit"] < 0
    assert negative["ofi_signed_expected_move_bps"] < 0
    assert negative["expected_move_bps"] > 0


def test_equation_one_rejects_insufficient_regression_history():
    builder = FiveEquationFeatureBuilder()
    result = None
    for index in range(8):
        result = builder.build({
            "symbol": "BTCUSDT", "captured_at_ms": 1000 + index * 1000,
            "mid_price": 100.0 + index * 0.001,
            "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 100.0,
                             "imbalance_pct": 0.0}},
            "trade_flow_15s": {"aggressive_buy_qty": float(index * index + 1),
                               "aggressive_sell_qty": 1.0},
            "recent_trades": [],
        })
    assert result["ofi_regression_observations"] < 20
    assert result["ofi_regression_valid"] is False



def test_equation_three_does_not_count_ofi_warmup_as_markov_transitions():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "ADAUSDT", "mid_price": 1.0,
        "best_bid": 0.999, "best_ask": 1.001,
        "best_bid_quantity": 100.0, "best_ask_quantity": 100.0,
        "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 100.0,
                         "imbalance_pct": 0.0}},
        "trade_flow_15s": {"aggressive_buy_qty": 10.0,
                           "aggressive_sell_qty": 1.0},
        "recent_trades": [],
    }
    first = builder.build({**base, "captured_at_ms": 1000})
    second = builder.build({**base, "captured_at_ms": 2000})
    assert first["markov_direction"] == "NONE"
    assert second["markov_direction"] == "NONE"
    assert second["markov_stay_count"] == 0
    assert second["markov_flip_count"] == 0
    assert second["markov_exposure_ms"] == 0


def test_equation_four_excludes_directional_age_during_warmup():
    builder = FiveEquationFeatureBuilder()
    base = {"symbol": "ADAUSDT", "mid_price": 1.0, "best_bid": 0.999, "best_ask": 1.001,
        "best_bid_quantity": 100.0, "best_ask_quantity": 100.0,
        "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 100.0, "imbalance_pct": 0.0}},
        "trade_flow_15s": {"aggressive_buy_qty": 10.0, "aggressive_sell_qty": 1.0}, "recent_trades": []}
    builder.build({**base, "captured_at_ms": 1000})
    result = builder.build({**base, "captured_at_ms": 1500})
    assert result["current_direction_exposure_valid"] is False
    assert result["current_direction_age_ms"] == 0


def _build_rescaled_ofi_series(ofi_scale):
    builder = FiveEquationFeatureBuilder()
    result = None
    for index in range(30):
        ofi = float(index * index + 10) * ofi_scale
        price = 100.0 + 0.00001 * (index * index)
        result = builder.build({
            "symbol": "BTCUSDT", "captured_at_ms": 1000 + index * 1000,
            "mid_price": price, "best_bid": price - 0.01, "best_ask": price + 0.01,
            "best_bid_quantity": 100.0, "best_ask_quantity": 100.0,
            "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 100.0,
                             "imbalance_pct": 0.0}},
            "trade_flow_15s": {"aggressive_buy_qty": ofi + ofi_scale,
                               "aggressive_sell_qty": ofi_scale},
            "recent_trades": [],
        })
    return result


def test_ofi_regression_significance_is_invariant_to_input_scale():
    tiny = _build_rescaled_ofi_series(1e-12)
    normal = _build_rescaled_ofi_series(1.0)
    huge = _build_rescaled_ofi_series(1e12)
    for result in (tiny, normal, huge):
        assert result["ofi_regression_observations"] == 29
        assert result["ofi_regression_valid"] is True
        assert result["ofi_regression_r_squared"] >= 0.10
        assert result["ofi_beta_t_stat"] >= 2.0
        assert result["ofi_signed_expected_move_bps"] > 0
    assert tiny["ofi_regression_r_squared"] == __import__("pytest").approx(normal["ofi_regression_r_squared"])
    assert huge["ofi_regression_r_squared"] == __import__("pytest").approx(normal["ofi_regression_r_squared"])
    assert tiny["ofi_beta_t_stat"] == __import__("pytest").approx(normal["ofi_beta_t_stat"])
    assert huge["ofi_beta_t_stat"] == __import__("pytest").approx(normal["ofi_beta_t_stat"])
    assert tiny["ofi_signed_expected_move_bps"] == __import__("pytest").approx(normal["ofi_signed_expected_move_bps"])
    assert huge["ofi_signed_expected_move_bps"] == __import__("pytest").approx(normal["ofi_signed_expected_move_bps"])


def test_ofi_prediction_uses_same_delta_input_as_fitted_regression():
    builder = FiveEquationFeatureBuilder()
    result = None
    prior_ofi = None
    for index in range(30):
        raw_ofi = float(index * index + 10)
        price = 100.0 + 0.00001 * (index * index)
        result = builder.build({
            "symbol": "BTCUSDT", "captured_at_ms": 1000 + index * 1000,
            "mid_price": price, "best_bid": price - 0.01, "best_ask": price + 0.01,
            "best_bid_quantity": 100.0, "best_ask_quantity": 100.0,
            "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 100.0,
                             "imbalance_pct": 0.0}},
            "trade_flow_15s": {"aggressive_buy_qty": raw_ofi + 1.0,
                               "aggressive_sell_qty": 1.0},
            "recent_trades": [],
        })
        if prior_ofi is not None:
            assert result["ofi_innovation"] == pytest.approx(raw_ofi - prior_ofi)
        prior_ofi = raw_ofi

    expected = (
        result["ofi_beta_price_per_unit"] * result["ofi_innovation"]
        / result["mid_price"] * 10000.0
    )
    assert result["ofi_regression_valid"] is True
    assert result["ofi_signed_expected_move_bps"] == pytest.approx(expected)


def test_ofi_prediction_is_invariant_to_absolute_ofi_level_offset():
    def build_with_offset(offset):
        builder = FiveEquationFeatureBuilder()
        result = None
        for index in range(30):
            raw_ofi = float(index * index + 10)
            price = 100.0 + 0.00001 * (index * index)
            result = builder.build({
                "symbol": "BTCUSDT", "captured_at_ms": 1000 + index * 1000,
                "mid_price": price, "best_bid": price - 0.01, "best_ask": price + 0.01,
                "best_bid_quantity": 100.0, "best_ask_quantity": 100.0,
                "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 100.0,
                                 "imbalance_pct": 0.0}},
                "trade_flow_15s": {"aggressive_buy_qty": raw_ofi + offset,
                                   "aggressive_sell_qty": 1.0},
                "recent_trades": [],
            })
        return result

    base = build_with_offset(0.0)
    shifted = build_with_offset(10000.0)
    assert shifted["ofi_innovation"] == pytest.approx(base["ofi_innovation"])
    assert shifted["ofi_beta_price_per_unit"] == pytest.approx(base["ofi_beta_price_per_unit"])
    assert shifted["ofi_signed_expected_move_bps"] == pytest.approx(base["ofi_signed_expected_move_bps"])
