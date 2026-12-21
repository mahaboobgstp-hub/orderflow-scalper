import pytest

from app.execution.momentum_exit import (
    MomentumExitState,
    calculate_emergency_stop,
    calculate_momentum_bracket,
    calculate_fee_aware_pnl,
    update_exit_decision,
)


def state(side="BUY", entry=100.0):
    return MomentumExitState(
        symbol="TESTUSDT", side=side, entry_price=entry, quantity=1.0,
        peak_price=entry, trough_price=entry, created_at_ms=1,
    )


def test_aligned_momentum_extends_virtual_target_without_manual_target():
    s = state()
    first = update_exit_decision(
        s, price=100.1, aggressive_buy_usdt=900, aggressive_sell_usdt=100,
        top10_imbalance_pct=12, captured_at_ms=1000,
    )
    old_target = first["target_price"]
    second = update_exit_decision(
        s, price=100.2, aggressive_buy_usdt=950, aggressive_sell_usdt=50,
        top10_imbalance_pct=18, captured_at_ms=2000,
    )
    assert old_target is not None
    assert second["target_price"] >= old_target
    assert second["exit"] is False


def test_profitable_long_exits_on_confirmed_momentum_weakening_before_entry_break():
    s = state()
    result = update_exit_decision(
        s, price=100.2, aggressive_buy_usdt=100, aggressive_sell_usdt=900,
        top10_imbalance_pct=-10, captured_at_ms=1000,
    )
    assert result["estimated_net_unrealized_pnl_usdt"] > 0
    assert result["exit"] is True
    assert result["reason"] == "MOMENTUM_WEAKENING_PROFIT_PROTECTION"


def test_profitable_short_exits_on_confirmed_momentum_weakening_before_entry_break():
    s = state("SELL")
    result = update_exit_decision(
        s, price=99.8, aggressive_buy_usdt=900, aggressive_sell_usdt=100,
        top10_imbalance_pct=10, captured_at_ms=1000,
    )
    assert result["estimated_net_unrealized_pnl_usdt"] > 0
    assert result["exit"] is True
    assert result["reason"] == "MOMENTUM_WEAKENING_PROFIT_PROTECTION"


def test_trailing_profit_exit_fires_on_retrace_after_arming():
    s = state()
    # Establish a meaningful favourable excursion while momentum is still aligned.
    update_exit_decision(
        s, price=100.4, aggressive_buy_usdt=900, aggressive_sell_usdt=100,
        top10_imbalance_pct=10, captured_at_ms=1000,
    )
    result = update_exit_decision(
        s, price=100.22, aggressive_buy_usdt=500, aggressive_sell_usdt=500,
        top10_imbalance_pct=0, captured_at_ms=2000,
    )
    assert result["trailing_armed"] is True
    assert result["exit"] is True
    assert result["reason"] == "TRAILING_PROFIT_RETRACE"


def test_trailing_retrace_threshold_is_fixed_and_not_widened_by_volatility():
    low_vol = state()
    high_vol = state()
    # Same peak and same pullback, but very different prior price ranges.
    low_vol.samples.extend([(10, 100.0), (11, 100.1), (12, 100.2)])
    high_vol.samples.extend([(10, 98.0), (11, 102.0), (12, 100.2)])
    for s in (low_vol, high_vol):
        s.peak_price = 101.0
        s.trailing_armed = True
    low = update_exit_decision(
        low_vol, price=100.84, aggressive_buy_usdt=500, aggressive_sell_usdt=500,
        top10_imbalance_pct=0, captured_at_ms=2000,
    )
    high = update_exit_decision(
        high_vol, price=100.84, aggressive_buy_usdt=500, aggressive_sell_usdt=500,
        top10_imbalance_pct=0, captured_at_ms=2000,
    )
    assert low["trail_distance_pct"] == pytest.approx(0.10)
    assert high["trail_distance_pct"] == pytest.approx(0.10)
    assert low["exit"] is True
    assert high["exit"] is True
    assert low["reason"] == high["reason"] == "TRAILING_PROFIT_RETRACE"


def test_emergency_stop_is_on_protective_side_for_both_directions():
    long_stop = calculate_emergency_stop(side="BUY", entry_price=100, recent_prices=[100, 100.1, 100.2], price_tick=0.01)
    short_stop = calculate_emergency_stop(side="SELL", entry_price=100, recent_prices=[100, 99.9, 99.8], price_tick=0.01)
    assert long_stop < 100
    assert short_stop > 100


def test_emergency_stop_rejects_invalid_tick():
    with pytest.raises(ValueError):
        calculate_emergency_stop(side="BUY", entry_price=100, recent_prices=[], price_tick=0)



def test_fee_aware_pnl_matches_verified_binance_round_trip_baseline():
    result = calculate_fee_aware_pnl(
        side="BUY", entry_price=100.0, current_price=100.0,
        quantity=2.0,
    )
    assert result["entry_fee_estimate_usdt"] == pytest.approx(0.1)
    assert result["expected_exit_fee_usdt"] == pytest.approx(0.1)
    assert result["estimated_net_unrealized_pnl_usdt"] == pytest.approx(-0.28)


def test_gross_profit_below_round_trip_fees_is_not_marked_net_profitable():
    s = state()
    result = update_exit_decision(
        s, price=100.05, aggressive_buy_usdt=100, aggressive_sell_usdt=900,
        top10_imbalance_pct=-10, captured_at_ms=1000,
    )
    assert result["net_profitable_after_estimated_fees"] is False
    assert result["exit"] is False


def test_momentum_bracket_calculates_fixed_tp_and_sl_for_long_and_short():
    long = calculate_momentum_bracket(
        side="BUY", entry_price=100, quantity=1,
        aggressive_buy_usdt=900, aggressive_sell_usdt=100,
        top10_imbalance_pct=12, spread_bps=2, price_tick=0.01,
    )
    short = calculate_momentum_bracket(
        side="SELL", entry_price=100, quantity=1,
        aggressive_buy_usdt=100, aggressive_sell_usdt=900,
        top10_imbalance_pct=-12, spread_bps=2, price_tick=0.01,
    )
    assert long["stop_loss"] < 100 < long["take_profit"]
    assert short["take_profit"] < 100 < short["stop_loss"]
    assert long["tp_distance_pct"] >= 0.15
    assert 0.25 <= long["sl_distance_pct"] <= 0.40


def test_momentum_bracket_rejects_unaligned_or_weak_flow():
    with pytest.raises(ValueError, match="not sufficiently aligned"):
        calculate_momentum_bracket(
            side="BUY", entry_price=100, quantity=1,
            aggressive_buy_usdt=500, aggressive_sell_usdt=500,
            top10_imbalance_pct=0, spread_bps=2, price_tick=0.01,
        )


def test_fee_aware_pnl_includes_two_sided_slippage_and_funding():
    result = calculate_fee_aware_pnl(
        side="BUY", entry_price=100.0, current_price=100.0,
        quantity=1.0, taker_fee_rate=0.0005,
        slippage_bps_per_side=3.0, funding_cost_usdt=0.025,
    )
    assert result["estimated_round_trip_fees_usdt"] == pytest.approx(0.1)
    assert result["estimated_round_trip_slippage_usdt"] == pytest.approx(0.06)
    assert result["estimated_funding_cost_usdt"] == pytest.approx(0.025)
    assert result["estimated_net_unrealized_pnl_usdt"] == pytest.approx(-0.185)


def test_momentum_bracket_covers_round_trip_fee_spread_slippage_and_adverse_funding():
    result = calculate_momentum_bracket(
        side="BUY", entry_price=100.0, quantity=1.0,
        aggressive_buy_usdt=900, aggressive_sell_usdt=100,
        top10_imbalance_pct=12, spread_bps=4, price_tick=0.01,
        taker_fee_rate=0.0005, slippage_bps_per_side=3.0,
        funding_rate=0.0002, funding_events=1,
    )
    expected_floor = 0.10 + 0.04 + 0.06 + 0.02 + 0.02
    assert result["estimated_total_cost_floor_pct"] == pytest.approx(expected_floor)
    assert result["tp_distance_pct"] > expected_floor
    assert result["estimated_funding_cost_pct"] == pytest.approx(0.02)


def test_funding_cost_is_directional_and_only_charges_adverse_funding():
    long = calculate_momentum_bracket(
        side="BUY", entry_price=100, quantity=1,
        aggressive_buy_usdt=900, aggressive_sell_usdt=100,
        top10_imbalance_pct=12, spread_bps=2, price_tick=0.01,
        funding_rate=-0.0002, funding_events=1,
    )
    short = calculate_momentum_bracket(
        side="SELL", entry_price=100, quantity=1,
        aggressive_buy_usdt=100, aggressive_sell_usdt=900,
        top10_imbalance_pct=-12, spread_bps=2, price_tick=0.01,
        funding_rate=-0.0002, funding_events=1,
    )
    assert long["estimated_funding_cost_pct"] == 0
    assert short["estimated_funding_cost_pct"] == pytest.approx(0.02)
