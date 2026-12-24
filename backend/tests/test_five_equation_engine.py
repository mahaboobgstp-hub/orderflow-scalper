import pytest

from app.execution.five_equation_engine import FiveEquationEngine, StrategySelector


def snapshot(**overrides):
    data = {
        "symbol": "BTCUSDT",
        "observed_at_ms": 10_000,
        "now_ms": 10_100,
        "mid_price": 100_000,
        "ofi": 80,
        "ofi_scale": 100,
        "queue_ahead": 100,
        "queue_consumption_rate": 50,
        "queue_replenishment_rate": 10,
        "markov_stay_count": 90,
        "markov_flip_count": 5,
        "markov_prior": 1,
        "directional_episode_durations_ms": [1000, 1200, 900, 1100],
        "reversal_count": 4,
        "directional_exposure_ms": 9000,
        "current_direction_age_ms": 100,
        "forecast_horizon_ms": 500,
        "hawkes_baseline": 0.1,
        "hawkes_alpha": 3.0,
        "hawkes_beta": 1.0,
        "signed_events": [
            {"side": "BUY", "timestamp_ms": 9950},
            {"side": "BUY", "timestamp_ms": 9980},
        ],
        "expected_move_bps": 15,
    }
    data.update(overrides)
    return data


def test_five_equation_engine_emits_standardized_demo_decision_when_all_models_confirm():
    decision = FiveEquationEngine(entry_quality_enabled=False).evaluate(snapshot(), proposed_side="BUY")
    assert decision.action == "ENTER"
    assert decision.strategy_id == "FIVE_EQUATION"
    assert decision.side == "BUY"
    assert decision.take_profit_price > decision.reference_price
    assert decision.stop_loss_price < decision.reference_price
    assert len(decision.model_evidence["model_votes"]) == 5
    assert all(decision.model_evidence["model_votes"])
    assert decision.expected_direction_duration_ms > 0


def test_engine_waits_when_snapshot_is_stale():
    decision = FiveEquationEngine(max_snapshot_age_ms=500, entry_quality_enabled=False).evaluate(
        snapshot(now_ms=12_000), proposed_side="BUY"
    )
    assert decision.action == "WAIT"
    assert decision.reason == "MARKET_DATA_STALE_OR_INVALID"


def test_engine_waits_when_queue_is_not_depleting():
    decision = FiveEquationEngine(entry_quality_enabled=False).evaluate(snapshot(
        queue_consumption_rate=10, queue_replenishment_rate=20
    ), proposed_side="BUY")
    assert decision.action == "WAIT"
    assert decision.reason == "FIVE_EQUATION_CONFIRMATION_INCOMPLETE"
    assert decision.model_evidence["model_votes"][1] is False


def test_engine_waits_when_markov_or_hazard_conflicts():
    decision = FiveEquationEngine(entry_quality_enabled=False).evaluate(snapshot(
        markov_stay_count=5, markov_flip_count=90,
        reversal_count=50, directional_exposure_ms=1000,
    ), proposed_side="BUY")
    assert decision.action == "WAIT"
    assert decision.reason == "FIVE_EQUATION_CONFIRMATION_INCOMPLETE"


def test_engine_does_not_invent_direction_without_ofi_or_hawkes_consensus():
    decision = FiveEquationEngine(entry_quality_enabled=False).evaluate(snapshot(
        ofi=0,
        signed_events=[{"side": "SELL", "timestamp_ms": 10000}],
    ), proposed_side="BUY")
    assert decision.action == "WAIT"


def test_strategy_selector_only_accepts_selected_strategy_entries():
    selector = StrategySelector()
    flow_decision = FiveEquationEngine(entry_quality_enabled=False).evaluate(snapshot(), proposed_side="BUY")
    assert selector.selected == "INDEPENDENT_FLOW"
    assert selector.accepts(flow_decision) is False
    assert selector.select("FIVE_EQUATION") == "FIVE_EQUATION"
    assert selector.accepts(flow_decision) is True


def test_strategy_selector_rejects_unknown_strategy():
    with pytest.raises(ValueError, match="Unsupported strategy"):
        StrategySelector("NINE_LAYER")


def test_sell_decision_places_tp_below_and_sl_above_reference():
    data = snapshot(
        ofi=-80,
        signed_events=[{"side": "SELL", "timestamp_ms": 10000}],
    )
    decision = FiveEquationEngine(entry_quality_enabled=False).evaluate(data, proposed_side="SELL")
    assert decision.action == "ENTER"
    assert decision.side == "SELL"
    assert decision.take_profit_price < decision.reference_price
    assert decision.stop_loss_price > decision.reference_price


def test_engine_originates_direction_from_its_own_ofi_and_ignores_flow_hint():
    engine = FiveEquationEngine(entry_quality_enabled=False)
    # The same Five-Equation snapshot must produce the same decision even if a
    # caller supplies a conflicting Flow direction.
    decision = engine.evaluate(snapshot(), proposed_side="SELL")
    assert decision.action == "ENTER"
    assert decision.side == "BUY"

    # With negative OFI and aligned sell-event intensity, Five-Equation itself
    # originates SELL even if a caller supplies a conflicting BUY hint.
    sell = engine.evaluate(snapshot(
        ofi=-80,
        signed_events=[{"side": "SELL", "timestamp_ms": 10000}],
    ), proposed_side="BUY")
    assert sell.action == "ENTER"
    assert sell.side == "SELL"


def test_feature_builder_tracks_bid_and_ask_queue_baselines_independently():
    from app.execution.five_equation_engine import FiveEquationFeatureBuilder

    builder = FiveEquationFeatureBuilder()
    first = {
        "symbol": "BTCUSDT", "captured_at_ms": 1000, "mid_price": 100.0,
        "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 200.0, "imbalance_pct": -10.0}},
        "trade_flow_15s": {"aggressive_buy_qty": 1.0, "aggressive_sell_qty": 5.0},
        "recent_trades": [],
    }
    first_features = builder.build(first)
    assert first_features["queue_direction"] == "SELL"
    assert first_features["queue_ahead"] == 100.0

    # OFI reverses to BUY. The current ask queue is compared with the prior
    # ask queue (200), not the prior bid queue (100).
    second = {
        "symbol": "BTCUSDT", "captured_at_ms": 1100, "mid_price": 100.01,
        "depth": {"10": {"bid_quantity": 110.0, "ask_quantity": 205.0, "imbalance_pct": 5.0}},
        "trade_flow_15s": {"aggressive_buy_qty": 6.0, "aggressive_sell_qty": 1.0},
        "recent_trades": [
            {"aggressor": "BUY", "timestamp_ms": 1050, "quantity": 2.0},
        ],
    }
    second_features = builder.build(second)
    assert second_features["queue_direction"] == "BUY"
    assert second_features["queue_ahead"] == 205.0
    assert second_features["queue_replenishment_rate"] == pytest.approx(50.0)
    assert second_features["queue_consumption_rate"] == pytest.approx(20.0)


def test_feature_builder_preserves_distinct_trades_with_same_millisecond():
    from app.execution.five_equation_engine import FiveEquationFeatureBuilder

    builder = FiveEquationFeatureBuilder()
    first = {
        "symbol": "BTCUSDT", "captured_at_ms": 1000, "mid_price": 100.0,
        "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 200.0, "imbalance_pct": 5.0}},
        "trade_flow_15s": {"aggressive_buy_qty": 1.0, "aggressive_sell_qty": 0.0},
        "recent_trades": [],
    }
    builder.build(first)
    second = {
        "symbol": "BTCUSDT", "captured_at_ms": 1100, "mid_price": 100.01,
        "depth": {"10": {"bid_quantity": 100.0, "ask_quantity": 200.0, "imbalance_pct": 5.0}},
        "trade_flow_15s": {"aggressive_buy_qty": 3.0, "aggressive_sell_qty": 0.0},
        "recent_trades": [
            {"aggressor": "BUY", "timestamp_ms": 1050, "trade_id": 501, "quantity": 1.0},
            {"aggressor": "BUY", "timestamp_ms": 1050, "trade_id": 502, "quantity": 2.0},
        ],
    }
    features = builder.build(second)
    assert features["queue_interval_consumed_quantity"] == pytest.approx(3.0)
    assert len(features["signed_events"]) == 2
