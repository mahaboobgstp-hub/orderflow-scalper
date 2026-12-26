import pytest

from app.execution.five_equation_engine import FiveEquationEngine, FiveEquationFeatureBuilder, StrategySelector


def snapshot(**overrides):
    data = {
        "symbol": "BTCUSDT",
        "observed_at_ms": 10_000,
        "now_ms": 10_100,
        "mid_price": 100_000,
        "ofi": 80,
        "ofi_scale": 100,
        "ofi_beta_price_per_unit": 5.0,
        "ofi_regression_observations": 30,
        "ofi_regression_r_squared": 0.80,
        "ofi_beta_t_stat": 3.0,
        "ofi_signed_expected_move_bps": 40.0,
        "ofi_regression_valid": True,
        "queue_direction": "BUY",
        "queue_ahead": 100,
        "queue_consumption_rate": 50,
        "queue_replenishment_rate": 10,
        "markov_stay_count": 90,
        "markov_flip_count": 0,
        "markov_exposure_ms": 20_000,
        "markov_horizon_seconds": 5.0,
        "markov_prior": 1,
        "markov_prior_exposure_seconds": 10.0,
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
    decision = FiveEquationEngine().evaluate(snapshot(), proposed_side="BUY")
    assert decision.action == "ENTER"
    assert decision.strategy_id == "FIVE_EQUATION"
    assert decision.side == "BUY"
    assert decision.take_profit_price > decision.reference_price
    assert decision.stop_loss_price < decision.reference_price
    assert len(decision.model_evidence["model_votes"]) == 5
    assert all(decision.model_evidence["model_votes"])
    assert decision.expected_direction_duration_ms > 0



def test_markov_projects_directional_survival_over_five_seconds():
    decision = FiveEquationEngine().evaluate(snapshot())
    markov = decision.model_evidence["markov_survival"]
    expected_rate = (0 + 1) / (20 + 10)
    assert markov["prediction_horizon_seconds"] == 5.0
    assert markov["flip_rate_per_second"] == pytest.approx(expected_rate)
    assert markov["survival_probability"] == pytest.approx(__import__("math").exp(-expected_rate * 5.0))
    assert decision.action == "ENTER"


def test_markov_five_second_horizon_vetoes_direction_unlikely_to_survive():
    decision = FiveEquationEngine().evaluate(snapshot(
        markov_flip_count=45,
        markov_exposure_ms=10_000,
    ))
    markov = decision.model_evidence["markov_survival"]
    assert markov["prediction_horizon_seconds"] == 5.0
    assert markov["survival_probability"] < 0.62
    assert decision.action == "WAIT"
    assert "markov_survival" in decision.model_evidence["diagnostics"]["failed_equations"]

def test_engine_waits_when_snapshot_is_stale():
    decision = FiveEquationEngine(max_snapshot_age_ms=500).evaluate(
        snapshot(now_ms=12_000), proposed_side="BUY"
    )
    assert decision.action == "WAIT"
    assert decision.reason == "MARKET_DATA_STALE_OR_INVALID"


def test_engine_waits_when_queue_is_not_depleting():
    decision = FiveEquationEngine().evaluate(snapshot(
        queue_consumption_rate=10, queue_replenishment_rate=20
    ), proposed_side="BUY")
    assert decision.action == "WAIT"
    assert decision.reason == "FIVE_EQUATION_CONFIRMATION_INCOMPLETE"
    assert decision.model_evidence["model_votes"][1] is False


def test_engine_waits_when_markov_or_hazard_conflicts():
    decision = FiveEquationEngine().evaluate(snapshot(
        markov_stay_count=5, markov_flip_count=90,
        reversal_count=50, directional_exposure_ms=1000,
    ), proposed_side="BUY")
    assert decision.action == "WAIT"
    assert decision.reason == "FIVE_EQUATION_CONFIRMATION_INCOMPLETE"


def test_engine_does_not_invent_direction_without_ofi_or_hawkes_consensus():
    decision = FiveEquationEngine().evaluate(snapshot(
        ofi=0,
        signed_events=[{"side": "SELL", "timestamp_ms": 10000}],
    ), proposed_side="BUY")
    assert decision.action == "WAIT"


def test_strategy_selector_only_accepts_selected_strategy_entries():
    selector = StrategySelector()
    flow_decision = FiveEquationEngine().evaluate(snapshot(), proposed_side="BUY")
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
        ofi_signed_expected_move_bps=-40.0,
        queue_direction="SELL",
        signed_events=[{"side": "SELL", "timestamp_ms": 10000}],
    )
    decision = FiveEquationEngine().evaluate(data, proposed_side="SELL")
    assert decision.action == "ENTER"
    assert decision.side == "SELL"
    assert decision.take_profit_price < decision.reference_price
    assert decision.stop_loss_price > decision.reference_price


def test_engine_originates_direction_from_its_own_ofi_and_ignores_flow_hint():
    engine = FiveEquationEngine()
    # The same Five-Equation snapshot must produce the same decision even if a
    # caller supplies a conflicting Flow direction.
    decision = engine.evaluate(snapshot(), proposed_side="SELL")
    assert decision.action == "ENTER"
    assert decision.side == "BUY"

    # With negative OFI and aligned sell-event intensity, Five-Equation itself
    # originates SELL even if a caller supplies a conflicting BUY hint.
    sell = engine.evaluate(snapshot(
        ofi=-80,
        ofi_signed_expected_move_bps=-40.0,
        queue_direction="SELL",
        signed_events=[{"side": "SELL", "timestamp_ms": 10000}],
    ), proposed_side="BUY")
    assert sell.action == "ENTER"
    assert sell.side == "SELL"


def test_queue_depletion_rejects_queue_measured_on_wrong_side():
    decision = FiveEquationEngine().evaluate(snapshot(
        queue_direction="SELL",
    ))
    assert decision.action == "WAIT"
    assert decision.model_evidence["queue_direction_validation"]["matches_candidate"] is False
    assert decision.model_evidence["model_votes"][1] is False


def test_queue_depletion_accepts_cancellation_driven_net_queue_shrinkage():
    decision = FiveEquationEngine().evaluate(snapshot(
        queue_ahead=70,
        queue_consumption_rate=0,
        queue_replenishment_rate=-30,
    ))
    queue = decision.model_evidence["queue_depletion"]
    assert queue["net_depletion_rate"] == 30
    assert queue["depletion_time_ms"] == pytest.approx(70 / 30 * 1000)
    assert queue["score"] > 0
    assert decision.model_evidence["model_votes"][1] is True


def test_queue_depletion_still_rejects_stable_or_growing_queue():
    engine = FiveEquationEngine()
    stable = engine.evaluate(snapshot(
        queue_ahead=100, queue_consumption_rate=0, queue_replenishment_rate=0,
    ))
    growing = engine.evaluate(snapshot(
        queue_ahead=110, queue_consumption_rate=0, queue_replenishment_rate=10,
    ))
    assert stable.model_evidence["queue_depletion"]["depletion_time_ms"] is None
    assert growing.model_evidence["queue_depletion"]["depletion_time_ms"] is None
    assert stable.model_evidence["model_votes"][1] is False
    assert growing.model_evidence["model_votes"][1] is False


def test_queue_depletion_uses_combined_executions_and_net_cancellations():
    decision = FiveEquationEngine().evaluate(snapshot(
        queue_ahead=80,
        queue_consumption_rate=20,
        queue_replenishment_rate=-10,
    ))
    queue = decision.model_evidence["queue_depletion"]
    assert queue["net_depletion_rate"] == 30
    assert queue["depletion_time_ms"] == pytest.approx(80 / 30 * 1000)

def test_reversal_hazard_includes_current_right_censored_episode():
    data = snapshot(directional_episode_durations_ms=[1000, 1200, 900, 1100], reversal_count=4, directional_exposure_ms=4200, current_direction_age_ms=800, forecast_horizon_ms=500)
    hazard = FiveEquationEngine._hazard(data)
    rate = 4 / 5000
    assert hazard["total_exposure_ms"] == 5000
    assert hazard["hazard_per_ms"] == pytest.approx(rate)
    assert hazard["reversal_probability"] == pytest.approx(1 - __import__("math").exp(-rate * 500))
    assert hazard["reversal_eta_ms"] == pytest.approx(1 / rate)

def test_reversal_hazard_is_unavailable_without_completed_history():
    hazard = FiveEquationEngine._hazard({"directional_episode_durations_ms": [], "reversal_count": 0, "directional_exposure_ms": 0})
    assert hazard["hazard_status"] == "INSUFFICIENT_HISTORY"
    assert hazard["reversal_probability"] is None
    assert hazard["reversal_eta_ms"] is None

def test_engine_waits_when_reversal_hazard_has_no_history():
    decision = FiveEquationEngine().evaluate(snapshot(directional_episode_durations_ms=[], reversal_count=0, directional_exposure_ms=0))
    assert decision.action == "WAIT"
    assert decision.model_evidence["equation_votes"]["reversal_hazard"]["passed"] is False

def test_reversal_probability_increases_with_forecast_horizon():
    short = FiveEquationEngine._hazard(snapshot(forecast_horizon_ms=250))
    long = FiveEquationEngine._hazard(snapshot(forecast_horizon_ms=1000))
    assert long["reversal_probability"] > short["reversal_probability"]

def test_exponential_hazard_eta_is_not_reduced_by_current_age():
    young = FiveEquationEngine._hazard(snapshot(current_direction_age_ms=100, current_direction_exposure_valid=False))
    old = FiveEquationEngine._hazard(snapshot(current_direction_age_ms=900, current_direction_exposure_valid=False))
    assert young["reversal_eta_ms"] == pytest.approx(old["reversal_eta_ms"])

def test_hawkes_uses_all_events_in_time_window_without_200_event_cap():
    events = [{"side": "BUY", "timestamp_ms": 10_000} for _ in range(250)]
    result = FiveEquationEngine._hawkes({
        "observed_at_ms": 10_000, "hawkes_baseline": 0.1,
        "hawkes_alpha": 0.5, "hawkes_beta": 1.5,
        "hawkes_window_ms": 30_000, "signed_events": events,
    })
    assert result["accepted_event_count"] == 250
    assert result["buy_intensity"] == pytest.approx(125.1)


def test_hawkes_rejects_future_stale_and_invalid_events():
    result = FiveEquationEngine._hawkes({
        "observed_at_ms": 10_000, "hawkes_baseline": 0.1,
        "hawkes_alpha": 0.5, "hawkes_beta": 1.5,
        "hawkes_window_ms": 5_000,
        "signed_events": [
            {"side": "BUY", "timestamp_ms": 10_001},
            {"side": "SELL", "timestamp_ms": -1},
            {"side": "BUY", "timestamp_ms": 1},
            {"side": "HOLD", "timestamp_ms": 9_999},
            {"side": "BUY", "timestamp_ms": 9_000},
        ],
    })
    assert result["accepted_event_count"] == 1
    assert result["rejected_event_count"] == 4
    assert result["sell_intensity"] == pytest.approx(0.1)


def test_hawkes_same_millisecond_distinct_trade_ids_are_retained_once():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "BTCUSDT", "captured_at_ms": 10_000,
        "depth": {"10": {"bid_quantity": 10, "ask_quantity": 10, "imbalance_pct": 0}},
        "trade_flow_15s": {}, "mid_price": 100,
        "recent_trades": [
            {"trade_id": 101, "aggressor": "BUY", "timestamp_ms": 9_999, "price": 100, "quantity": 1},
            {"trade_id": 102, "aggressor": "BUY", "timestamp_ms": 9_999, "price": 100, "quantity": 2},
        ],
    }
    first = builder.build(base)
    assert len(first["signed_events"]) == 2
    repeated = builder.build({**base, "captured_at_ms": 10_100})
    assert len(repeated["signed_events"]) == 2


def test_queue_diagnostics_are_carried_into_final_decision_evidence():
    decision = FiveEquationEngine().evaluate(snapshot(
        queue_interval_complete=False,
        queue_interval_missing_reason="INSUFFICIENT_SHARED_PRICE_LEVELS",
        queue_level_count=10,
        queue_shared_level_count=1,
        queue_level_overlap_ratio=0.1,
        queue_interval_seconds=0.5,
        queue_interval_trade_count=0,
        queue_interval_consumed_quantity=0.0,
        queue_cancellation_residual_rate=0.0,
        queue_measurement_source="TOP_10_OPPOSING_PRICE_LEVELS",
    ))
    queue = decision.model_evidence["queue_depletion"]
    assert queue["interval_complete"] is False
    assert queue["interval_status"] == "INSUFFICIENT_SHARED_PRICE_LEVELS"
    assert queue["level_count"] == 10
    assert queue["shared_level_count"] == 1
    assert queue["level_overlap_ratio"] == pytest.approx(0.1)
    assert queue["trade_count"] == 0
    assert queue["net_depletion_rate"] > 0
    # A positive-looking rate from an explicitly incomplete interval must
    # never confirm depletion; raw metrics remain visible for diagnosis.
    assert decision.model_evidence["model_votes"][1] is False


def test_incomplete_queue_interval_with_zero_net_depletion_remains_rejected():
    decision = FiveEquationEngine().evaluate(snapshot(
        queue_ahead=100,
        queue_consumption_rate=0,
        queue_replenishment_rate=0,
        queue_interval_complete=False,
        queue_interval_missing_reason="TRADE_TAPE_UNAVAILABLE",
    ))
    queue = decision.model_evidence["queue_depletion"]
    assert queue["interval_status"] == "TRADE_TAPE_UNAVAILABLE"
    assert queue["net_depletion_rate"] == 0
    assert queue["depletion_time_ms"] is None
    assert decision.model_evidence["model_votes"][1] is False
