import math

from app.execution.momentum_survival_execution import (
    MomentumSurvivalConfig,
    MomentumSurvivalExecutionEngine,
    MomentumSurvivalExecutionState,
)

STATES = ("FAVOURABLE", "NEUTRAL", "ADVERSE")


def rates(f_to_n=0.0, f_to_a=0.379, n_to_f=0.0, n_to_a=0.0,
          a_to_f=0.0, a_to_n=0.0):
    return {
        "FAVOURABLE": {"FAVOURABLE": 0.0, "NEUTRAL": f_to_n, "ADVERSE": f_to_a},
        "NEUTRAL": {"FAVOURABLE": n_to_f, "NEUTRAL": 0.0, "ADVERSE": n_to_a},
        "ADVERSE": {"FAVOURABLE": a_to_f, "NEUTRAL": a_to_n, "ADVERSE": 0.0},
    }


def evidence(ts=10_000, current="FAVOURABLE", transition_rates=None, samples=20):
    return {
        "captured_at_ms": ts,
        "current_state": current,
        "transition_rates": transition_rates or rates(),
        "consecutive_sample_count": samples,
        "position_return_pct": 0.20,
    }


def state():
    return MomentumSurvivalExecutionState(symbol="BTCUSDT", side="BUY", entry_price=100.0)


def test_three_state_model_returns_normalized_probabilities():
    engine = MomentumSurvivalExecutionEngine()
    probabilities = engine._three_state_probability(
        rates(f_to_n=0.4, f_to_a=0.2, n_to_f=0.3, n_to_a=0.2,
              a_to_f=0.1, a_to_n=0.4),
        "FAVOURABLE", 5.0,
    )
    assert set(probabilities) == set(STATES)
    assert all(0.0 <= value <= 1.0 for value in probabilities.values())
    assert math.isclose(sum(probabilities.values()), 1.0, abs_tol=1e-9)


def test_all_six_directed_transitions_affect_three_state_model():
    engine = MomentumSurvivalExecutionEngine()
    base = engine._three_state_probability(rates(), "FAVOURABLE", 5.0)
    expanded = engine._three_state_probability(
        rates(f_to_n=0.2, f_to_a=0.1, n_to_f=0.3, n_to_a=0.4,
              a_to_f=0.5, a_to_n=0.6), "FAVOURABLE", 5.0,
    )
    assert expanded != base
    assert expanded["ADVERSE"] > 0.0


def test_neutral_state_persistence_and_zero_rate_are_stable():
    engine = MomentumSurvivalExecutionEngine()
    probabilities = engine._three_state_probability(rates(), "NEUTRAL", 5.0)
    assert probabilities == {"FAVOURABLE": 0.0, "NEUTRAL": 1.0, "ADVERSE": 0.0}


def test_adverse_current_state_is_reported_as_adverse_occupancy_not_transition_ratio():
    engine = MomentumSurvivalExecutionEngine()
    result = engine.evaluate(
        state(), {**evidence(current="ADVERSE", transition_rates=rates()), "position_return_pct": -0.20},
        now_ms=10_000,
    )
    assert result["markov_current_state"] == "ADVERSE"
    assert result["markov_adverse_state_probability"] == 1.0
    assert result["markov_adverse_strength"] == 100.0
    assert result["status"] == "EXIT_RECOMMENDED"
    assert result["reason"] == "MARKOV_CRITICAL_ADVERSE_STATE"
    assert result["deteriorating_observations"] == 1


def test_one_confirmed_adverse_observation_exits_without_waiting_for_another_episode():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    result = engine.evaluate(position, evidence(10_000, current="ADVERSE"), now_ms=10_000)
    assert result["markov_adverse_strength"] > 85.0
    assert result["status"] == "EXIT_RECOMMENDED"
    assert result["reason"] == "MARKOV_CRITICAL_ADVERSE_STATE"
    assert result["deteriorating_observations"] == 1


def test_critical_markov_signal_exits_on_first_fresh_hit():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    critical_rates = rates(f_to_a=1.0)
    first = engine.evaluate(position, evidence(10_000, current="ADVERSE", transition_rates=critical_rates), now_ms=10_000)
    assert first["markov_adverse_strength"] >= 90.0
    assert first["status"] == "EXIT_RECOMMENDED"
    assert first["reason"] == "MARKOV_CRITICAL_ADVERSE_STATE"
    assert first["deteriorating_observations"] == 1


def test_duplicate_and_out_of_order_evidence_do_not_change_persistence():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    engine.evaluate(position, evidence(10_000, current="ADVERSE"), now_ms=10_000)
    duplicate = engine.evaluate(position, evidence(10_000), now_ms=10_000)
    older = engine.evaluate(position, evidence(9_900), now_ms=10_000)
    assert duplicate["reason"] == "DUPLICATE_EVIDENCE_IGNORED"
    assert older["reason"] == "OUT_OF_ORDER_EVIDENCE_IGNORED"
    assert position.deteriorating_observations == 1
    next_hit = engine.evaluate(position, evidence(10_250, current="ADVERSE"), now_ms=10_250)
    assert next_hit["status"] == "EXIT_RECOMMENDED"
    assert next_hit["deteriorating_observations"] == 2


def test_insufficient_and_stale_evidence_hold():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    assert engine.evaluate(position, evidence(samples=7), now_ms=10_000)["reason"] == "MARKOV_EVIDENCE_INSUFFICIENT"
    assert engine.evaluate(position, evidence(1_000), now_ms=10_000)["reason"] == "STALE_OR_INVALID_EVIDENCE"


def test_configurable_warmup_and_persistence_are_preserved():
    engine = MomentumSurvivalExecutionEngine(
        MomentumSurvivalConfig(min_samples_for_exit=3, persistence_observations=3)
    )
    position = state()
    results = [
        engine.evaluate(position, evidence(10_000 + i * 250, samples=i + 1), now_ms=10_000 + i * 250)
        for i in range(5)
    ]
    assert results[2]["reason"] == "MARKOV_WARMUP_COMPLETE"
    assert results[3]["deteriorating_observations"] == 1
    assert results[4]["deteriorating_observations"] == 2
    assert results[4]["status"] == "HOLD"


def test_backend_calibration_defaults_are_fixed_and_expected():
    config = MomentumSurvivalConfig()
    assert config.horizon_seconds == 10.0
    assert config.markov_exit_probability == 0.85
    assert config.markov_critical_exit_probability == 0.90
    assert config.min_samples_for_exit == 10
    assert config.persistence_observations == 1
    assert config.gradual_adverse_loss_pct == 0.05


def test_gradual_adverse_drift_exits_without_a_sharp_adverse_episode():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    gradual = evidence(10_000, current="NEUTRAL", transition_rates=rates(n_to_a=0.1))
    gradual["position_return_pct"] = -0.08
    result = engine.evaluate(position, gradual, now_ms=10_000)
    assert result["status"] == "EXIT_RECOMMENDED"
    assert result["reason"] == "ADVERSE_POSITION_MOMENTUM_DETERIORATION"
    assert result["gradual_loss_triggered"] is True


def test_favourable_position_exits_on_exactly_one_confirmed_adverse_episode():
    engine = MomentumSurvivalExecutionEngine()
    result = engine.evaluate(
        state(), evidence(10_000, current="ADVERSE", transition_rates=rates()),
        now_ms=10_000,
    )
    assert result["position_situation"] == "FAVOURABLE"
    assert result["favourable_single_adverse_episode"] is True
    assert result["status"] == "EXIT_RECOMMENDED"


def test_already_adverse_position_exits_on_deterioration_without_episode_persistence():
    engine = MomentumSurvivalExecutionEngine()
    adverse_rates = rates(n_to_a=0.1)
    result = engine.evaluate(
        state(), {**evidence(10_000, current="NEUTRAL", transition_rates=adverse_rates),
                  "position_return_pct": -0.20},
        now_ms=10_000,
    )
    assert result["position_situation"] == "ADVERSE"
    assert result["already_adverse_deterioration"] is True
    assert result["status"] == "EXIT_RECOMMENDED"
    assert result["reason"] == "ADVERSE_POSITION_MOMENTUM_DETERIORATION"


def test_position_situation_missing_never_guesses_favourable_or_adverse():
    payload = evidence()
    payload.pop("position_return_pct")
    result = MomentumSurvivalExecutionEngine().evaluate(state(), payload, now_ms=10_000)
    assert result["status"] == "HOLD"
    assert result["reason"] == "POSITION_SITUATION_UNAVAILABLE"
    assert result["position_situation"] == "UNKNOWN"
