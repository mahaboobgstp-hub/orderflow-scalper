import math

from app.execution.momentum_survival_execution import (
    MomentumSurvivalConfig,
    MomentumSurvivalExecutionEngine,
    MomentumSurvivalExecutionState,
)


def evidence(ts=10_000, alpha=0.379, beta=0.0, favourable=True, samples=20):
    return {
        "captured_at_ms": ts,
        "current_to_opposite_rate": alpha,
        "opposite_to_current_rate": beta,
        "current_pressure_favourable": favourable,
        "consecutive_sample_count": samples,
        # Deliberately omit OFI, queue, hazard and Hawkes fields:
        # none of them may be required for a Markov-only exit.
    }


def state():
    return MomentumSurvivalExecutionState(
        symbol="BTCUSDT", side="BUY", entry_price=100.0
    )


def test_markov_probability_is_bounded_and_directional():
    engine = MomentumSurvivalExecutionEngine()
    survival = engine._markov_survival(4.0, 1.0, 5.0)
    assert 0.0 <= survival <= 1.0
    assert engine._markov_survival(0.0, 0.0, 5.0) == 1.0
    assert engine._markov_survival(0.0, 0.0, 5.0, currently_favourable=False) == 0.0


def test_markov_85_percent_adverse_requires_two_fresh_observations():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    first = engine.evaluate(position, evidence(10_000), now_ms=10_000)
    second = engine.evaluate(position, evidence(10_250), now_ms=10_250)

    assert 84.0 <= first["markov_adverse_strength"] <= 86.0
    assert first["status"] == "HOLD"
    assert first["reason"] == "MARKOV_ADVERSE_CONFIRMATION_PENDING"
    assert second["status"] == "EXIT_RECOMMENDED"
    assert second["reason"] == "MARKOV_PERSISTENT_ADVERSE_STATE"
    assert second["execution_authorized"] is True
    assert second["mode"] == "INDEPENDENT_MARKOV_BINANCE_EXIT"


def test_90_percent_critical_markov_signal_cannot_bypass_two_hits():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    first = engine.evaluate(position, evidence(10_000, alpha=1.0), now_ms=10_000)
    second = engine.evaluate(position, evidence(10_250, alpha=1.0), now_ms=10_250)

    assert first["markov_adverse_strength"] >= 90.0
    assert first["status"] == "HOLD"
    assert first["deteriorating_observations"] == 1
    assert second["status"] == "EXIT_RECOMMENDED"
    assert second["reason"] == "MARKOV_CRITICAL_ADVERSE_STATE"
    assert second["deteriorating_observations"] == 2


def test_markov_adverse_state_alone_can_trigger_exit():
    engine = MomentumSurvivalExecutionEngine()
    result = engine.evaluate(
        state(), evidence(alpha=0.0, beta=0.0, favourable=False), now_ms=10_000
    )
    assert result["markov_adverse_state_probability"] == 1.0
    assert result["markov_adverse_strength"] == 100.0
    assert result["status"] == "HOLD"
    assert result["deteriorating_observations"] == 1


def test_duplicate_timestamp_does_not_reset_confirmation():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    first = engine.evaluate(position, evidence(10_000), now_ms=10_000)
    duplicate = engine.evaluate(position, evidence(10_000), now_ms=10_000)

    assert first["deteriorating_observations"] == 1
    assert duplicate["reason"] == "DUPLICATE_EVIDENCE_IGNORED"
    # Duplicate evidence must leave the live persistence counter unchanged.
    assert position.deteriorating_observations == 1

    second = engine.evaluate(position, evidence(10_250), now_ms=10_250)
    assert second["status"] == "EXIT_RECOMMENDED"
    assert position.deteriorating_observations == 2


def test_out_of_order_evidence_is_ignored_without_resetting_confirmation():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    engine.evaluate(position, evidence(10_000), now_ms=10_000)
    older = engine.evaluate(position, evidence(9_900), now_ms=10_000)
    assert older["reason"] == "OUT_OF_ORDER_EVIDENCE_IGNORED"
    assert position.deteriorating_observations == 1
    next_result = engine.evaluate(position, evidence(10_250), now_ms=10_250)
    assert next_result["status"] == "EXIT_RECOMMENDED"


def test_insufficient_samples_and_stale_data_do_not_exit():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    insufficient = engine.evaluate(
        position, evidence(samples=7), now_ms=10_000
    )
    assert insufficient["status"] == "HOLD"
    assert insufficient["reason"] == "MARKOV_EVIDENCE_INSUFFICIENT"
    stale = engine.evaluate(position, evidence(1_000), now_ms=10_000)
    assert stale["status"] == "HOLD"
    assert stale["reason"] == "STALE_OR_INVALID_EVIDENCE"



def test_configurable_minimum_observations_gates_markov_evaluation():
    engine = MomentumSurvivalExecutionEngine(
        MomentumSurvivalConfig(min_samples_for_exit=30, persistence_observations=2)
    )
    position = state()
    below_minimum = engine.evaluate(position, evidence(samples=29), now_ms=10_000)
    at_minimum = engine.evaluate(position, evidence(10_250, samples=30), now_ms=10_250)

    assert below_minimum["reason"] == "MARKOV_EVIDENCE_INSUFFICIENT"
    assert at_minimum["reason"] == "MARKOV_WARMUP_COMPLETE"
    assert at_minimum["markov_sample_count"] == 30
    first_after_warmup = engine.evaluate(
        position, evidence(10_500, samples=31), now_ms=10_500
    )
    second_after_warmup = engine.evaluate(
        position, evidence(10_750, samples=32), now_ms=10_750
    )
    assert first_after_warmup["reason"] == "MARKOV_ADVERSE_CONFIRMATION_PENDING"
    assert first_after_warmup["deteriorating_observations"] == 1
    assert second_after_warmup["status"] == "EXIT_RECOMMENDED"


def test_configurable_consecutive_threshold_hits_are_enforced():
    engine = MomentumSurvivalExecutionEngine(
        MomentumSurvivalConfig(min_samples_for_exit=1, persistence_observations=5)
    )
    position = state()
    # Sample 1 completes the warm-up; five qualifying hits must follow it.
    results = [
        engine.evaluate(position, evidence(10_000 + i * 250, samples=i + 1), now_ms=10_000 + i * 250)
        for i in range(6)
    ]

    assert results[0]["reason"] == "MARKOV_WARMUP_COMPLETE"
    assert [x["status"] for x in results[1:5]] == ["HOLD"] * 4
    assert results[5]["status"] == "EXIT_RECOMMENDED"
    assert results[5]["deteriorating_observations"] == 5
