import pytest

from app.execution.momentum_survival_execution import (
    MomentumSurvivalConfig,
    MomentumSurvivalExecutionEngine,
    MomentumSurvivalExecutionState,
)


def evidence(ts=10_000):
    return {
        "captured_at_ms": ts,
        "ofi": -1.0,
        "ofi_beta": 1.0,
        "opposing_queue_qty": 1.0,
        "opposing_market_rate": 10.0,
        "opposing_limit_add_rate": 0.0,
        "current_to_opposite_rate": 10.0,
        "opposite_to_current_rate": 0.0,
        "hazard_base_rate": 1.0,
        "hazard_pressure": 1.0,
        "opposing_event_alpha": 5.0,
        "own_event_alpha": 0.1,
        "consecutive_sample_count": 3,
        "current_pressure_favourable": True,
    }


def state():
    result = MomentumSurvivalExecutionState(
        symbol="BTCUSDT", side="BUY", entry_price=100.0
    )
    result.opposing_event_times_ms.extend([9_500, 9_700, 9_900])
    return result


def test_one_deteriorating_observation_does_not_exit():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    result = engine.evaluate(position, evidence(10_000), now_ms=10_000)
    assert result["status"] == "HOLD"
    assert result["deteriorating_observations"] == 1
    assert result["execution_authorized"] is False


def test_persistent_five_equation_deterioration_recommends_exit():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    first = engine.evaluate(position, evidence(10_000), now_ms=10_000)
    second = engine.evaluate(position, evidence(10_250), now_ms=10_250)
    assert first["status"] == "HOLD"
    assert second["status"] == "EXIT_RECOMMENDED"
    assert second["reason"] == "FIVE_EQUATION_PERSISTENT_MOMENTUM_DETERIORATION"
    assert set(second["components"]) == {
        "ofi_adverse_impact",
        "opposing_queue_depletion",
        "markov_direction_failure",
        "reversal_hazard",
        "opposing_hawkes_clustering",
    }
    assert second["execution_authorized"] is False


def test_stale_or_missing_evidence_fails_to_hold_not_exit():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    stale = engine.evaluate(position, evidence(1_000), now_ms=10_000)
    assert stale["status"] == "HOLD"
    assert stale["reason"] == "STALE_OR_INVALID_EVIDENCE"
    incomplete = engine.evaluate(position, {"captured_at_ms": 10_250}, now_ms=10_250)
    assert incomplete["status"] == "HOLD"
    assert incomplete["reason"] == "INCOMPLETE_EVIDENCE"


def test_non_monotonic_evidence_resets_persistence():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    engine.evaluate(position, evidence(10_000), now_ms=10_000)
    result = engine.evaluate(position, evidence(10_000), now_ms=10_000)
    assert result["status"] == "HOLD"
    assert result["reason"] == "NON_MONOTONIC_EVIDENCE"
    assert position.deteriorating_observations == 0


def test_markov_survival_is_bounded_and_directional():
    engine = MomentumSurvivalExecutionEngine()
    survival = engine._markov_survival(4.0, 1.0, 5.0)
    assert 0.0 <= survival <= 1.0
    assert engine._markov_survival(0.0, 0.0, 5.0) == 1.0



def test_persistent_adverse_pressure_is_not_counted_as_recovery():
    engine = MomentumSurvivalExecutionEngine()
    position = state()
    adverse = evidence(10_000)
    adverse["current_pressure_favourable"] = False
    adverse["current_to_opposite_rate"] = 0.0
    adverse["opposite_to_current_rate"] = 0.0

    result = engine.evaluate(position, adverse, now_ms=10_000)

    assert result["markov_direction_survival_probability"] == 0.0
    assert result["components"]["markov_direction_failure"] == 1.0
    assert result["markov_current_pressure_favourable"] is False


def test_markov_recovery_requires_adverse_to_favourable_transitions():
    engine = MomentumSurvivalExecutionEngine()
    no_recovery = engine._markov_survival(0.0, 0.0, 5.0, currently_favourable=False)
    observed_recovery = engine._markov_survival(0.0, 2.0, 5.0, currently_favourable=False)

    assert no_recovery == 0.0
    assert observed_recovery > no_recovery
    assert observed_recovery < 1.0


def test_markov_favourable_state_can_deteriorate():
    engine = MomentumSurvivalExecutionEngine()
    survival = engine._markov_survival(2.0, 0.0, 5.0, currently_favourable=True)

    assert 0.0 <= survival < 0.001
