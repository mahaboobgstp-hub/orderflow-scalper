import pytest

from app.execution.momentum_survival_execution import (
    MomentumSurvivalExecutionState,
)
from app.momentum_survival_executor import IndependentMomentumSurvivalExecutor


class DummyClient:
    pass


class DummyHazardDetector:
    def evaluate(self, **kwargs):
        return {"confirmed": False, "reason": "NOT_CONFIRMED"}


@pytest.mark.asyncio
async def test_evaluate_symbol_consumes_real_three_state_evidence_and_updates_event_buffers(monkeypatch):
    executor = IndependentMomentumSurvivalExecutor(DummyClient())
    executor.hazard_detector = DummyHazardDetector()
    executor.enabled = True  # This test exercises decision evaluation while the operator toggle is selected.
    executor.positions["BTCUSDT"] = {
        "symbol": "BTCUSDT",
        "side": "BUY",
        "entry_price": 100.0,
        "amount": 1.0,
        "quantity": 1.0,
    }
    executor.states["BTCUSDT"] = MomentumSurvivalExecutionState(
        symbol="BTCUSDT", side="BUY", entry_price=100.0
    )
    now = 10_000
    evidence = {
        "captured_at_ms": now,
        "current_state": "ADVERSE",\n        "position_return_pct": 0.20,
        "transition_rates": {
            "FAVOURABLE": {"FAVOURABLE": 0.0, "NEUTRAL": 0.0, "ADVERSE": 0.379},
            "NEUTRAL": {"FAVOURABLE": 0.0, "NEUTRAL": 0.0, "ADVERSE": 0.0},
            "ADVERSE": {"FAVOURABLE": 0.0, "NEUTRAL": 0.0, "ADVERSE": 0.0},
        },
        "consecutive_sample_count": 20,
        "opposing_event_times_ms": [9_900, 9_950],
        "own_event_times_ms": [9_925],
    }
    monkeypatch.setattr("app.momentum_survival_executor.time.time", lambda: now / 1000)
    monkeypatch.setattr(executor, "_evidence", lambda symbol, side, timestamp: evidence)

    async def no_exchange_close(position, decision):
        return {"verified_flat": False, "status": "TEST_DECISION_ONLY"}
    monkeypatch.setattr(executor, "_close", no_exchange_close)

    await executor._evaluate_symbol("BTCUSDT")

    state = executor.states["BTCUSDT"]
    assert list(state.opposing_event_times_ms) == [9_900, 9_950]
    assert list(state.own_event_times_ms) == [9_925]
    assert executor._last_decisions["BTCUSDT"]["reason"] == "MARKOV_CRITICAL_ADVERSE_STATE"
    assert executor._last_decisions["BTCUSDT"]["status"] == "EXIT_RECOMMENDED"
