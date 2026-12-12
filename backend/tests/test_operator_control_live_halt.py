import pytest
from fastapi import HTTPException

from app.services import operator_control


class FakeLedger:
    def __init__(self):
        self.calls = []

    def set_kill_switch(self, active, reason):
        self.calls.append((active, reason))
        return {"active": active, "reason": reason}


class FakeRiskEngine:
    def __init__(self):
        self.calls = []

    def set_kill_switch(self, active, reason):
        self.calls.append((active, reason))
        return {"active": active, "reason": reason}


class FakeRepository:
    def __init__(self):
        self.engine_state_calls = []
        self.session_calls = []

    async def engine_state(self, **kwargs):
        self.engine_state_calls.append(kwargs)
        return True

    async def save_runtime_session(self, snapshot, status):
        self.session_calls.append((snapshot, status))
        return True


class FakeRuntime:
    def __init__(self, live=True, schema_certified=True):
        self.live = live
        self.live_schema_isolation_certified = schema_certified
        self.live_risk_ledger = FakeLedger()
        self.risk_engine = FakeRiskEngine()
        self.repository = FakeRepository()

    def _selected_execution_is_live(self):
        return self.live

    def status(self):
        return {"state": "RUNNING", "mode": "BINANCE_FUTURES_LIVE" if self.live else "BINANCE_FUTURES_DEMO_ONLY"}

    def session_snapshot(self):
        return {"active": True, "state": "RUNNING", "mode": "BINANCE_FUTURES_LIVE" if self.live else "BINANCE_FUTURES_DEMO_ONLY"}


@pytest.mark.asyncio
async def test_emergency_halt_targets_live_ledger_when_live_is_selected(monkeypatch):
    runtime = FakeRuntime(live=True)
    monkeypatch.setattr(operator_control, "runtime", runtime)
    monkeypatch.setenv("CONTROL_API_TOKEN", "test-token")
    monkeypatch.setitem(operator_control.state, "mode", "BINANCE_FUTURES_LIVE")

    result = await operator_control.engine_command(
        operator_control.EngineCommandRequest(command="EMERGENCY_HALT"),
        x_control_token="test-token",
    )

    assert result["applied"] is True
    assert runtime.live_risk_ledger.calls == [(True, "OPERATOR_EMERGENCY_HALT")]
    assert runtime.risk_engine.calls == []
    assert runtime.repository.engine_state_calls[0]["mode"] == "BINANCE_FUTURES_LIVE"


@pytest.mark.asyncio
async def test_emergency_halt_targets_demo_risk_engine_when_demo_is_selected(monkeypatch):
    runtime = FakeRuntime(live=False)
    monkeypatch.setattr(operator_control, "runtime", runtime)
    monkeypatch.setenv("CONTROL_API_TOKEN", "test-token")
    monkeypatch.setitem(operator_control.state, "mode", "BINANCE_FUTURES_DEMO_ONLY")

    result = await operator_control.engine_command(
        operator_control.EngineCommandRequest(command="EMERGENCY_HALT"),
        x_control_token="test-token",
    )

    assert result["applied"] is True
    assert runtime.risk_engine.calls == [(True, "OPERATOR_EMERGENCY_HALT")]
    assert runtime.live_risk_ledger.calls == []


@pytest.mark.asyncio
async def test_live_emergency_halt_fails_closed_if_schema_isolation_is_not_certified(monkeypatch):
    runtime = FakeRuntime(live=True, schema_certified=False)
    monkeypatch.setattr(operator_control, "runtime", runtime)
    monkeypatch.setenv("CONTROL_API_TOKEN", "test-token")

    with pytest.raises(HTTPException) as exc:
        await operator_control.engine_command(
            operator_control.EngineCommandRequest(command="EMERGENCY_HALT"),
            x_control_token="test-token",
        )

    assert exc.value.detail == "LIVE_PERSISTENT_KILL_SWITCH_UNAVAILABLE_OR_SCHEMA_UNCERTIFIED"
    assert runtime.live_risk_ledger.calls == []
    assert runtime.risk_engine.calls == []
