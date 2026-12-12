import pytest
from fastapi import HTTPException

from app.services import operator_control
from app.services.risk_management import RiskManagementEngine


@pytest.mark.anyio
@pytest.mark.parametrize("enabled", [False, True])
async def test_operator_toggle_controls_persistent_demo_kill_switch(enabled, monkeypatch):
    old_runtime = operator_control.runtime
    old_events = list(operator_control.state["events"])
    old_updated = operator_control.state["updated_at"]
    risk = RiskManagementEngine()
    risk.set_kill_switch(True, "old mirrored persistent halt")

    class DemoLedgerStub:
        def __init__(self):
            self.calls = []
        def set_kill_switch_enabled(self, value):
            self.calls.append(value)
            return {"enabled": value, "active": False if not value else False, "reason": None}

    class RuntimeStub:
        def __init__(self):
            self.risk_engine = risk
            self.demo_risk_ledger = DemoLedgerStub()
            self.demo_risk_storage_ready = True
        def status(self):
            return {"state": "RUNNING"}

    runtime = RuntimeStub()
    operator_control.set_runtime(runtime)
    monkeypatch.setenv("CONTROL_API_TOKEN", "test-control-token")
    try:
        result = await operator_control.set_persistent_kill_switch_enabled(
            operator_control.KillSwitchEnableRequest(enabled=enabled),
            "test-control-token",
        )
        assert result["updated"] is True
        assert result["persisted"] is True
        assert result["enabled"] is enabled
        assert runtime.demo_risk_ledger.calls == [enabled]
        # The legacy in-memory mirror must not survive either operator choice.
        assert risk.kill_switch_status()["active"] is False
    finally:
        operator_control.set_runtime(old_runtime)
        operator_control.state["events"] = old_events
        operator_control.state["updated_at"] = old_updated


@pytest.mark.anyio
async def test_operator_toggle_fails_closed_when_database_migration_is_missing(monkeypatch):
    old_runtime = operator_control.runtime

    class DemoLedgerStub:
        def __init__(self):
            self.set_kill_switch_enabled = None

    class RuntimeStub:
        demo_risk_ledger = DemoLedgerStub()
        demo_risk_storage_ready = True

    operator_control.set_runtime(RuntimeStub())
    monkeypatch.setenv("CONTROL_API_TOKEN", "test-control-token")
    try:
        with pytest.raises(HTTPException) as exc:
            await operator_control.set_persistent_kill_switch_enabled(
                operator_control.KillSwitchEnableRequest(enabled=False),
                "test-control-token",
            )
        assert exc.value.status_code == 503
    finally:
        operator_control.set_runtime(old_runtime)
