import base64
import json
import time

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.execution.postgres_risk_ledger import PostgresRiskLedger
from app.services import operator_control
from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


def _service_role_jwt():
    payload = base64.urlsafe_b64encode(json.dumps({"role": "service_role"}).encode()).decode().rstrip("=")
    return f"header.{payload}.signature"


def test_postgres_kill_switch_status_exposes_durable_cooldown_fields():
    now = int(time.time() * 1000)
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[{
        "singleton_id": 1, "kill_switch_active": True,
        "kill_switch_reason": "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED",
        "updated_ms": now - 1000, "cooldown_started_ms": now - 1000,
        "cooldown_until_ms": now + 179000,
    }])))
    ledger = PostgresRiskLedger(url="https://example.supabase.co", key=_service_role_jwt(), client=client)
    status = ledger.kill_switch_status()
    assert status["active"] is True
    assert status["cooldown_started_ms"] == now - 1000
    assert status["cooldown_until_ms"] == now + 179000
    assert status["cooldown_until_ms"] - status["cooldown_started_ms"] == 180000
    assert 178 <= status["cooldown_remaining_seconds"] <= 180
    client.close()


def test_manual_early_unlock_calls_only_dedicated_cooldown_rpc():
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["payload"] = json.loads(request.content)
        return httpx.Response(200, json={"active": False, "reason": None, "released_automatically": False})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(url="https://example.supabase.co", key=_service_role_jwt(), client=client)
    result = ledger.release_consecutive_loss_cooldown(automatic=False, now_ms=123456)
    assert result["active"] is False
    assert seen["path"].endswith("/rpc/execution_risk_release_consecutive_loss_cooldown")
    assert seen["payload"]["p_payload"] == {"automatic": False, "now_ms": 123456}
    client.close()


def test_runtime_auto_unlocks_only_after_expiry_and_complete_reconciliation():
    now = int(time.time() * 1000)

    class Ledger:
        def __init__(self):
            self.released = []
        def kill_switch_status(self):
            return {"active": True, "reason": "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED",
                    "cooldown_until_ms": now - 1}
        def cooldown_release_readiness(self):
            return {"ready": True}
        def release_consecutive_loss_cooldown(self, *, automatic):
            self.released.append(automatic)
        def status_after_release(self):
            return {"active": False, "reason": None}

    ledger = Ledger()
    calls = {"count": 0}
    def status():
        calls["count"] += 1
        return {"active": False, "reason": None} if calls["count"] > 1 else {
            "active": True, "reason": "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED",
            "cooldown_until_ms": now - 1,
        }
    ledger.kill_switch_status = status
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime.demo_risk_ledger = ledger
    runtime.demo_risk_reconciliation = {
        "complete": False,
        "active_state_complete": True,
        "autonomous_state_complete": True,
        "autonomous_historical_breach_audit_complete": True,
        "autonomous_failures": [],
        "account_state_mismatches": [],
    }
    result = runtime._demo_risk_status()
    assert ledger.released == [True]
    assert result["active"] is False
    assert result["verified"] is True


def test_runtime_does_not_auto_unlock_when_private_stream_is_disconnected():
    now = int(time.time() * 1000)

    class Ledger:
        released = False
        def kill_switch_status(self):
            return {"active": True, "reason": "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED",
                    "cooldown_until_ms": now - 1}
        def cooldown_release_readiness(self):
            return {"ready": True}
        def release_consecutive_loss_cooldown(self, *, automatic):
            self.released = True

    class Monitor:
        connected = False

    ledger = Ledger()
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime.demo_risk_ledger = ledger
    runtime.demo_risk_reconciliation = {
        "active_state_complete": True,
        "autonomous_state_complete": True,
        "autonomous_historical_breach_audit_complete": True,
        "autonomous_failures": [],
        "account_state_mismatches": [],
    }
    runtime.demo_user_stream_monitor = Monitor()
    result = runtime._demo_risk_status()
    assert ledger.released is False
    assert result["active"] is True


def test_runtime_auto_unlock_does_not_depend_on_retired_global_reconciliation():
    now = int(time.time() * 1000)

    class Ledger:
        released = False
        def kill_switch_status(self):
            return {"active": True, "reason": "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED",
                    "cooldown_until_ms": now - 1} if not self.released else {"active": False, "reason": None}
        def cooldown_release_readiness(self):
            return {"ready": True}
        def release_consecutive_loss_cooldown(self, *, automatic):
            self.released = True

    ledger = Ledger()
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime.demo_risk_ledger = ledger
    runtime.demo_risk_reconciliation = {"complete": False, "failures": ["LEGACY_DIAGNOSTIC"]}
    result = runtime._demo_risk_status()
    assert ledger.released is True
    assert result["active"] is False


def test_operator_can_early_unlock_only_the_consecutive_loss_cooldown(monkeypatch):
    class Ledger:
        def kill_switch_status(self):
            return {"active": True, "reason": "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED"}
        def cooldown_release_readiness(self):
            return {"ready": True, "unresolved_reservations": 0, "unprotected_positions": []}
        def release_consecutive_loss_cooldown(self, *, automatic):
            assert automatic is False
            return {"active": False, "reason": None}

    class Runtime:
        demo_risk_ledger = Ledger()
        demo_risk_storage_ready = True
        demo_risk_reconciliation = {
            "complete": False,
            "active_state_complete": True,
            "autonomous_state_complete": True,
            "autonomous_historical_breach_audit_complete": True,
            "autonomous_failures": [],
            "account_state_mismatches": [],
        }
        def status(self):
            return {"state": "RUNNING"}

    monkeypatch.setenv("CONTROL_API_TOKEN", "cooldown-test-token")
    operator_control.set_runtime(Runtime())
    app = FastAPI()
    app.include_router(operator_control.router)
    try:
        response = TestClient(app).post(
            "/api/control/risk/kill-switch/reset",
            headers={"X-Control-Token": "cooldown-test-token"},
        )
        assert response.status_code == 200
        assert response.json()["early_unlock"] is True
        assert response.json()["persisted"] is True
    finally:
        operator_control.set_runtime(None)



def test_operator_cannot_early_unlock_when_private_stream_is_disconnected(monkeypatch):
    class Ledger:
        def kill_switch_status(self):
            return {"active": True, "reason": "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED"}
        def cooldown_release_readiness(self):
            raise AssertionError("readiness must not be checked while private stream is disconnected")

    class Monitor:
        connected = False

    class Runtime:
        demo_risk_ledger = Ledger()
        demo_user_stream_monitor = Monitor()
        demo_risk_storage_ready = True
        demo_risk_reconciliation = {
            "complete": False,
            "active_state_complete": True,
            "manual_state_complete": True,
            "autonomous_state_complete": True,
            "autonomous_historical_breach_audit_complete": True,
            "manual_failures": [],
            "autonomous_failures": [],
            "account_state_mismatches": [],
        }
        def status(self):
            return {"state": "RUNNING"}

    monkeypatch.setenv("CONTROL_API_TOKEN", "cooldown-stream-test-token")
    operator_control.set_runtime(Runtime())
    app = FastAPI()
    app.include_router(operator_control.router)
    try:
        response = TestClient(app).post(
            "/api/control/risk/kill-switch/reset",
            headers={"X-Control-Token": "cooldown-stream-test-token"},
        )
        assert response.status_code == 409
        assert "private user stream is not connected" in response.json()["detail"]
    finally:
        operator_control.set_runtime(None)
