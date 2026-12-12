import base64
import json

import httpx

from app.execution.postgres_risk_ledger import PostgresRiskLedger


def _service_role_jwt():
    payload = base64.urlsafe_b64encode(json.dumps({"role": "service_role"}).encode()).decode().rstrip("=")
    return f"header.{payload}.signature"


def test_operator_toggle_rpc_persists_enabled_flag_and_returns_state():
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["payload"] = json.loads(request.content)
        return httpx.Response(200, json={
            "enabled": False, "active": False, "reason": None,
            "cooldown_started_ms": None, "cooldown_until_ms": None,
        })

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co", key="sb_secret_test_secret", client=client
    )
    result = ledger.set_kill_switch_enabled(False, now_ms=1234)
    assert seen["path"].endswith("/rpc/execution_risk_set_kill_switch_enabled")
    assert seen["payload"]["p_payload"] == {"enabled": False, "now_ms": 1234}
    assert result["enabled"] is False and result["active"] is False
    client.close()


def test_disabled_master_switch_reports_effective_kill_switch_clear():
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[{
        "singleton_id": 1,
        "kill_switch_enabled": False,
        # A stale/legacy active bit must never be exposed as an effective halt.
        "kill_switch_active": True,
        "kill_switch_reason": "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED",
        "cooldown_started_ms": 1000,
        "cooldown_until_ms": 7201000,
        "updated_ms": 2000,
    }])))
    ledger = PostgresRiskLedger(url="https://example.supabase.co", key="sb_secret_test_secret", client=client)
    status = ledger.kill_switch_status()
    assert status["enabled"] is False
    assert status["active"] is False
    assert status["reason"] is None
    assert status["cooldown_until_ms"] is None
    client.close()
