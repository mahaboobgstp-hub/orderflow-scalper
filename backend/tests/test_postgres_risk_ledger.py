import base64
import json

import httpx
import pytest

from app.execution.postgres_risk_ledger import PostgresRiskLedger, PostgresRiskLedgerError


def service_role_jwt():
    payload = base64.urlsafe_b64encode(json.dumps({"role": "service_role"}).encode()).decode().rstrip("=")
    return f"header.{payload}.signature"


def test_rejects_missing_or_non_server_credentials():
    with pytest.raises(PostgresRiskLedgerError, match="service-role"):
        PostgresRiskLedger(url="https://example.supabase.co", key="anon-key")
    with pytest.raises(PostgresRiskLedgerError, match="service-role"):
        PostgresRiskLedger(url="", key="sb_secret_test")


@pytest.mark.parametrize("credential", ["sb_secret_test_secret", service_role_jwt()])
def test_accepts_server_only_credentials(credential):
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[{
        "singleton_id": 1,
        "kill_switch_active": True,
        "kill_switch_reason": "SAFE_DEFAULT_UNINITIALIZED",
        "updated_ms": 0,
    }])))
    ledger = PostgresRiskLedger(url="https://example.supabase.co", key=credential, client=client)
    assert ledger.kill_switch_status()["active"] is True
    assert ledger.kill_switch_status()["reason"] == "SAFE_DEFAULT_UNINITIALIZED"
    client.close()


def test_atomic_reservation_uses_server_side_transactional_rpc():
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["payload"] = json.loads(request.content)
        return httpx.Response(200, json={
            "idempotency_key": "stage61-test",
            "client_order_id": "stage61-client",
            "status": "RESERVED",
            "notional": 1000.0,
        })

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key="sb_secret_test_secret",
        client=client,
    )
    result = ledger.reserve_entry(
        idempotency_key="stage61-test",
        client_order_id="stage61-client",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95000,
        leverage=1,
        equity=12000,
    )
    assert result["status"] == "RESERVED"
    assert seen["path"].endswith("/rpc/execution_risk_reserve_entry")
    assert seen["payload"]["p_payload"]["idempotency_key"] == "stage61-test"
    assert seen["payload"]["p_payload"]["max_total_exposure_pct"] == 25.0
    client.close()


def test_lifecycle_transitions_use_single_transactional_rpc():
    calls = []

    def handler(request):
        calls.append((request.url.path, json.loads(request.content)))
        return httpx.Response(200, json={"status": "OPEN", "idempotency_key": "position-1"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key="sb_secret_test_secret",
        client=client,
    )
    ledger.record_fill(
        "position-1",
        fill_id="fill-1",
        quantity=0.01,
        notional=1000,
        order_id="exchange-1",
    )
    assert calls[0][0].endswith("/rpc/execution_risk_transition")
    assert calls[0][1]["p_payload"]["action"] == "record_fill"
    assert calls[0][1]["p_payload"]["fill_id"] == "fill-1"
    client.close()


def test_database_http_failure_is_fail_closed():
    def handler(_request):
        return httpx.Response(503, text="database unavailable")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key="sb_secret_test_secret",
        client=client,
    )
    with pytest.raises(PostgresRiskLedgerError, match="rejected the request"):
        ledger.kill_switch_status()
    client.close()
