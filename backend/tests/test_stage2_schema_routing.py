import httpx
import pytest

from app.database.supabase_client import SupabaseDatabase
from app.execution.postgres_risk_ledger import PostgresRiskLedger, PostgresRiskLedgerError


def test_supabase_database_builds_schema_scoped_rest_client(monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "sb_secret_test_only")
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "stage2_test")
    db = SupabaseDatabase()
    client = db._new_client()
    try:
        assert client.headers["Accept-Profile"] == "stage2_test"
        assert client.headers["Content-Profile"] == "stage2_test"
    finally:
        import asyncio
        asyncio.run(client.aclose())

def test_postgres_risk_ledger_routes_rpc_and_table_requests_to_configured_schema(monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "sb_secret_test_only")
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "stage2_test")
    captured = []

    def handler(request):
        captured.append(request)
        return httpx.Response(200, json=[] if request.method == "GET" else {"ok": True})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(client=client)
    ledger._request("GET", "execution_risk_control_state", params={"select": "*"})
    ledger._rpc("execution_risk_transition", {"action": "test"})

    assert captured[0].headers["accept-profile"] == "stage2_test"
    assert captured[1].headers["content-profile"] == "stage2_test"
    client.close()


@pytest.mark.parametrize("schema", ["", "bad-name", "1starts_with_digit", "two words"])
def test_invalid_schema_name_fails_closed(monkeypatch, schema):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "sb_secret_test_only")
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", schema)

    with pytest.raises((ValueError, PostgresRiskLedgerError)):
        SupabaseDatabase()


@pytest.mark.asyncio
async def test_supabase_database_real_requests_carry_schema_profiles(monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "sb_secret_test_only")
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "stage2_test")
    captured = []

    def handler(request):
        captured.append(request)
        return httpx.Response(200, json=[])

    db = SupabaseDatabase()
    db.client = httpx.AsyncClient(
        base_url="https://example.supabase.co/rest/v1/",
        transport=httpx.MockTransport(handler),
        headers=db._new_client().headers,
    )
    try:
        await db._request("GET", "engine_state", params={"select": "id"})
        await db._request("POST", "system_logs", payload={"level": "INFO", "message": "probe"})
        assert [r.headers["accept-profile"] for r in captured] == ["stage2_test", "stage2_test"]
        assert [r.headers["content-profile"] for r in captured] == ["stage2_test", "stage2_test"]
        assert captured[0].url.path.endswith("/engine_state")
        assert captured[1].url.path.endswith("/system_logs")
    finally:
        await db.client.aclose()


def test_simulated_position_rest_operations_use_stage2_schema(monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "sb_secret_test_only")
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "stage2_test")
    captured = []

    def handler(request):
        captured.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(204)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(client=client)
    try:
        assert ledger.load_simulated_positions() == []
        ledger.save_simulated_position({
            "position_id": "stage2-isolation-probe",
            "symbol": "BTCUSDT",
            "status": "OPEN_SIMULATED",
            "mode": "PAPER_ONLY",
        })
        assert len(captured) == 2
        assert all(r.headers["accept-profile"] == "stage2_test" for r in captured)
        assert all(r.headers["content-profile"] == "stage2_test" for r in captured)
        assert all(r.url.path.endswith("/phase6_simulated_positions") for r in captured)
        assert captured[0].method == "GET"
        assert captured[1].method == "POST"
    finally:
        client.close()


def test_postgres_ledger_all_core_reads_and_rpc_use_configured_schema(monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "sb_secret_test_only")
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "stage2_test")
    captured = []

    def handler(request):
        captured.append(request)
        if request.url.path.endswith("/rpc/execution_risk_transition"):
            return httpx.Response(200, json={"ok": True})
        if request.url.path.endswith("/execution_risk_control_state"):
            return httpx.Response(200, json=[{
                "singleton_id": 1, "kill_switch_active": True,
                "kill_switch_reason": "STAGE2_TEST_SAFE_DEFAULT", "updated_ms": 1,
            }])
        # All other GET endpoints in this test represent empty isolated datasets.
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=[])

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(client=client)
    try:
        assert ledger.kill_switch_status()["active"] is True
        assert ledger.get_open_positions() == []
        assert ledger.list_historical_risk_breaches() == []
        assert ledger.list_historical_breach_resolutions() == []
        assert ledger.protection_status("stage2-probe")["ok"] is True
        assert len(captured) == 5
        assert all(r.headers["accept-profile"] == "stage2_test" for r in captured)
        assert all(r.headers["content-profile"] == "stage2_test" for r in captured)
        assert all("/rest/v1/" in r.url.path for r in captured)
        assert captured[-1].url.path.endswith("/rpc/execution_risk_transition")
    finally:
        client.close()


def test_simulated_position_compare_and_swap_update_is_schema_scoped(monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "sb_secret_test_only")
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "stage2_test")
    captured = []

    def handler(request):
        captured.append(request)
        return httpx.Response(200, json=[{"position_id": "p1"}])

    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(client=client)
    try:
        assert ledger.save_simulated_position({
            "position_id": "p1", "symbol": "BTCUSDT",
            "status": "OPEN_SIMULATED", "updated_at_ms": 20,
        }, expected_updated_ms=10) is True
        request = captured[0]
        assert request.method == "PATCH"
        assert request.url.path.endswith("/phase6_simulated_positions")
        assert request.url.params["updated_ms"] == "eq.10"
        assert request.headers["accept-profile"] == "stage2_test"
        assert request.headers["content-profile"] == "stage2_test"
    finally:
        client.close()
