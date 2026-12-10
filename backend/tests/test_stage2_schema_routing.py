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
