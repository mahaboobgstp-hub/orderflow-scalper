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
