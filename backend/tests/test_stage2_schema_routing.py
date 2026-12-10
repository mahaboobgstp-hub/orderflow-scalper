import httpx
import pytest

from app.database.supabase_client import SupabaseDatabase
from app.execution.postgres_risk_ledger import PostgresRiskLedger, PostgresRiskLedgerError


def test_supabase_database_routes_rest_requests_to_configured_schema(monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "sb_secret_test_only")
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "stage2_test")
    db = SupabaseDatabase()
    captured = []

    async def handler(request):
        captured.append(request)
        return httpx.Response(200, json=[])

    async def run():
        db.client = httpx.AsyncClient(
            base_url="https://example.supabase.co/rest/v1/",
            transport=httpx.MockTransport(handler),
            headers={
                "apikey": db.key,
                "Accept-Profile": db.schema,
                "Content-Profile": db.schema,
            },
        )
        await db.select("engine_state")
        await db.insert("engine_heartbeat", {"status": "test"})
        await db.close()

    import asyncio
    asyncio.run(run())

    assert captured[0].headers["accept-profile"] == "stage2_test"
    assert captured[1].headers["content-profile"] == "stage2_test"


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
