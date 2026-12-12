import httpx

from app.execution.postgres_risk_ledger import PostgresRiskLedger


SERVICE_ROLE_JWT = "eyJhbGciOiJub25lIn0.eyJyb2xlIjoic2VydmljZV9yb2xlIn0.sig"


def test_postgres_risk_ledger_accepts_explicit_environment_schema(monkeypatch):
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "public")
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[])))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key=SERVICE_ROLE_JWT,
        schema="live_execution",
        client=client,
    )
    try:
        assert ledger.schema == "live_execution"
        assert ledger._headers["Accept-Profile"] == "live_execution"
        assert ledger._headers["Content-Profile"] == "live_execution"
    finally:
        ledger.close()
        client.close()


def test_postgres_risk_ledger_default_schema_remains_unchanged(monkeypatch):
    monkeypatch.setenv("SUPABASE_DB_SCHEMA", "stage2_test")
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[])))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key=SERVICE_ROLE_JWT,
        client=client,
    )
    try:
        assert ledger.schema == "stage2_test"
        assert ledger._headers["Accept-Profile"] == "stage2_test"
        assert ledger._headers["Content-Profile"] == "stage2_test"
    finally:
        ledger.close()
        client.close()


def test_postgres_risk_ledger_rejects_invalid_explicit_schema():
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[])))
    try:
        try:
            PostgresRiskLedger(
                url="https://example.supabase.co",
                key=SERVICE_ROLE_JWT,
                schema="live-execution;drop schema public",
                client=client,
            )
        except Exception as exc:
            assert "simple PostgreSQL schema identifier" in str(exc)
        else:
            raise AssertionError("Invalid schema name was accepted")
    finally:
        client.close()
