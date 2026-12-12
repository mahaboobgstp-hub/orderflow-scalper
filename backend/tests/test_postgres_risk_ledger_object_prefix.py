import httpx

from app.execution.postgres_risk_ledger import PostgresRiskLedger


SERVICE_ROLE_JWT = "eyJhbGciOiJub25lIn0.eyJyb2xlIjoic2VydmljZV9yb2xlIn0.sig"


def build_ledger(handler, **kwargs):
    client = httpx.Client(transport=httpx.MockTransport(handler))
    ledger = PostgresRiskLedger(
        url="https://example.supabase.co",
        key=SERVICE_ROLE_JWT,
        client=client,
        **kwargs,
    )
    return ledger, client


def test_live_object_prefix_routes_reads_and_rpc_without_changing_schema():
    seen = []

    def handler(request):
        seen.append((request.url.path, request.headers.get("Accept-Profile")))
        return httpx.Response(200, json=[])

    ledger, client = build_ledger(handler, schema="public", object_prefix="live_")
    try:
        ledger._request("GET", "execution_risk_reservations", params={"select": "*"})
        ledger._request("POST", "rpc/execution_risk_transition", payload={"p_payload": {}})
        assert seen == [
            ("/rest/v1/live_execution_risk_reservations", "public"),
            ("/rest/v1/rpc/live_execution_risk_transition", "public"),
        ]
    finally:
        ledger.close()
        client.close()


def test_default_demo_ledger_paths_remain_unprefixed():
    seen = []

    def handler(request):
        seen.append(request.url.path)
        return httpx.Response(200, json=[])

    ledger, client = build_ledger(handler, schema="stage2_test")
    try:
        ledger._request("GET", "execution_risk_control_state", params={"select": "*"})
        ledger._request("POST", "rpc/execution_risk_transition", payload={"p_payload": {}})
        assert seen == [
            "/rest/v1/execution_risk_control_state",
            "/rest/v1/rpc/execution_risk_transition",
        ]
    finally:
        ledger.close()
        client.close()


def test_invalid_object_prefix_is_rejected():
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[])))
    try:
        try:
            PostgresRiskLedger(
                url="https://example.supabase.co",
                key=SERVICE_ROLE_JWT,
                object_prefix="live_;drop_",
                client=client,
            )
        except Exception as exc:
            assert "safe lowercase SQL identifier prefix" in str(exc)
        else:
            raise AssertionError("Unsafe object prefix was accepted")
    finally:
        client.close()
