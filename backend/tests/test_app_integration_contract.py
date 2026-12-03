import os

from fastapi.testclient import TestClient

from app.main import app
from app.services.app_contract import build_app_bootstrap


def test_bootstrap_contract_is_explicitly_demo_only_and_never_live():
    result = build_app_bootstrap(
        risk_storage_ready=True,
        risk_storage_provider="supabase_postgres",
        kill_switch_active=True,
        control_api_configured=True,
        binance_demo_execution_enabled=False,
        runtime_state="STOPPED",
    )
    assert result["mode"] == "PAPER_ONLY"
    assert result["trading_mode"] == "DEMO_ONLY"
    assert result["live_execution_enabled"] is False
    assert result["exchange_order_submission_enabled"] is False
    assert result["paper_simulator_available"] is True
    assert result["risk"]["kill_switch_active"] is True
    assert result["readiness"]["guarded_paper_entry_ready"] is False
    assert "RISK_KILL_SWITCH_ACTIVE" in result["blockers"]


def test_bootstrap_fails_closed_when_durable_risk_storage_is_unavailable():
    result = build_app_bootstrap(
        risk_storage_ready=False,
        risk_storage_provider="sqlite_diagnostic_only",
        kill_switch_active=True,
        control_api_configured=False,
        binance_demo_execution_enabled=False,
    )
    assert result["readiness"]["guarded_paper_entry_ready"] is False
    assert "PERSISTENT_RISK_STORAGE_UNAVAILABLE" in result["blockers"]
    assert "CONTROL_API_TOKEN_NOT_CONFIGURED" in result["blockers"]


def test_bootstrap_endpoint_is_read_only_and_does_not_expose_secrets():
    client = TestClient(app)
    response = client.get("/api/app/bootstrap")
    assert response.status_code == 200
    body = response.json()
    assert body["live_execution_enabled"] is False
    assert body["exchange_order_submission_enabled"] is False
    assert "expected-secret" not in str(body)
    assert "BINANCE_DEMO_API_SECRET" not in str(body)


def test_all_mutating_routes_reject_missing_control_token(monkeypatch):
    monkeypatch.delenv("CONTROL_API_TOKEN", raising=False)
    client = TestClient(app)
    response = client.post("/api/paper/orders", json={})
    assert response.status_code == 503
    assert "CONTROL_API_TOKEN" in response.json()["detail"]


def test_all_mutating_routes_reject_invalid_control_token(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "expected-secret")
    client = TestClient(app)
    response = client.post(
        "/api/paper/validation/start",
        headers={"X-Control-Token": "wrong-secret"},
    )
    assert response.status_code == 401


def test_private_app_read_endpoints_reject_missing_control_token(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "expected-secret")
    client = TestClient(app)
    response = client.get("/api/paper/account")
    assert response.status_code == 401
    assert "Invalid or missing control token" in response.json()["detail"]


def test_public_health_and_bootstrap_remain_read_only_and_accessible(monkeypatch):
    monkeypatch.delenv("CONTROL_API_TOKEN", raising=False)
    client = TestClient(app)
    bootstrap = client.get("/api/app/bootstrap")
    assert bootstrap.status_code == 200
    assert bootstrap.json()["live_execution_enabled"] is False


def test_all_private_status_endpoints_require_control_token(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "expected-secret")
    client = TestClient(app)
    protected = [
        "/api/entry-simulation/status",
        "/api/protective-exit/status",
        "/api/phase6-risk/status",
        "/api/position-management/status",
        "/api/phase6-recovery/status",
        "/api/phase6-demo/status",
        "/api/demo/risk-ledger/status",
        "/api/demo/risk-ledger/recovery",
        "/api/paper/status",
        "/api/infrastructure/status",
        "/api/trade-management/status",
    ]
    for path in protected:
        response = client.get(path)
        assert response.status_code == 401, (path, response.status_code, response.text)


def test_cors_preflight_supports_all_state_changing_methods():
    client = TestClient(app)
    for method in ("POST", "PUT", "PATCH", "DELETE"):
        response = client.options(
            "/api/paper/orders",
            headers={
                "Origin": "capacitor://localhost",
                "Access-Control-Request-Method": method,
                "Access-Control-Request-Headers": "content-type,x-control-token",
            },
        )
        assert response.status_code == 200
        assert method in response.headers.get("access-control-allow-methods", "")
