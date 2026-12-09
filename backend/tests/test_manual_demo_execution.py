import pytest
from fastapi.testclient import TestClient


def _valid_manual_demo_payload(**overrides):
    payload = {
        "symbol": "ETHUSDT",
        "side": "BUY",
        "amount_usdt": 10,
        "order_type": "MARKET",
        "stop_loss_pct": 1,
        "take_profit_pct": 2,
        "leverage": 1,
        "confirm_demo_only": True,
    }
    payload.update(overrides)
    return payload


def test_manual_demo_route_requires_control_auth():
    from app.main import app

    with TestClient(app) as client:
        response = client.post(
            "/api/demo/manual-execution",
            json=_valid_manual_demo_payload(),
        )
        assert response.status_code in (401, 503)


def test_manual_demo_flag_is_independent_from_autonomous_execution_flag(monkeypatch):
    from dataclasses import replace
    import app.main as main_module

    monkeypatch.setenv("CONTROL_API_TOKEN", "manual-demo-test-token")
    monkeypatch.setattr(
        main_module,
        "settings",
        replace(main_module.settings, execution_enabled=False, manual_demo_execution_enabled=False),
    )
    with TestClient(main_module.app) as client:
        response = client.post(
            "/api/demo/manual-execution",
            headers={"X-Control-Token": "manual-demo-test-token"},
            json=_valid_manual_demo_payload(),
        )
        assert response.status_code == 423
        assert "Manual Demo execution feature flag" in response.json()["detail"]


def test_manual_demo_can_be_enabled_without_enabling_autonomous_execution(monkeypatch):
    from dataclasses import replace
    import app.main as main_module

    monkeypatch.setenv("CONTROL_API_TOKEN", "manual-demo-test-token")
    monkeypatch.setattr(
        main_module,
        "settings",
        replace(main_module.settings, execution_enabled=False, manual_demo_execution_enabled=True),
    )
    with TestClient(main_module.app) as client:
        main_module.app.state.demo_risk_storage_ready = False
        response = client.post(
            "/api/demo/manual-execution",
            headers={"X-Control-Token": "manual-demo-test-token"},
            json=_valid_manual_demo_payload(),
        )
        assert response.status_code == 423
        assert "PostgreSQL per-order risk ledger" in response.json()["detail"]


def test_manual_demo_route_requires_explicit_demo_confirmation(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "manual-demo-test-token")
    from app.main import app

    with TestClient(app) as client:
        response = client.post(
            "/api/demo/manual-execution",
            headers={"X-Control-Token": "manual-demo-test-token"},
            json=_valid_manual_demo_payload(confirm_demo_only=False),
        )
        assert response.status_code == 422
        assert "Demo confirmation" in response.json()["detail"]


def test_manual_demo_route_rejects_limit_until_protected_limit_lifecycle_exists(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "manual-demo-test-token")
    from app.main import app

    with TestClient(app) as client:
        response = client.post(
            "/api/demo/manual-execution",
            headers={"X-Control-Token": "manual-demo-test-token"},
            json=_valid_manual_demo_payload(order_type="LIMIT"),
        )
        assert response.status_code == 422
        assert "Only MARKET" in response.json()["detail"]
