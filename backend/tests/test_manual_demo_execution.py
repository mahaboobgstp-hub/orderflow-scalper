import pytest
from fastapi.testclient import TestClient


def test_manual_demo_route_requires_control_auth():
    from app.main import app

    with TestClient(app) as client:
        response = client.post("/api/demo/manual-execution", json={
            "symbol": "ETHUSDT", "side": "BUY", "quantity": 0.01,
            "order_type": "MARKET", "stop_loss_price": 1900,
            "take_profit_price": 2100, "leverage": 1,
            "confirm_demo_only": True,
        })
        assert response.status_code in (401, 503)


def test_manual_demo_route_requires_explicit_demo_confirmation(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "manual-demo-test-token")
    from app.main import app

    with TestClient(app) as client:
        response = client.post("/api/demo/manual-execution",
            headers={"X-Control-Token": "manual-demo-test-token"},
            json={
                "symbol": "ETHUSDT", "side": "BUY", "quantity": 0.01,
                "order_type": "MARKET", "stop_loss_price": 1900,
                "take_profit_price": 2100, "leverage": 1,
                "confirm_demo_only": False,
            })
        assert response.status_code == 422
        assert "Demo confirmation" in response.json()["detail"]


def test_manual_demo_route_rejects_limit_until_protected_limit_lifecycle_exists(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "manual-demo-test-token")
    from app.main import app

    with TestClient(app) as client:
        response = client.post("/api/demo/manual-execution",
            headers={"X-Control-Token": "manual-demo-test-token"},
            json={
                "symbol": "ETHUSDT", "side": "BUY", "quantity": 0.01,
                "order_type": "LIMIT", "stop_loss_price": 1900,
                "take_profit_price": 2100, "leverage": 1,
                "confirm_demo_only": True,
            })
        assert response.status_code == 422
        assert "Only MARKET" in response.json()["detail"]
