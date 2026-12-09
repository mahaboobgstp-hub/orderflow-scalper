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


@pytest.mark.asyncio
async def test_manual_demo_execution_ignores_autonomous_kill_switch_and_account_reconciliation(monkeypatch):
    from dataclasses import replace
    from types import SimpleNamespace
    import app.main as main_module

    class FakeClient:
        base_url = "https://demo-fapi.binance.com"

        async def get_book_ticker(self, symbol):
            return {"askPrice": "100", "bidPrice": "99.99"}

        async def get_account(self):
            return {"totalWalletBalance": "10000", "availableBalance": "10000"}

        async def get_leverage_bracket_for_notional(self, symbol, notional):
            return {"max_leverage": 20}

    class FakeLedger:
        def kill_switch_status(self):
            raise AssertionError("Manual execution must not consult the autonomous global kill switch")

    class FakeRiskEngine:
        def calculate(self, *args, **kwargs):
            return {
                "status": "SIZED",
                "sizing": {"quantity": 0.1, "stop_loss_price": 99.0},
            }

    class FakeService:
        client = FakeClient()

        async def get_symbol_filters(self, symbol):
            return {"price_tick": 0.01}

        async def execute_protected_demo_order(self, **kwargs):
            assert kwargs["execution_mode"] == "MANUAL_DEMO"
            return {
                "status": "PROTECTED",
                "protection": {"protected": True},
            }

    async def fake_audit(**kwargs):
        return True

    monkeypatch.setattr(main_module, "control_auth", lambda token: None)
    monkeypatch.setattr(
        main_module,
        "settings",
        replace(main_module.settings, manual_demo_execution_enabled=True),
    )
    monkeypatch.setattr(main_module, "operator_control_state", {"config": {}})
    monkeypatch.setattr(main_module, "operator_control_module", SimpleNamespace(config_version="test"))
    monkeypatch.setattr(main_module, "repository", SimpleNamespace(demo_trade_audit=fake_audit))
    monkeypatch.setattr(main_module.app.state, "demo_risk_storage_ready", True, raising=False)
    monkeypatch.setattr(main_module.app.state, "demo_risk_storage_provider", "supabase_postgres", raising=False)
    monkeypatch.setattr(main_module.app.state, "demo_order_service", FakeService(), raising=False)
    monkeypatch.setattr(main_module.app.state, "phase6_risk_engine", FakeRiskEngine(), raising=False)
    monkeypatch.setattr(main_module.app.state, "demo_risk_ledger", FakeLedger(), raising=False)
    monkeypatch.setattr(
        main_module.app.state,
        "demo_risk_reconciliation",
        {"attempted": True, "complete": False, "failures": ["AUTONOMOUS_RECONCILIATION_PENDING"]},
        raising=False,
    )

    request = main_module.ManualDemoExecutionRequest(**_valid_manual_demo_payload())
    result = await main_module.manual_demo_execution(request, "manual-demo-test-token")

    assert result["status"] == "PROTECTED"
    assert result["protection_verified"] is True
    assert result["live_execution_enabled"] is False
