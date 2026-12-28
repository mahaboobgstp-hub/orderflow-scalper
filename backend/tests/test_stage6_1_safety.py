import sqlite3
import pytest
from fastapi.testclient import TestClient

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.order_service import DemoOrderService, OrderRejected


@pytest.mark.parametrize("url", [
    "http://demo-fapi.binance.com",
    "https://fapi.binance.com",
    "https://demo-fapi.binance.com.evil.test",
    "https://user:pass@demo-fapi.binance.com",
    "https://demo-fapi.binance.com:8443",
    "https://demo-fapi.binance.com/path?query=1",
    "https://demo-fapi.binance.com/#fragment",
])
def test_rejects_unsafe_demo_base_urls(url):
    with pytest.raises(BinanceDemoError):
        BinanceDemoClient(base_url=url)


def test_accepts_exact_demo_host():
    client = BinanceDemoClient(base_url="https://demo-fapi.binance.com/")
    assert client.base_url == "https://demo-fapi.binance.com"


@pytest.mark.asyncio
async def test_execution_is_locked_even_when_flag_enabled():
    service = DemoOrderService()
    with pytest.raises(OrderRejected, match="safety-locked"):
        await service.place_market_order(symbol="BTCUSDT", side="BUY", quantity=0.001)


@pytest.mark.parametrize("method,path,payload", [
    ("get", "/api/demo/account", None),
    ("post", "/api/demo/orders", {"symbol": "BTCUSDT", "side": "BUY", "quantity": 0.001}),
])
def test_demo_routes_require_control_auth(method, path, payload):
    from app.main import app

    with TestClient(app) as client:
        if method == "post":
            response = client.post(path, json=payload)
        else:
            response = client.get(path)
        assert response.status_code in (401, 503)


def test_persistent_demo_risk_ledger_api_is_authenticated_and_reset_guarded(monkeypatch, tmp_path):
    monkeypatch.setenv("CONTROL_API_TOKEN", "stage6-test-token")
    monkeypatch.setenv("ORDERFLOW_RISK_DB", str(tmp_path / "api-risk.sqlite3"))
    from app.main import app
    with TestClient(app) as client:
        unauthenticated = client.get("/api/demo/risk-ledger/status")
        assert unauthenticated.status_code in (401, 503)
        headers = {"X-Control-Token": "stage6-test-token"}
        status = client.get("/api/demo/risk-ledger/status", headers=headers)
        assert status.status_code == 200
        assert status.json()["kill_switch"]["active"] is True
        activated = client.post("/api/demo/risk-ledger/kill-switch", headers=headers, json={"active": True, "reason": "RESTART_RECONCILIATION_INCOMPLETE"})
        assert activated.status_code == 200
        reset_without_confirmation = client.post("/api/demo/risk-ledger/reset", headers=headers, json={"confirm_reset": False})
        assert reset_without_confirmation.status_code == 400
        app.state.demo_risk_reconciliation = {
            "complete": True,
            "historical_breach_audit_complete": True,
            "unresolved_historical_breach_count": 0,
        }
        reset = client.post("/api/demo/risk-ledger/reset", headers=headers, json={"confirm_reset": True})
        assert reset.status_code == 200
        assert reset.json()["execution_still_locked"] is True
        assert client.get("/api/demo/risk-ledger/status", headers=headers).json()["kill_switch"]["active"] is False


def test_retired_global_reconciliation_endpoints_return_gone(monkeypatch, tmp_path):
    monkeypatch.setenv("CONTROL_API_TOKEN", "stage6-test-token")
    monkeypatch.setenv("ORDERFLOW_RISK_DB", str(tmp_path / "retired-reconciliation.sqlite3"))
    from app.main import app
    with TestClient(app) as client:
        headers = {"X-Control-Token": "stage6-test-token"}
        retired = client.post("/api/phase6-recovery/reconcile", headers=headers)
        assert retired.status_code == 410
        assert "GLOBAL_RECONCILIATION_RETIRED" in retired.json()["detail"]
        retired_ledger = client.post("/api/demo/risk-ledger/reconcile", headers=headers)
        assert retired_ledger.status_code == 410
        assert "GLOBAL_RECONCILIATION_RETIRED" in retired_ledger.json()["detail"]
        status = client.get("/api/phase6-recovery/status")
        assert status.json()["global_reconciliation"]["status"] == "RETIRED"


def test_demo_order_route_stays_locked_after_guard_reset(monkeypatch, tmp_path):
    monkeypatch.setenv("CONTROL_API_TOKEN", "stage6-test-token")
    monkeypatch.setenv("ORDERFLOW_RISK_DB", str(tmp_path / "order-lock-risk.sqlite3"))
    from app.main import app
    with TestClient(app) as client:
        headers = {"X-Control-Token": "stage6-test-token"}
        # Even when the durable guard is reset and the existing paper halt is off,
        # the demo order service remains locked until the Stage 6.1 gate is passed.
        app.state.risk_management_engine.set_kill_switch(False)
        app.state.demo_risk_ledger.set_kill_switch(False, "TEST_RESET")
        response = client.post("/api/demo/orders", headers=headers, json={"symbol": "BTCUSDT", "side": "BUY", "quantity": 0.001})
        assert response.status_code == 423
        assert "durable postgres risk-ledger adapter is not active" in response.json()["detail"].lower()


def test_demo_order_route_fails_closed_when_durable_ledger_unavailable(monkeypatch, tmp_path):
    monkeypatch.setenv("CONTROL_API_TOKEN", "stage6-test-token")
    monkeypatch.setenv("ORDERFLOW_RISK_DB", str(tmp_path / "ledger-unavailable-risk.sqlite3"))
    from app.main import app
    with TestClient(app) as client:
        headers = {"X-Control-Token": "stage6-test-token"}
        app.state.risk_management_engine.set_kill_switch(False)
        app.state.demo_risk_ledger.set_kill_switch(False, "TEST_RESET")
        def unavailable():
            raise RuntimeError("ledger unavailable")
        monkeypatch.setattr(app.state.demo_risk_ledger, "kill_switch_status", unavailable)
        response = client.post("/api/demo/orders", headers=headers, json={"symbol": "BTCUSDT", "side": "BUY", "quantity": 0.001})
        assert response.status_code == 503
        assert "risk ledger unavailable" in response.json()["detail"].lower()


def test_demo_risk_reset_refuses_when_reservations_exist(monkeypatch, tmp_path):
    monkeypatch.setenv("CONTROL_API_TOKEN", "stage6-test-token")
    monkeypatch.setenv("ORDERFLOW_RISK_DB", str(tmp_path / "reset-block-risk.sqlite3"))
    from app.main import app
    from app.execution.risk_ledger import RiskLimits
    with TestClient(app) as client:
        headers = {"X-Control-Token": "stage6-test-token"}
        ledger = app.state.demo_risk_ledger
        ledger.set_kill_switch(False, "TEST_SETUP")
        ledger.reserve_entry(idempotency_key="reset-block", client_order_id="reset-block-order", symbol="ETHUSDT", side="BUY", quantity=0.01, entry_price=100000, stop_loss_price=95000, fee_rate=0.0, leverage=1, equity=10000, limits=RiskLimits())
        ledger.set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
        app.state.risk_management_engine.set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
        blocked = client.post("/api/demo/risk-ledger/reset", headers=headers, json={"confirm_reset": True})
        assert blocked.status_code == 409
        ledger.release_confirmed("reset-block", reason="confirmed test cancellation", exchange_status="CANCELED", client_order_id="reset-block-order", reconciliation_id="reset-block-cancel-confirmation")
        assert ledger.status()["active_reservations"] == 0


@pytest.mark.asyncio
async def test_demo_client_lookup_cancel_and_position_reconciliation(monkeypatch):
    client = BinanceDemoClient()
    calls = []
    async def fake_signed(method, path, params, **kwargs):
        calls.append((method, path, params))
        if path.endswith("/openOrders") or path.endswith("/openAlgoOrders") or path.endswith("/positionRisk"):
            return []
        return {"orderId": 123}
    monkeypatch.setattr(client, "_signed_request", fake_signed)
    assert await client.get_order(symbol="btcusdt", order_id=123) == {"orderId":123}
    assert await client.get_order(symbol="BTCUSDT", client_order_id="entry_abc") == {"orderId":123}
    assert await client.get_open_orders(symbol="BTCUSDT") == []
    assert await client.cancel_order(symbol="BTCUSDT", order_id=123) == {"orderId":123}
    assert await client.get_position_risk(symbol="BTCUSDT") == []
    assert calls[0] == ("GET", "/fapi/v1/order", {"symbol":"BTCUSDT","orderId":"123"})
    assert calls[1][2]["origClientOrderId"] == "entry_abc"
    assert calls[4][0] == "DELETE"
    assert calls[5][1] == "/fapi/v3/positionRisk"


@pytest.mark.asyncio
async def test_protective_orders_validate_position_side_and_one_way_mode(monkeypatch):
    client = BinanceDemoClient()
    calls = []
    async def fake_mode():
        return {"dualSidePosition":False}
    async def fake_signed(method, path, params):
        calls.append((method,path,params))
        return {"algoId":99,"clientAlgoId":params["clientAlgoId"],"algoStatus":"NEW","orderType":params["type"],"triggerPrice":params["triggerPrice"]}
    monkeypatch.setattr(client, "get_position_mode", fake_mode)
    monkeypatch.setattr(client, "_signed_request", fake_signed)
    async def fake_normalize(*, symbol, side, order_type, stop_price):
        return str(stop_price)
    async def fake_mark(symbol):
        return 100000.0
    monkeypatch.setattr(client, "normalize_protective_trigger", fake_normalize)
    monkeypatch.setattr(client, "get_mark_price", fake_mark)
    stop = await client.place_stop_loss(symbol="BTCUSDT", side="SELL", position_side="LONG", entry_price=100000, stop_price=95000, client_order_id="stop_001")
    take = await client.place_take_profit(symbol="BTCUSDT", side="SELL", position_side="LONG", entry_price=100000, stop_price=105000, client_order_id="tp_001")
    assert stop["status"] == take["status"] == "NEW"
    assert calls[0][2]["type"] == "STOP_MARKET"
    assert calls[0][1] == calls[1][1] == "/fapi/v1/algoOrder"
    assert calls[0][2]["algoType"] == "CONDITIONAL"
    assert float(calls[0][2]["triggerPrice"]) == 95000
    assert calls[0][2]["closePosition"] == "true"
    assert calls[0][2]["workingType"] == "MARK_PRICE"
    assert calls[1][2]["type"] == "TAKE_PROFIT_MARKET"
    assert calls[1][2]["clientAlgoId"] == "tp_001"


@pytest.mark.asyncio
async def test_market_close_uses_exact_quantity_and_reduce_only(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def one_way():
        return {"dualSidePosition": False}

    async def fake_signed(method, path, params):
        calls.append((method, path, params))
        return {"orderId": 901, "status": "FILLED", "executedQty": "0.001"}

    monkeypatch.setattr(client, "get_position_mode", one_way)
    monkeypatch.setattr(client, "_signed_request", fake_signed)

    result = await client.close_position_market_order(
        symbol="BTCUSDT",
        position_side="LONG",
        side="SELL",
        quantity=0.001,
        client_order_id="close_smoke_001",
    )

    assert result["status"] == "FILLED"
    method, path, params = calls[0]
    assert method == "POST"
    assert path == "/fapi/v1/order"
    assert params["type"] == "MARKET"
    assert params["quantity"] == 0.001
    assert params["reduceOnly"] == "true"
    assert params["newOrderRespType"] == "RESULT"
    assert "closePosition" not in params


@pytest.mark.asyncio
async def test_market_close_rejects_wrong_side_invalid_quantity_and_hedge_mode(monkeypatch):
    client = BinanceDemoClient()

    async def one_way():
        return {"dualSidePosition": False}

    async def hedge():
        return {"dualSidePosition": True}

    monkeypatch.setattr(client, "get_position_mode", one_way)
    async def fake_normalize(*, symbol, side, order_type, stop_price):
        return str(stop_price)
    async def fake_mark(symbol):
        return 100000.0
    monkeypatch.setattr(client, "normalize_protective_trigger", fake_normalize)
    monkeypatch.setattr(client, "get_mark_price", fake_mark)
    with pytest.raises(BinanceDemoError, match="opposite"):
        await client.close_position_market_order(
            symbol="BTCUSDT", position_side="LONG", side="BUY",
            quantity=0.001, client_order_id="close_bad_side",
        )
    with pytest.raises(BinanceDemoError, match="positive and finite"):
        await client.close_position_market_order(
            symbol="BTCUSDT", position_side="LONG", side="SELL",
            quantity=float("inf"), client_order_id="close_bad_qty",
        )
    monkeypatch.setattr(client, "get_position_mode", hedge)
    with pytest.raises(BinanceDemoError, match="Hedge mode"):
        await client.close_position_market_order(
            symbol="BTCUSDT", position_side="LONG", side="SELL",
            quantity=0.001, client_order_id="close_hedge_mode",
        )


@pytest.mark.asyncio
async def test_protective_orders_reject_wrong_side_price_and_hedge_mode(monkeypatch):
    client = BinanceDemoClient()
    async def one_way():
        return {"dualSidePosition":False}
    async def hedge():
        return {"dualSidePosition":True}
    monkeypatch.setattr(client, "get_position_mode", one_way)
    async def fake_normalize(*, symbol, side, order_type, stop_price):
        return str(stop_price)
    async def fake_mark(symbol):
        return 100000.0
    monkeypatch.setattr(client, "normalize_protective_trigger", fake_normalize)
    monkeypatch.setattr(client, "get_mark_price", fake_mark)
    with pytest.raises(BinanceDemoError, match="opposite"):
        await client.place_stop_loss(symbol="BTCUSDT", side="BUY", position_side="LONG", entry_price=100000, stop_price=95000, client_order_id="bad_side")
    with pytest.raises(BinanceDemoError, match="below entry"):
        await client.place_stop_loss(symbol="BTCUSDT", side="SELL", position_side="LONG", entry_price=100000, stop_price=101000, client_order_id="bad_price")
    monkeypatch.setattr(client, "get_position_mode", hedge)
    with pytest.raises(BinanceDemoError, match="Hedge mode"):
        await client.place_stop_loss(symbol="BTCUSDT", side="SELL", position_side="LONG", entry_price=100000, stop_price=95000, client_order_id="hedge_reject")


@pytest.mark.asyncio
async def test_market_order_client_id_is_validated_and_sent(monkeypatch):
    client = BinanceDemoClient()
    calls = []
    async def fake_signed(method, path, params):
        calls.append((method,path,params))
        return {"orderId":1}
    monkeypatch.setattr(client, "_signed_request", fake_signed)
    await client.place_market_order(symbol="BTCUSDT", side="BUY", quantity=0.01, client_order_id="entry_001")
    assert calls[0][2]["newClientOrderId"] == "entry_001"
    with pytest.raises(BinanceDemoError, match="clientOrderId"):
        await client.place_market_order(symbol="BTCUSDT", side="BUY", quantity=0.01, client_order_id="invalid id with spaces")
    with pytest.raises(BinanceDemoError, match="symbol"):
        await client.place_market_order(symbol="BTCUSDT?bad", side="BUY", quantity=0.01)


@pytest.mark.asyncio
async def test_order_lookup_and_cancel_require_exactly_one_nonempty_identifier():
    client = BinanceDemoClient()
    with pytest.raises(BinanceDemoError, match="exactly one"):
        await client.get_order(symbol="BTCUSDT")
    with pytest.raises(BinanceDemoError, match="exactly one"):
        await client.get_order(symbol="BTCUSDT", order_id=1, client_order_id="entry_1")
    with pytest.raises(BinanceDemoError, match="non-empty"):
        await client.get_order(symbol="BTCUSDT", order_id=" ")
    with pytest.raises(BinanceDemoError, match="exactly one"):
        await client.cancel_order(symbol="BTCUSDT")
    with pytest.raises(BinanceDemoError, match="non-empty"):
        await client.cancel_order(symbol="BTCUSDT", order_id="")


@pytest.mark.asyncio
async def test_signed_demo_read_timeout_retries_safely_and_reports_endpoint(monkeypatch):
    import httpx
    import app.execution.binance_demo_client as module
    calls = []
    class FakeClient:
        async def __aenter__(self):
            return self
        async def __aexit__(self, exc_type, exc, tb):
            return False
        async def request(self, *args, **kwargs):
            calls.append(args)
            raise httpx.TimeoutException("test timeout")
    monkeypatch.setattr(module.httpx, "AsyncClient", lambda **kwargs: FakeClient())
    client = BinanceDemoClient()
    client.api_key = "test-key"
    client.api_secret = "test-secret"
    async def synced_time(*, force=False, timeout_seconds=3.0):
        return 0
    monkeypatch.setattr(client, "_sync_server_time", synced_time)
    with pytest.raises(BinanceDemoError, match="GET /fapi/v3/account timed out after 3 safe attempt"):
        await client.get_account()
    assert len(calls) == 3


@pytest.mark.asyncio
async def test_close_position_market_order_is_close_position_only(monkeypatch):
    client = BinanceDemoClient()
    calls = []
    async def one_way():
        return {"dualSidePosition":False}
    async def fake_signed(method,path,params,**kwargs):
        calls.append((method,path,params))
        return {"status":"FILLED"}
    monkeypatch.setattr(client, "get_position_mode", one_way)
    monkeypatch.setattr(client, "_signed_request", fake_signed)
    result = await client.close_position_market_order(symbol="BTCUSDT", position_side="LONG", side="SELL", quantity=0.001, client_order_id="close_long_1")
    assert result["status"] == "FILLED"
    assert calls[0][2]["type"] == "MARKET"
    assert calls[0][2]["quantity"] == 0.001
    assert calls[0][2]["reduceOnly"] == "true"
    assert calls[0][2]["newOrderRespType"] == "RESULT"
    assert "closePosition" not in calls[0][2]


@pytest.mark.asyncio
async def test_close_position_rejects_wrong_side_and_hedge_mode(monkeypatch):
    client = BinanceDemoClient()
    async def one_way():
        return {"dualSidePosition":False}
    async def hedge():
        return {"dualSidePosition":True}
    monkeypatch.setattr(client, "get_position_mode", one_way)
    with pytest.raises(BinanceDemoError, match="opposite"):
        await client.close_position_market_order(symbol="BTCUSDT", position_side="LONG", side="BUY", quantity=0.001, client_order_id="wrong_close")
    monkeypatch.setattr(client, "get_position_mode", hedge)
    with pytest.raises(BinanceDemoError, match="Hedge mode"):
        await client.close_position_market_order(symbol="BTCUSDT", position_side="SHORT", side="BUY", quantity=0.001, client_order_id="hedge_close")


def test_demo_order_service_reserves_risk_before_any_submission(tmp_path):
    from app.execution.risk_ledger import SQLiteRiskLedger
    ledger = SQLiteRiskLedger(str(tmp_path / "service-risk.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    service = DemoOrderService(risk_ledger=ledger)
    reservation = service.reserve_entry_risk(
        idempotency_key="service-reservation",
        client_order_id="service-client-1",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95100,
        leverage=1,
        equity=10000,
        fee_rate=0.0001,
    )
    assert reservation["status"] == "RESERVED"
    assert reservation["notional"] == pytest.approx(1000)
    assert reservation["risk_cash"] == pytest.approx(49.1951)
    assert ledger.status()["active_reservations"] == 1


def test_demo_order_service_risk_gate_rejects_when_kill_switch_active(tmp_path):
    from app.execution.risk_ledger import SQLiteRiskLedger
    ledger = SQLiteRiskLedger(str(tmp_path / "service-halt-risk.sqlite3"))
    service = DemoOrderService(risk_ledger=ledger)
    with pytest.raises(OrderRejected, match="KILL_SWITCH"):
        service.reserve_entry_risk(
            idempotency_key="service-blocked",
            client_order_id="service-client-block",
            symbol="BTCUSDT",
            side="BUY",
            quantity=0.01,
            entry_price=100000,
            stop_loss_price=95100,
            leverage=1,
            equity=10000,
            fee_rate=0.0001,
        )


def test_order_service_fails_closed_when_ledger_storage_errors():
    import sqlite3
    storage_error = sqlite3.OperationalError("disk unavailable")
    class BrokenLedger:
        def reserve_entry(self, **kwargs):
            raise storage_error
    service = DemoOrderService(risk_ledger=BrokenLedger())
    with pytest.raises(OrderRejected, match="Risk ledger unavailable"):
        service.reserve_entry_risk(
            idempotency_key="storage-error",
            client_order_id="storage-error-order",
            symbol="BTCUSDT",
            side="BUY",
            quantity=0.01,
            entry_price=100000,
            stop_loss_price=95100,
            leverage=1,
            equity=10000,
            fee_rate=0.0001,
        )


def test_app_wires_order_service_to_shared_persistent_risk_ledger(monkeypatch, tmp_path):
    monkeypatch.setenv("ORDERFLOW_RISK_DB", str(tmp_path / "shared-risk.sqlite3"))
    from app.main import app
    with TestClient(app):
        assert app.state.demo_order_service.risk_ledger is app.state.demo_risk_ledger


@pytest.mark.asyncio
async def test_demo_order_service_remains_hard_locked():
    service = DemoOrderService()
    with pytest.raises(OrderRejected, match="safety-locked"):
        await service.place_market_order(symbol="BTCUSDT", side="BUY", quantity=0.001)


def test_demo_order_service_wraps_full_risk_lifecycle(tmp_path):
    from app.execution.risk_ledger import SQLiteRiskLedger
    ledger = SQLiteRiskLedger(str(tmp_path / "service-lifecycle.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    service = DemoOrderService(risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="lifecycle",
        client_order_id="client-lifecycle",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95000,
        leverage=1,
        equity=10000,
        fee_rate=0,
    )
    service.mark_entry_submitted("lifecycle", "exchange-lifecycle", now_ms=1)
    fill = service.record_entry_fill("lifecycle", fill_id="fill-lifecycle", quantity=0.01, notional=1000, order_id="exchange-lifecycle", now_ms=2)
    assert fill["status"] == "OPEN"
    closed = service.close_position_confirmed("lifecycle", net_pnl=-25, now_ms=3)
    assert closed["status"] == "CLOSED"
    assert closed["risk_halt"] is False


def test_demo_order_service_reconciles_unknown_by_client_id_and_keeps_halt(tmp_path):
    from app.execution.risk_ledger import SQLiteRiskLedger
    ledger = SQLiteRiskLedger(str(tmp_path / "service-unknown.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    service = DemoOrderService(risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="unknown-service",
        client_order_id="client-unknown-service",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95000,
        leverage=1,
        equity=10000,
        fee_rate=0,
    )
    unknown = service.mark_entry_unknown("unknown-service", now_ms=1)
    assert unknown["status"] == "UNKNOWN"
    result = service.reconcile_entry_unknown(
        "unknown-service",
        reconciliation_id="service-reconcile",
        exchange_status="CANCELED",
        client_order_id="client-unknown-service",
        filled_quantity=0,
        filled_notional=0,
        now_ms=2,
    )
    assert result["status"] == "RELEASED"
    assert ledger.kill_switch_status()["active"] is True


def test_demo_order_service_protective_order_workflow(tmp_path):
    from app.execution.risk_ledger import SQLiteRiskLedger
    ledger = SQLiteRiskLedger(str(tmp_path / "service-protection.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    service = DemoOrderService(risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="service-protection",
        client_order_id="client-service-protection",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95000,
        leverage=1,
        equity=10000,
        fee_rate=0,
    )
    service.mark_entry_submitted("service-protection", "exchange-service-protection", now_ms=1)
    service.record_entry_fill("service-protection", fill_id="fill-service-protection", quantity=0.01, notional=1000, order_id="exchange-service-protection", now_ms=2)
    service.register_protection("service-protection", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="service-stop")
    service.register_protection("service-protection", role="TAKE_PROFIT", side="SELL", trigger_price=105000, client_order_id="service-tp")
    service.mark_protection_submitted("service-protection:STOP_LOSS", "service-stop-order")
    service.mark_protection_submitted("service-protection:TAKE_PROFIT", "service-tp-order")
    service.confirm_protection("service-protection:STOP_LOSS", exchange_order_id="service-stop-order", exchange_status="NEW", verified_values={"symbol":"BTCUSDT","side":"SELL","type":"STOP_MARKET","trigger_price":95}, position_quantity=0.001)
    service.confirm_protection("service-protection:TAKE_PROFIT", exchange_order_id="service-tp-order", exchange_status="NEW", verified_values={"symbol":"BTCUSDT","side":"SELL","type":"TAKE_PROFIT_MARKET","trigger_price":105}, position_quantity=0.001)
    assert service.protection_status("service-protection")["protected"] is True


def test_demo_order_service_reconciles_unknown_protection_by_client_id(tmp_path):
    from app.execution.risk_ledger import SQLiteRiskLedger
    ledger = SQLiteRiskLedger(str(tmp_path / "service-protection-recon.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    service = DemoOrderService(risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="service-protection-recon",
        client_order_id="client-protection-recon-entry",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95000,
        leverage=1,
        equity=10000,
        fee_rate=0,
    )
    service.mark_entry_submitted("service-protection-recon", "exchange-protection-recon", now_ms=1)
    service.record_entry_fill("service-protection-recon", fill_id="fill-protection-recon", quantity=0.01, notional=1000, order_id="exchange-protection-recon", now_ms=2)
    service.register_protection("service-protection-recon", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="client-stop-recon")
    service.mark_protection_unknown("service-protection-recon:STOP_LOSS", now_ms=3)
    result=service.reconcile_protection("service-protection-recon:STOP_LOSS", reconciliation_id="service-protection-recon-event", client_order_id="client-stop-recon", exchange_status="NEW", now_ms=4)
    assert result["status"]=="CONFIRMED"
    assert service.protection_status("service-protection-recon")["protected"] is False

def test_demo_risk_recovery_endpoint_is_authenticated_and_never_releases_reservations(monkeypatch, tmp_path):
    monkeypatch.setenv("CONTROL_API_TOKEN", "stage6-test-token")
    monkeypatch.setenv("ORDERFLOW_RISK_DB", str(tmp_path / "recovery-api.sqlite3"))
    from app.main import app
    from app.execution.risk_ledger import RiskLimits
    with TestClient(app) as client:
        ledger = app.state.demo_risk_ledger
        ledger.set_kill_switch(False, "TEST_SETUP")
        ledger.reserve_entry(
            idempotency_key="recovery-api",
            client_order_id="client-recovery-api",
            symbol="BTCUSDT",
            side="BUY",
            quantity=0.01,
            entry_price=100000,
            stop_loss_price=95000,
            fee_rate=0,
            leverage=1,
            equity=10000,
            limits=RiskLimits(),
        )
        assert client.get("/api/demo/risk-ledger/recovery").status_code in (401, 503)
        response = client.get(
            "/api/demo/risk-ledger/recovery",
            headers={"X-Control-Token": "stage6-test-token"},
        )
        assert response.status_code == 200
        payload = response.json()
        assert payload["requires_reconciliation"] is False
        assert payload["global_reconciliation"]["status"] == "RETIRED"
        assert payload["kill_switch_active"] is False
        assert ledger.get_reservation("recovery-api")["status"] == "RESERVED"
        assert ledger.kill_switch_status()["active"] is False



@pytest.mark.asyncio
async def test_connectivity_diagnostics_keep_live_auth_opt_in_and_read_only(monkeypatch):
    from app.services import binance_connectivity_diagnostics as diagnostics

    auth_calls = []
    public_calls = []
    websocket_calls = []

    async def public_probe(base, path, params=None):
        public_calls.append((base, path))
        if path.endswith("exchangeInfo"):
            return {"symbols": []}
        return {"price": "100000"}

    async def websocket_probe(url):
        websocket_calls.append(url)
        return {"status": "connected", "first_message_received": True}

    async def auth_probe(base, key_env, secret_env, auth_type_env, private_key_env):
        auth_calls.append((base, key_env, secret_env))
        return {"status": "connected", "auth_type": "hmac"}

    monkeypatch.setattr(diagnostics, "_public_probe", public_probe)
    monkeypatch.setattr(diagnostics, "_websocket_probe", websocket_probe)
    monkeypatch.setattr(diagnostics, "_auth_probe_for_env", auth_probe)

    report = await diagnostics.run_binance_diagnostics()

    assert report["demo"]["authenticated_read"]["status"] == "connected"
    assert report["live_authenticated"]["status"] == "disabled_by_configuration"
    assert len(auth_calls) == 1
    assert auth_calls[0][1] == "BINANCE_DEMO_API_KEY"
    assert auth_calls[0][0] == "https://demo-fapi.binance.com"
    assert report["demo"]["public_rest"]["status"] == "connected"
    assert report["live_public"]["status"] == "connected"
    assert "market_data_websocket" not in report["live_public"]
    assert {base for base, _ in public_calls} == {"https://demo-fapi.binance.com", "https://fapi.binance.com"}
    assert websocket_calls == ["wss://demo-fstream.binance.com/ws/btcusdt@depth@100ms"]
    assert report["order_placement_attempted"] is False
    assert report["live_trading_attempted"] is False


@pytest.mark.asyncio
async def test_protective_orders_use_binance_algo_service_after_migration(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def one_way():
        return {"dualSidePosition": False}

    async def signed(method, path, params, **kwargs):
        calls.append((method, path, dict(params)))
        if method == "POST" and path == "/fapi/v1/algoOrder":
            return {"algoId": 987, "clientAlgoId": params["clientAlgoId"], "algoStatus": "NEW", "orderType": params["type"], "triggerPrice": params["triggerPrice"]}
        raise AssertionError(f"Unexpected endpoint: {method} {path}")

    monkeypatch.setattr(client, "get_position_mode", one_way)
    monkeypatch.setattr(client, "_signed_request", signed)
    async def fake_normalize(*, symbol, side, order_type, stop_price):
        return str(stop_price)
    async def fake_mark(symbol):
        return 412.0
    monkeypatch.setattr(client, "normalize_protective_trigger", fake_normalize)
    monkeypatch.setattr(client, "get_mark_price", fake_mark)
    stop = await client.place_stop_loss(symbol="BNBUSDT", side="BUY", position_side="SHORT", entry_price=412, stop_price=417, client_order_id="protect_stop")
    take = await client.place_take_profit(symbol="BNBUSDT", side="BUY", position_side="SHORT", entry_price=412, stop_price=405, client_order_id="protect_take")
    assert stop["orderId"] == take["orderId"] == 987
    assert stop["status"] == take["status"] == "NEW"
    assert all(path == "/fapi/v1/algoOrder" for _, path, _ in calls)
    assert all(params["algoType"] == "CONDITIONAL" for _, _, params in calls)
    assert all("triggerPrice" in params and "stopPrice" not in params for _, _, params in calls)
    assert all(params["closePosition"] == "true" for _, _, params in calls)


def test_control_auth_check_is_authenticated_and_read_only(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "auth-check-test-token")
    from app.main import app
    with TestClient(app) as client:
        missing = client.get("/api/control/auth-check")
        assert missing.status_code == 401
        invalid = client.get("/api/control/auth-check", headers={"X-Control-Token": "wrong-token"})
        assert invalid.status_code == 401
        valid = client.get("/api/control/auth-check", headers={"X-Control-Token": "auth-check-test-token"})
        assert valid.status_code == 200
        assert valid.json()["authenticated"] is True
        assert valid.json()["mode"] == "BINANCE_FUTURES_DEMO_ONLY"


@pytest.mark.asyncio
async def test_binance_algo_order_is_independently_verified(monkeypatch):
    client = BinanceDemoClient()
    async def lookup(*, symbol, algo_id=None, client_algo_id=None):
        assert symbol == "BTCUSDT"
        assert str(algo_id) == "777"
        return {
            "orderId": "777", "symbol": "BTCUSDT", "side": "SELL",
            "type": "STOP_MARKET", "closePosition": True, "stopPrice": "95000",
            "status": "NEW",
        }
    monkeypatch.setattr(client, "get_algo_order", lookup)
    async def open_orders(*, symbol=None):
        return [{
            "orderId": "777", "symbol": "BTCUSDT", "side": "SELL",
            "type": "STOP_MARKET", "closePosition": True, "stopPrice": "95000", "status": "NEW",
        }]
    monkeypatch.setattr(client, "get_open_algo_orders", open_orders)
    verified = await client.verify_protective_algo_order(
        symbol="BTCUSDT", algo_id="777", expected_side="SELL",
        expected_type="STOP_MARKET", expected_trigger=95000,
    )
    assert verified["verified"] is True
    assert verified["verified_values"]["algo_id"] == "777"


@pytest.mark.asyncio
async def test_binance_algo_verification_falls_back_to_client_algo_id(monkeypatch):
    client = BinanceDemoClient()
    lookups = []

    async def lookup(*, symbol, algo_id=None, client_algo_id=None):
        lookups.append((algo_id, client_algo_id))
        if algo_id is not None:
            raise BinanceDemoError("Binance Demo API error for /fapi/v1/algoOrder (400)")
        return {
            "orderId": "987", "clientOrderId": "protect_take",
            "symbol": "ETHUSDT", "side": "SELL",
            "type": "TAKE_PROFIT_MARKET", "closePosition": True, "stopPrice": "1441.45",
            "status": "NEW",
        }

    monkeypatch.setattr(client, "get_algo_order", lookup)
    async def no_open_orders(*, symbol=None):
        return []
    monkeypatch.setattr(client, "get_open_algo_orders", no_open_orders)
    verified = await client.verify_protective_algo_order(
        symbol="ETHUSDT", algo_id="987", client_algo_id="protect_take",
        expected_side="SELL", expected_type="TAKE_PROFIT_MARKET",
        expected_trigger=1441.45,
    )
    assert verified["verified"] is True
    assert lookups == [(None, "protect_take")]


@pytest.mark.asyncio
async def test_binance_algo_verification_prefers_open_list_when_single_order_lookup_returns_2013(monkeypatch):
    client = BinanceDemoClient()
    async def open_orders(*, symbol=None):
        return [{
            "orderId": "555", "clientOrderId": "flowxslABC123",
            "symbol": "HOMEUSDT", "side": "SELL", "type": "STOP_MARKET", "closePosition": True,
            "stopPrice": "0.0091", "status": "NEW",
        }]
    async def forbidden_single_lookup(**kwargs):
        raise BinanceDemoError("Binance Demo API error for /fapi/v1/algoOrder (400): {'code': -2013, 'msg': 'Order does not exist.'}")
    monkeypatch.setattr(client, "get_open_algo_orders", open_orders)
    monkeypatch.setattr(client, "get_algo_order", forbidden_single_lookup)
    verified = await client.verify_protective_algo_order(
        symbol="HOMEUSDT", algo_id="555", client_algo_id="flowxslABC123",
        expected_side="SELL", expected_type="STOP_MARKET", expected_trigger=0.0091,
    )
    assert verified["verified"] is True
    assert verified["orderId"] == "555"


@pytest.mark.asyncio
async def test_binance_algo_order_verification_rejects_exchange_mismatch(monkeypatch):
    client = BinanceDemoClient()
    async def lookup(**kwargs):
        return {
            "orderId": "777", "symbol": "BTCUSDT", "side": "BUY",
            "type": "TAKE_PROFIT_MARKET", "stopPrice": "96000",
            "status": "CANCELED",
        }
    monkeypatch.setattr(client, "get_algo_order", lookup)
    async def open_orders(*, symbol=None):
        return [{
            "orderId": "777", "symbol": "BTCUSDT", "side": "BUY",
            "type": "TAKE_PROFIT_MARKET", "closePosition": True,
            "stopPrice": "96000", "status": "CANCELED",
        }]
    monkeypatch.setattr(client, "get_open_algo_orders", open_orders)
    with pytest.raises(BinanceDemoError, match="verification failed"):
        await client.verify_protective_algo_order(
            symbol="BTCUSDT", algo_id="777", expected_side="SELL",
            expected_type="STOP_MARKET", expected_trigger=95000,
        )


def test_binance_user_data_stream_url_is_demo_only():
    assert BinanceDemoClient.user_data_stream_url("A" * 32) == "wss://demo-fstream.binance.com/ws/" + ("A" * 32)
    with pytest.raises(BinanceDemoError, match="Invalid"):
        BinanceDemoClient.user_data_stream_url("bad key")

@pytest.mark.asyncio
async def test_unknown_reconciliation_accepts_empty_v3_position_rows_after_clean_order_and_trade_audits(tmp_path):
    import time
    from app.execution.risk_ledger import SQLiteRiskLedger

    class FlatDemoClient:
        async def get_all_orders(self, **kwargs):
            return []
        async def get_user_trades(self, **kwargs):
            return []
        async def get_position_risk(self, **kwargs):
            # Binance V3 omits symbols with no position and no open orders.
            return []
        async def get_open_orders(self, **kwargs):
            return []

    now_ms = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "v3-flat-unknown.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    service = DemoOrderService(client=FlatDemoClient(), risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="v3-flat-unknown",
        client_order_id="client-v3-flat-unknown",
        symbol="AKEUSDT",
        side="BUY",
        quantity=100.0,
        entry_price=0.5,
        stop_loss_price=0.49,
        leverage=1,
        equity=10000,
        fee_rate=0,
        now_ms=now_ms,
    )
    service.mark_entry_unknown("v3-flat-unknown", now_ms=now_ms + 1)
    row = ledger.get_reservation("v3-flat-unknown")

    resolved = await service._resolve_unknown_if_exchange_confirms_absence(row)

    assert resolved is True
    assert ledger.get_reservation("v3-flat-unknown")["status"] == "RELEASED"


@pytest.mark.asyncio
async def test_unknown_reconciliation_still_blocks_nonflat_v3_position_rows(tmp_path):
    import time
    from app.execution.risk_ledger import SQLiteRiskLedger

    class NonFlatDemoClient:
        async def get_all_orders(self, **kwargs):
            return []
        async def get_user_trades(self, **kwargs):
            return []
        async def get_position_risk(self, **kwargs):
            return [{"symbol": "AKEUSDT", "positionAmt": "100"}]
        async def get_open_orders(self, **kwargs):
            return []

    now_ms = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "v3-nonflat-unknown.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    service = DemoOrderService(client=NonFlatDemoClient(), risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="v3-nonflat-unknown",
        client_order_id="client-v3-nonflat-unknown",
        symbol="AKEUSDT",
        side="BUY",
        quantity=100.0,
        entry_price=0.5,
        stop_loss_price=0.49,
        leverage=1,
        equity=10000,
        fee_rate=0,
        now_ms=now_ms,
    )
    service.mark_entry_unknown("v3-nonflat-unknown", now_ms=now_ms + 1)
    row = ledger.get_reservation("v3-nonflat-unknown")

    with pytest.raises(OrderRejected, match="non-flat exchange position"):
        await service._resolve_unknown_if_exchange_confirms_absence(row)
    assert ledger.get_reservation("v3-nonflat-unknown")["status"] == "UNKNOWN"


@pytest.mark.asyncio
async def test_get_order_falls_back_to_algo_service_with_only_client_algo_id(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def ordinary(method, endpoint, params):
        calls.append(("ordinary", endpoint, params))
        raise BinanceDemoError("Binance Demo API error for /fapi/v1/order (400): {'code': -2013, 'msg': 'Order does not exist.'}")

    async def algo(*, symbol, algo_id=None, client_algo_id=None):
        calls.append(("algo", algo_id, client_algo_id))
        assert algo_id is None
        assert client_algo_id == "protect_take"
        return client._normalize_algo_order({
            "algoId": 987, "clientAlgoId": "protect_take",
            "symbol": "ETHUSDT", "side": "SELL",
            "orderType": "TAKE_PROFIT_MARKET", "triggerPrice": "1462.68",
            "algoStatus": "CANCELED",
        })

    monkeypatch.setattr(client, "_signed_request", ordinary)
    monkeypatch.setattr(client, "get_algo_order", algo)

    result = await client.get_order(symbol="ETHUSDT", client_order_id="protect_take")

    assert result["isAlgoOrder"] is True
    assert result["status"] == "CANCELED"
    assert calls[0][1] == "/fapi/v1/order"
    assert calls[1] == ("algo", None, "protect_take")


@pytest.mark.asyncio
async def test_get_order_falls_back_to_bounded_algo_history_for_terminal_protection(monkeypatch):
    client = BinanceDemoClient()
    async def ordinary(method, endpoint, params):
        raise BinanceDemoError("Binance Demo API error for /fapi/v1/order (400): {'code': -2013, 'msg': 'Order does not exist.'}")

    async def single_algo(*, symbol, algo_id=None, client_algo_id=None):
        raise BinanceDemoError("Binance Demo API error for /fapi/v1/algoOrder (400): {'code': -2013, 'msg': 'Order does not exist.'}")

    history_calls = []
    async def history(*, symbol, start_time_ms, end_time_ms, limit=1000):
        history_calls.append((symbol, start_time_ms, end_time_ms, limit))
        return [{
            "orderId": "987", "clientOrderId": "protect_stop",
            "symbol": "LTCUSDT", "side": "BUY",
            "type": "STOP_MARKET", "stopPrice": "35.86",
            "status": "TRIGGERED", "isAlgoOrder": True,
        }]

    monkeypatch.setattr(client, "_signed_request", ordinary)
    monkeypatch.setattr(client, "get_algo_order", single_algo)
    monkeypatch.setattr(client, "get_all_algo_orders", history)

    result = await client.get_order(symbol="LTCUSDT", client_order_id="protect_stop")

    assert result["isAlgoOrder"] is True
    assert result["status"] == "TRIGGERED"
    assert result["orderId"] == "987"
    assert len(history_calls) == 1
    assert history_calls[0][0] == "LTCUSDT"
    assert history_calls[0][3] == 1000


@pytest.mark.asyncio
async def test_get_order_rejects_truncated_algo_history(monkeypatch):
    client = BinanceDemoClient()
    async def ordinary(method, endpoint, params):
        raise BinanceDemoError("Binance Demo API error for /fapi/v1/order (400): {'code': -2013, 'msg': 'Order does not exist.'}")

    async def single_algo(**kwargs):
        raise BinanceDemoError("Binance Demo API error for /fapi/v1/algoOrder (400): {'code': -2013, 'msg': 'Order does not exist.'}")

    async def history(**kwargs):
        return [{"clientOrderId": f"other-{i}"} for i in range(1000)]

    monkeypatch.setattr(client, "_signed_request", ordinary)
    monkeypatch.setattr(client, "get_algo_order", single_algo)
    monkeypatch.setattr(client, "get_all_algo_orders", history)

    with pytest.raises(BinanceDemoError, match="truncated"):
        await client.get_order(symbol="LTCUSDT", client_order_id="protect_stop")



@pytest.mark.asyncio
async def test_algo_order_absence_uses_strictly_less_than_seven_day_history(monkeypatch):
    from app.execution.binance_demo_client import BinanceDemoOrderNotFound

    client = BinanceDemoClient()
    calls = []

    async def fake_signed(method, path, params):
        calls.append((method, path, params))
        if path == "/fapi/v1/order":
            raise BinanceDemoError("Binance Demo API error for /fapi/v1/order (400): {'code': -2013, 'msg': 'Order does not exist.'}")
        if path == "/fapi/v1/algoOrder":
            raise BinanceDemoError("Binance Demo API error for /fapi/v1/algoOrder (400): {'code': -2013, 'msg': 'Order does not exist.'}")
        if path == "/fapi/v1/allAlgoOrders":
            assert params["endTime"] - params["startTime"] < 7 * 24 * 60 * 60 * 1000
            return []
        raise AssertionError(path)

    monkeypatch.setattr(client, "_signed_request", fake_signed)
    with pytest.raises(BinanceDemoOrderNotFound):
        await client.get_order(symbol="TESTUSDT", client_order_id="missing_stop_001")

    assert [item[1] for item in calls] == [
        "/fapi/v1/order", "/fapi/v1/algoOrder", "/fapi/v1/allAlgoOrders"
    ]


@pytest.mark.asyncio
async def test_algo_order_lookup_returns_historical_terminal_order(monkeypatch):
    client = BinanceDemoClient()

    async def fake_signed(method, path, params):
        if path in {"/fapi/v1/order", "/fapi/v1/algoOrder"}:
            raise BinanceDemoError(f"Binance Demo API error for {path} (400): {{'code': -2013, 'msg': 'Order does not exist.'}}")
        if path == "/fapi/v1/allAlgoOrders":
            return [{
                "algoId": 77, "clientAlgoId": "known_stop_001",
                "algoStatus": "TRIGGERED", "orderType": "STOP_MARKET",
                "symbol": "TESTUSDT", "side": "SELL", "triggerPrice": "99",
            }]
        raise AssertionError(path)

    monkeypatch.setattr(client, "_signed_request", fake_signed)
    result = await client.get_order(symbol="TESTUSDT", client_order_id="known_stop_001")
    assert result["orderId"] == 77
    assert result["clientOrderId"] == "known_stop_001"
    assert result["status"] == "TRIGGERED"
    assert result["isAlgoOrder"] is True


@pytest.mark.asyncio
async def test_non_not_found_order_api_error_is_not_reclassified_as_absence(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def fake_signed(method, path, params):
        calls.append(path)
        raise BinanceDemoError("Binance Demo API error for /fapi/v1/order (429): rate limit")

    monkeypatch.setattr(client, "_signed_request", fake_signed)
    with pytest.raises(BinanceDemoError, match="429"):
        await client.get_order(symbol="TESTUSDT", client_order_id="unknown_stop_001")
    assert calls == ["/fapi/v1/order"]



def test_ed25519_binance_signature_uses_standard_base64():
    import base64
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from app.services.binance_connectivity_diagnostics import _sign_payload

    private_key = Ed25519PrivateKey.generate()
    pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    payload = "recvWindow=10000&timestamp=1700000000000"
    signature = _sign_payload(payload, "ed25519", private_key_pem=pem)
    private_key.public_key().verify(base64.b64decode(signature), payload.encode("ascii"))
    assert len(base64.b64decode(signature)) == 64


def test_ed25519_signer_accepts_secret_file_path(tmp_path):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from app.services.binance_connectivity_diagnostics import _sign_payload

    key = Ed25519PrivateKey.generate()
    pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    path = tmp_path / "binance-live-private.pem"
    path.write_bytes(pem)
    assert _sign_payload("timestamp=1", "ed25519", private_key_path=str(path))
