from types import SimpleNamespace

from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from app.services.protective_order_reconciliation import (
    TARGET_CLIENT_ORDER_IDS,
    attach_protective_reconciliation,
)


class FakeLedger:
    def __init__(self, rows):
        self.rows = rows
        self.persisted = []

    def _request(self, method, path, *, params=None, payload=None, headers=None):
        assert method == "GET"
        assert path == "execution_risk_protective_orders"
        return self.rows

    def get_reservation(self, key):
        return {
            "idempotency_key": key,
            "symbol": "SUIUSDT" if key == "sui-key" else "IOTXUSDT",
        }

    def reconcile_protection(self, protection_id, **kwargs):
        self.persisted.append((protection_id, kwargs))
        return {"protection_id": protection_id, "status": "CANCELED"}


class FakeClient:
    base_url = "https://demo-fapi.binance.com"

    def __init__(self, responses):
        self.responses = responses
        self.calls = []

    async def get_order(self, *, symbol, client_order_id):
        self.calls.append((symbol, client_order_id))
        result = self.responses[client_order_id]
        if isinstance(result, Exception):
            raise result
        return result


def _row(client_id, key, symbol, side):
    return {
        "protection_id": key + ":STOP_LOSS",
        "idempotency_key": key,
        "role": "STOP_LOSS",
        "side": side,
        "trigger_price": 0.5928 if symbol == "SUIUSDT" else 0.003722,
        "client_order_id": client_id,
        "status": "UNKNOWN",
        "created_ms": 1796866508299,
    }


def _app(monkeypatch, ledger, client):
    monkeypatch.setenv("CONTROL_API_TOKEN", "test-reconcile-token")
    app = FastAPI()
    router = APIRouter(prefix="/api/control")
    attach_protective_reconciliation(router, lambda token: (
        None if token == "test-reconcile-token" else (_ for _ in ()).throw(
            __import__("fastapi").HTTPException(status_code=401, detail="Invalid token")
        )
    ))
    app.include_router(router)
    app.state.demo_risk_storage_ready = True
    app.state.demo_risk_storage_provider = "supabase_postgres"
    app.state.demo_risk_ledger = ledger
    app.state.demo_order_service = SimpleNamespace(client=client)
    return TestClient(app)


def test_reconciler_persists_only_exact_exchange_verified_terminal_orders(monkeypatch):
    first, second = TARGET_CLIENT_ORDER_IDS
    rows = [
        _row(first, "sui-key", "SUIUSDT", "SELL"),
        _row(second, "iotx-key", "IOTXUSDT", "BUY"),
    ]
    client = FakeClient({
        first: {
            "symbol": "SUIUSDT", "clientOrderId": first, "side": "SELL",
            "type": "STOP_MARKET", "stopPrice": "0.5928",
            "status": "CANCELED", "orderId": 101, "updateTime": 1796866509000,
        },
        second: {
            "symbol": "IOTXUSDT", "clientOrderId": second, "side": "BUY",
            "type": "STOP_MARKET", "stopPrice": "0.003722",
            "status": "EXPIRED", "orderId": 202, "updateTime": 1796867009000,
        },
    })
    ledger = FakeLedger(rows)
    response = _app(monkeypatch, ledger, client).post(
        "/api/control/demo/protective-orders/reconcile-unknown",
        headers={"X-Control-Token": "test-reconcile-token"},
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["exchange_operations"] == "READ_ONLY"
    assert payload["new_demo_orders_submitted"] is False
    assert len(ledger.persisted) == 2
    assert [item[1]["exchange_status"] for item in ledger.persisted] == ["CANCELED", "EXPIRED"]
    assert len(client.calls) == 2


def test_reconciler_does_not_persist_identity_mismatch_or_active_order(monkeypatch):
    first, second = TARGET_CLIENT_ORDER_IDS
    rows = [
        _row(first, "sui-key", "SUIUSDT", "SELL"),
        _row(second, "iotx-key", "IOTXUSDT", "BUY"),
    ]
    client = FakeClient({
        first: {
            "symbol": "SUIUSDT", "clientOrderId": first, "side": "SELL",
            "type": "STOP_MARKET", "stopPrice": "0.6000",
            "status": "CANCELED", "orderId": 101,
        },
        second: {
            "symbol": "IOTXUSDT", "clientOrderId": second, "side": "BUY",
            "type": "STOP_MARKET", "stopPrice": "0.003722",
            "status": "NEW", "orderId": 202,
        },
    })
    ledger = FakeLedger(rows)
    response = _app(monkeypatch, ledger, client).post(
        "/api/control/demo/protective-orders/reconcile-unknown",
        headers={"X-Control-Token": "test-reconcile-token"},
    )
    assert response.status_code == 200
    assert ledger.persisted == []
    statuses = [item["status"] for item in response.json()["results"]]
    assert "UNRESOLVED_IDENTITY_MISMATCH" in statuses
    assert "EXCHANGE_ORDER_STILL_ACTIVE" in statuses


def test_reconciler_requires_control_token(monkeypatch):
    ledger = FakeLedger([])
    client = FakeClient({})
    response = _app(monkeypatch, ledger, client).post(
        "/api/control/demo/protective-orders/reconcile-unknown"
    )
    assert response.status_code == 401
    assert ledger.persisted == []
