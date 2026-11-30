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
async def test_execution_is_locked_even_when_flag_enabled(monkeypatch):
    from types import SimpleNamespace
    import app.execution.order_service as order_service_module

    monkeypatch.setattr(
        order_service_module,
        "settings",
        SimpleNamespace(execution_enabled=True, max_order_quantity=0.001),
    )
    service = DemoOrderService()
    with pytest.raises(OrderRejected, match="safety-locked"):
        await service.place_market_order(
            symbol="BTCUSDT", side="BUY", quantity=0.001
        )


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
