import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


@pytest.mark.asyncio
async def test_get_all_open_orders_reads_standard_and_algo_orders(monkeypatch):
    client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
    calls = []

    async def fake_signed_request(method, endpoint, params):
        calls.append((method, endpoint, params))
        if endpoint.endswith("/openOrders"):
            return [{"symbol": "BTCUSDT", "status": "NEW", "orderId": 1}]
        if endpoint.endswith("/openAlgoOrders"):
            return [{"symbol": "ETHUSDT", "algoId": 2, "algoStatus": "NEW", "orderType": "STOP_MARKET"}]
        raise AssertionError(endpoint)

    monkeypatch.setattr(client, "_signed_request", fake_signed_request)
    rows = await client.get_all_open_orders()

    assert {row["symbol"] for row in rows} == {"BTCUSDT", "ETHUSDT"}
    assert len(rows) == 2
    assert {call[1] for call in calls} == {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders"}
    assert all(call[2] == {} for call in calls)


@pytest.mark.asyncio
async def test_get_all_open_orders_fails_closed_on_malformed_algo_response(monkeypatch):
    client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")

    async def fake_signed_request(method, endpoint, params):
        return [] if endpoint.endswith("/openOrders") else {"unexpected": "object"}

    monkeypatch.setattr(client, "_signed_request", fake_signed_request)
    with pytest.raises(BinanceDemoError, match="Unexpected account open-orders response shape"):
        await client.get_all_open_orders()
