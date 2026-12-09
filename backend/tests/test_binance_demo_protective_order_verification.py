import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


@pytest.mark.asyncio
async def test_protective_algo_verification_requires_close_position_true(monkeypatch):
    client = BinanceDemoClient("https://demo-fapi.binance.com")

    async def close_position_order(**kwargs):
        return {
            "symbol": "BTCUSDT",
            "side": "SELL",
            "type": "STOP_MARKET",
            "stopPrice": "95000",
            "status": "NEW",
            "closePosition": "true",
        }

    monkeypatch.setattr(client, "get_algo_order", close_position_order)
    result = await client.verify_protective_algo_order(
        symbol="BTCUSDT",
        algo_id="1001",
        expected_side="SELL",
        expected_type="STOP_MARKET",
        expected_trigger=95000,
    )
    assert result["verified"] is True
    assert result["verified_values"]["trigger_price"] == 95000


@pytest.mark.asyncio
async def test_protective_algo_verification_rejects_fixed_quantity_exit(monkeypatch):
    client = BinanceDemoClient("https://demo-fapi.binance.com")

    async def fixed_quantity_order(**kwargs):
        return {
            "symbol": "BTCUSDT",
            "side": "SELL",
            "type": "STOP_MARKET",
            "stopPrice": "95000",
            "status": "NEW",
            "closePosition": "false",
            "quantity": "0.01",
        }

    monkeypatch.setattr(client, "get_algo_order", fixed_quantity_order)
    with pytest.raises(BinanceDemoError, match="close_position"):
        await client.verify_protective_algo_order(
            symbol="BTCUSDT",
            algo_id="1002",
            expected_side="SELL",
            expected_type="STOP_MARKET",
            expected_trigger=95000,
        )


@pytest.mark.asyncio
async def test_all_algo_order_history_normalizes_terminal_states(monkeypatch):
    client = BinanceDemoClient("https://demo-fapi.binance.com")
    calls = []

    async def signed_request(method, path, params):
        calls.append((method, path, params))
        return [{
            "algoId": 123,
            "clientAlgoId": "manual_stop_v2",
            "symbol": "BTCUSDT",
            "side": "SELL",
            "orderType": "STOP_MARKET",
            "triggerPrice": "95000",
            "algoStatus": "TRIGGERED",
            "closePosition": True,
        }]

    monkeypatch.setattr(client, "_signed_request", signed_request)
    rows = await client.get_all_algo_orders(
        symbol="BTCUSDT", start_time_ms=1000, end_time_ms=2000, limit=50,
    )
    assert calls == [("GET", "/fapi/v1/allAlgoOrders", {
        "symbol": "BTCUSDT", "startTime": 1000, "endTime": 2000, "limit": 50,
    })]
    assert rows[0]["orderId"] == 123
    assert rows[0]["clientOrderId"] == "manual_stop_v2"
    assert rows[0]["status"] == "TRIGGERED"
    assert rows[0]["stopPrice"] == "95000"


@pytest.mark.parametrize(
    "query",
    [
        {"start_time_ms": 1.5, "end_time_ms": 2000, "limit": 50},
        {"start_time_ms": 1000, "end_time_ms": "2000", "limit": 50},
        {"start_time_ms": 1000, "end_time_ms": 2000, "limit": True},
    ],
)
@pytest.mark.asyncio
async def test_all_algo_order_history_rejects_non_integer_query_values(query):
    client = BinanceDemoClient("https://demo-fapi.binance.com")
    with pytest.raises(BinanceDemoError, match="must be integers"):
        await client.get_all_algo_orders(symbol="BTCUSDT", **query)


@pytest.mark.asyncio
async def test_all_algo_order_history_rejects_malformed_rows(monkeypatch):
    client = BinanceDemoClient("https://demo-fapi.binance.com")

    async def signed_request(method, path, params):
        return [{"algoId": 1}, None]

    monkeypatch.setattr(client, "_signed_request", signed_request)
    with pytest.raises(BinanceDemoError, match="response shape"):
        await client.get_all_algo_orders(
            symbol="BTCUSDT", start_time_ms=1000, end_time_ms=2000,
        )


@pytest.mark.asyncio
async def test_all_algo_order_history_rejects_invalid_window():
    client = BinanceDemoClient("https://demo-fapi.binance.com")
    with pytest.raises(BinanceDemoError, match="Invalid algo-order history query window"):
        await client.get_all_algo_orders(
            symbol="BTCUSDT", start_time_ms=2000, end_time_ms=1000,
        )

@pytest.mark.parametrize(
    "query",
    [
        {"start_time_ms": True, "end_time_ms": 2000, "limit": 50},
        {"start_time_ms": 1000, "end_time_ms": False, "limit": 50},
        {"start_time_ms": 1000, "end_time_ms": 2000, "limit": 1.5},
        {"start_time_ms": -1, "end_time_ms": 2000, "limit": 50},
        {"start_time_ms": 2001, "end_time_ms": 2000, "limit": 50},
        {"start_time_ms": 1000, "end_time_ms": 2000, "limit": 0},
        {"start_time_ms": 1000, "end_time_ms": 2000, "limit": 1001},
    ],
)
@pytest.mark.asyncio
async def test_all_algo_order_history_rejects_invalid_query_boundaries(query):
    client = BinanceDemoClient("https://demo-fapi.binance.com")
    with pytest.raises(BinanceDemoError):
        await client.get_all_algo_orders(symbol="BTCUSDT", **query)


@pytest.mark.parametrize("response", [None, {}, "not-a-list", {"orders": []}])
@pytest.mark.asyncio
async def test_all_algo_order_history_rejects_non_list_response(monkeypatch, response):
    client = BinanceDemoClient("https://demo-fapi.binance.com")

    async def signed_request(method, path, params):
        return response

    monkeypatch.setattr(client, "_signed_request", signed_request)
    with pytest.raises(BinanceDemoError, match="response shape"):
        await client.get_all_algo_orders(
            symbol="BTCUSDT", start_time_ms=1000, end_time_ms=2000,
        )


@pytest.mark.asyncio
async def test_all_algo_order_history_accepts_empty_history(monkeypatch):
    client = BinanceDemoClient("https://demo-fapi.binance.com")

    async def signed_request(method, path, params):
        return []

    monkeypatch.setattr(client, "_signed_request", signed_request)
    rows = await client.get_all_algo_orders(
        symbol="BTCUSDT", start_time_ms=1000, end_time_ms=2000,
    )
    assert rows == []

@pytest.mark.parametrize("terminal_status", ["TRIGGERED", "CANCELED", "EXPIRED"])
@pytest.mark.asyncio
async def test_historical_terminal_algo_orders_are_never_verified_as_active_protection(monkeypatch, terminal_status):
    client = BinanceDemoClient("https://demo-fapi.binance.com")

    async def historical_terminal_order(**kwargs):
        return {
            "symbol": "BTCUSDT",
            "side": "SELL",
            "type": "STOP_MARKET",
            "stopPrice": "95000",
            "status": terminal_status,
            "closePosition": "true",
        }

    monkeypatch.setattr(client, "get_algo_order", historical_terminal_order)
    with pytest.raises(BinanceDemoError, match="status"):
        await client.verify_protective_algo_order(
            symbol="BTCUSDT",
            algo_id="terminal-1001",
            expected_side="SELL",
            expected_type="STOP_MARKET",
            expected_trigger=95000,
        )


@pytest.mark.parametrize("terminal_status", ["TRIGGERED", "CANCELED", "EXPIRED"])
def test_algo_history_normalizes_each_terminal_state(monkeypatch, terminal_status):
    client = BinanceDemoClient("https://demo-fapi.binance.com")
    row = {
        "algoId": 2001,
        "clientAlgoId": "history_terminal",
        "symbol": "BTCUSDT",
        "side": "SELL",
        "orderType": "STOP_MARKET",
        "triggerPrice": "95000",
        "algoStatus": terminal_status,
    }
    normalized = client._normalize_algo_order(row)
    assert normalized["status"] == terminal_status
    assert normalized["orderId"] == 2001
    assert normalized["clientOrderId"] == "history_terminal"
    assert normalized["isAlgoOrder"] is True
    assert "verified" not in normalized
