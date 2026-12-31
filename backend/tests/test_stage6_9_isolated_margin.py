import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


@pytest.mark.asyncio
async def test_isolated_margin_already_set_is_accepted(monkeypatch):
    client = BinanceDemoClient()
    async def position_risk(*, symbol=None):
        return [{"symbol": symbol, "marginType": "isolated", "positionAmt": "0"}]
    monkeypatch.setattr(client, "get_position_risk", position_risk)
    result = await client.ensure_isolated_margin(symbol="BTCUSDT")
    assert result["margin_type"] == "ISOLATED"
    assert result["verified"] is True
    assert result["changed"] is False


@pytest.mark.asyncio
async def test_cross_margin_flat_symbol_is_changed_and_acknowledged(monkeypatch):
    client = BinanceDemoClient()
    state = {"mode": "crossed"}
    async def position_risk(*, symbol=None):
        return [{"symbol": symbol, "marginType": state["mode"], "positionAmt": "0"}]
    async def open_orders(*, symbol):
        return []
    calls = []
    async def signed(method, path, params, **kwargs):
        calls.append((method, path, params))
        state["mode"] = "isolated"
        return {"code": 200, "msg": "success"}
    monkeypatch.setattr(client, "get_position_risk", position_risk)
    monkeypatch.setattr(client, "get_open_orders", open_orders)
    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.ensure_isolated_margin(symbol="BTCUSDT")
    assert calls == [("POST", "/fapi/v1/marginType", {"symbol": "BTCUSDT", "marginType": "ISOLATED"})]
    assert result["margin_type"] == "ISOLATED"
    assert result["verified"] is True
    assert result["changed"] is True


@pytest.mark.asyncio
async def test_cross_margin_active_position_is_never_switched(monkeypatch):
    client = BinanceDemoClient()
    async def position_risk(*, symbol=None):
        return [{"symbol": symbol, "marginType": "crossed", "positionAmt": "0.25"}]
    async def open_orders(*, symbol):
        return []
    async def signed(*args, **kwargs):
        raise AssertionError("marginType must not be mutated for an active position")
    monkeypatch.setattr(client, "get_position_risk", position_risk)
    monkeypatch.setattr(client, "get_open_orders", open_orders)
    monkeypatch.setattr(client, "_signed_request", signed)
    with pytest.raises(BinanceDemoError, match="active Cross position"):
        await client.ensure_isolated_margin(symbol="BTCUSDT")


@pytest.mark.asyncio
async def test_cross_margin_with_open_orders_is_never_switched(monkeypatch):
    client = BinanceDemoClient()
    async def position_risk(*, symbol=None):
        return [{"symbol": symbol, "marginType": "crossed", "positionAmt": "0"}]
    async def open_orders(*, symbol):
        return [{"symbol": symbol, "orderId": 10}]
    async def signed(*args, **kwargs):
        raise AssertionError("marginType must not be mutated while orders are open")
    monkeypatch.setattr(client, "get_position_risk", position_risk)
    monkeypatch.setattr(client, "get_open_orders", open_orders)
    monkeypatch.setattr(client, "_signed_request", signed)
    with pytest.raises(BinanceDemoError, match="has open orders"):
        await client.ensure_isolated_margin(symbol="BTCUSDT")


@pytest.mark.asyncio
async def test_flat_symbol_omitted_from_position_risk_requires_clean_orders_and_ack(monkeypatch):
    client = BinanceDemoClient()
    async def position_risk(*, symbol=None):
        return []
    async def open_orders(*, symbol):
        return []
    async def signed(method, path, params, **kwargs):
        return {"code": 200, "msg": "success"}
    monkeypatch.setattr(client, "get_position_risk", position_risk)
    monkeypatch.setattr(client, "get_open_orders", open_orders)
    monkeypatch.setattr(client, "_signed_request", signed)
    result = await client.ensure_isolated_margin(symbol="BTCUSDT")
    assert result["verified"] is True
    assert result["verification_source"] == "BINANCE_MARGIN_TYPE_ACK"
