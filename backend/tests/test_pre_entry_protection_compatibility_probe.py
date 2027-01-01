import asyncio
from decimal import Decimal

import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


@pytest.mark.asyncio
async def test_pre_entry_reduce_only_probe_uses_quantity_without_close_position(monkeypatch):
    client = BinanceDemoClient()
    submitted = {}

    async def position_mode(**kwargs):
        return {"dualSidePosition": False}

    async def position_risk(*, symbol):
        return [{"symbol": symbol, "positionAmt": "0"}]

    async def mark_price(symbol):
        return Decimal("100")

    async def signed_request(method, path, params, **kwargs):
        submitted.update(method=method, path=path, params=dict(params))
        return {"algoId": 12345}

    async def open_orders(*, symbol):
        p = submitted["params"]
        return [{
            "symbol": symbol, "side": p["side"], "type": p["type"],
            "status": "NEW", "reduceOnly": "true", "closePosition": "false",
            "quantity": p["quantity"], "stopPrice": p["triggerPrice"],
            "clientOrderId": p["clientAlgoId"], "orderId": "12345",
        }]

    monkeypatch.setattr(client, "get_position_mode", position_mode)
    monkeypatch.setattr(client, "get_position_risk", position_risk)
    monkeypatch.setattr(client, "get_mark_price", mark_price)
    monkeypatch.setattr(client, "_signed_request", signed_request)
    monkeypatch.setattr(client, "get_open_algo_orders", open_orders)

    result = await client.place_pre_entry_protection_probe_order(
        symbol="BTCUSDT", side="SELL", order_type="STOP_MARKET",
        entry_price=100, stop_price=90, quantity=0.5,
        client_algo_id="flowpslBTCUSDT123",
    )

    assert result["verified"] is True if "verified" in result else result["clientOrderId"] == "flowpslBTCUSDT123"
    assert submitted["method"] == "POST"
    assert submitted["path"] == "/fapi/v1/algoOrder"
    assert submitted["params"]["reduceOnly"] == "true"
    assert "closePosition" not in submitted["params"]
    assert submitted["params"]["quantity"] == "0.5"


@pytest.mark.asyncio
async def test_pre_entry_reduce_only_probe_refuses_non_flat_symbol_before_post(monkeypatch):
    client = BinanceDemoClient()
    posted = False

    async def position_mode(**kwargs):
        return {"dualSidePosition": False}

    async def position_risk(*, symbol):
        return [{"symbol": symbol, "positionAmt": "0.01"}]

    async def signed_request(*args, **kwargs):
        nonlocal posted
        posted = True
        return {"algoId": 1}

    monkeypatch.setattr(client, "get_position_mode", position_mode)
    monkeypatch.setattr(client, "get_position_risk", position_risk)
    monkeypatch.setattr(client, "_signed_request", signed_request)

    with pytest.raises(BinanceDemoError, match="requires a flat symbol"):
        await client.place_pre_entry_protection_probe_order(
            symbol="BTCUSDT", side="SELL", order_type="STOP_MARKET",
            entry_price=100, stop_price=90, quantity=0.5,
            client_algo_id="flowpslBTCUSDT124",
        )

    assert posted is False
