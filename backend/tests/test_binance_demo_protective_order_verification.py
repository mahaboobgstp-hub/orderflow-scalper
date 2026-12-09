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
