import pytest

from app.execution.independent_percentage_bracket_executor import IndependentPercentageBracketExecutor


@pytest.mark.asyncio
async def test_restart_recovery_reassociates_and_verifies_both_independent_algo_legs():
    class Client:
        async def get_position_risk(self):
            return [{"symbol": "BTCUSDT", "positionAmt": "0.5", "entryPrice": "101.25"}]

        async def get_open_algo_orders(self):
            return [
                {"symbol": "BTCUSDT", "clientOrderId": "pxslabcdef1234567890",
                 "orderId": "201", "type": "STOP_MARKET", "side": "SELL",
                 "stopPrice": "101.0", "status": "NEW"},
                {"symbol": "BTCUSDT", "clientOrderId": "pxtpabcdef1234567890",
                 "orderId": "202", "type": "TAKE_PROFIT_MARKET", "side": "SELL",
                 "stopPrice": "102.0", "status": "NEW"},
            ]

        async def verify_protective_algo_order(self, **kwargs):
            return {"orderId": kwargs["algo_id"], "verified": True}

    executor = IndependentPercentageBracketExecutor(Client())
    result = await executor.recover_from_exchange()

    assert result["status"] == "COMPLETE"
    assert result["count"] == 1
    recovered = result["recovered"][0]
    assert recovered["status"] == "PROTECTED"
    assert recovered["sl_verified"] is True
    assert recovered["tp_verified"] is True
    assert recovered["sl_order_id"] == "201"
    assert recovered["tp_order_id"] == "202"


@pytest.mark.asyncio
async def test_restart_recovery_reports_one_missing_leg_without_submitting_replacement():
    class Client:
        async def get_position_risk(self):
            return [{"symbol": "ETHUSDT", "positionAmt": "-2", "entryPrice": "3000"}]

        async def get_open_algo_orders(self):
            return [{
                "symbol": "ETHUSDT", "clientOrderId": "pxslabcdef1234567890",
                "orderId": "301", "type": "STOP_MARKET", "side": "BUY",
                "stopPrice": "3010", "status": "NEW",
            }]

        async def verify_protective_algo_order(self, **kwargs):
            return {"orderId": kwargs["algo_id"]}

    executor = IndependentPercentageBracketExecutor(Client())
    result = await executor.recover_from_exchange()

    assert result["count"] == 1
    assert result["recovered"][0]["status"] == "PROTECTION_INCOMPLETE"
    assert result["recovered"][0]["sl_verified"] is True
    assert result["recovered"][0]["tp_verified"] is False
    assert "TP absent" in result["recovered"][0]["error"]
