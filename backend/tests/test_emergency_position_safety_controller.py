import pytest

from app.execution.emergency_position_safety_controller import EmergencyPositionSafetyController


class FakeBinance:
    base_url = "https://demo-fapi.binance.com"

    def __init__(self, amount=0.25, *, close_amount=0.0, submit_error=None, lookup_error=None):
        self.amount = amount
        self.close_amount = close_amount
        self.submit_error = submit_error
        self.lookup_error = lookup_error
        self.submissions = []
        self.lookups = 0
        self.cancelled = []

    async def get_position_risk(self, *, symbol):
        return [{"symbol": symbol, "positionAmt": str(self.amount)}]

    async def get_order(self, *, symbol, client_order_id):
        self.lookups += 1
        if self.lookup_error:
            raise self.lookup_error
        from app.execution.binance_demo_client import BinanceDemoOrderNotFound
        raise BinanceDemoOrderNotFound("Order does not exist")

    async def close_position_market_order(self, **kwargs):
        self.submissions.append(kwargs)
        if self.submit_error:
            raise self.submit_error
        self.amount = self.close_amount
        return {"orderId": 9001, "status": "FILLED"}

    async def get_open_algo_orders(self, *, symbol):
        return [
            {"symbol": symbol, "clientAlgoId": "pxsl123", "algoId": 101},
            {"symbol": symbol, "clientAlgoId": "pxtp123", "algoId": 102},
        ]

    async def cancel_algo_order(self, *, symbol, algo_id=None, client_algo_id=None):
        self.cancelled.append(algo_id or client_algo_id)
        return {"status": "CANCELED"}


@pytest.mark.asyncio
async def test_missing_protection_closes_actual_remaining_quantity_and_cleans_up_after_flat():
    client = FakeBinance(amount=0.25, close_amount=0.0)
    controller = EmergencyPositionSafetyController(client, verify_attempts=1, verify_delay_seconds=0)
    result = await controller.close_unprotected_position(
        symbol="BTCUSDT", side="BUY", trade_id="entry-1",
        algo_client_ids=["pxsl123", "pxtp123"],
    )
    assert result["status"] == "EMERGENCY_CLOSED"
    assert result["confirmed_flat"] is True
    assert client.submissions[0]["quantity"] == 0.25
    assert client.submissions[0]["side"] == "SELL"
    assert client.submissions[0]["position_side"] == "LONG"
    assert client.submissions[0]["client_order_id"].startswith("emg")
    assert client.cancelled == [101, 102]


@pytest.mark.asyncio
async def test_close_is_not_submitted_when_position_direction_does_not_match_entry():
    client = FakeBinance(amount=-0.25, close_amount=0)
    controller = EmergencyPositionSafetyController(client, verify_attempts=1, verify_delay_seconds=0)
    result = await controller.close_unprotected_position(
        symbol="BTCUSDT", side="BUY", trade_id="entry-2",
    )
    assert result["status"] == "POSITION_DIRECTION_MISMATCH"
    assert client.submissions == []


@pytest.mark.asyncio
async def test_ambiguous_pre_submit_lookup_never_sends_market_close():
    client = FakeBinance(amount=0.25, lookup_error=RuntimeError("network unavailable"))
    controller = EmergencyPositionSafetyController(client, verify_attempts=1, verify_delay_seconds=0)
    result = await controller.close_unprotected_position(
        symbol="BTCUSDT", side="BUY", trade_id="entry-3",
    )
    assert result["status"] == "CLOSE_OUTCOME_UNKNOWN"
    assert client.submissions == []


@pytest.mark.asyncio
async def test_market_close_timeout_is_looked_up_but_never_blindly_retried():
    client = FakeBinance(amount=0.25, submit_error=TimeoutError("response lost"))
    controller = EmergencyPositionSafetyController(client, verify_attempts=1, verify_delay_seconds=0)
    result = await controller.close_unprotected_position(
        symbol="BTCUSDT", side="BUY", trade_id="entry-4",
    )
    assert result["status"] == "CLOSE_OUTCOME_UNKNOWN"
    assert len(client.submissions) == 1


@pytest.mark.asyncio
async def test_flat_position_does_not_submit_another_close():
    client = FakeBinance(amount=0.0)
    controller = EmergencyPositionSafetyController(client, verify_attempts=1, verify_delay_seconds=0)
    result = await controller.close_unprotected_position(
        symbol="BTCUSDT", side="BUY", trade_id="entry-5",
    )
    assert result["status"] == "ALREADY_FLAT"
    assert result["confirmed_flat"] is True
    assert client.submissions == []
