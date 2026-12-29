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


@pytest.mark.asyncio
async def test_partial_market_close_is_not_reported_flat_or_blindly_retried():
    client = FakeBinance(amount=0.25, close_amount=0.05)
    controller = EmergencyPositionSafetyController(client, verify_attempts=1, verify_delay_seconds=0)
    result = await controller.close_unprotected_position(
        symbol="BTCUSDT", side="BUY", trade_id="entry-partial",
        algo_client_ids=["pxsl123", "pxtp123"],
    )
    assert result["status"] == "CLOSE_SUBMITTED_POSITION_REMAINS"
    assert result["confirmed_flat"] is False
    assert result["remaining_quantity"] == 0.05
    assert len(client.submissions) == 1
    assert client.cancelled == []


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_legs", [("SL",), ("TP",), ("SL", "TP")])
async def test_any_missing_bracket_leg_triggers_emergency_close(failed_legs):
    from app.execution.independent_percentage_bracket_executor import IndependentPercentageBracketExecutor
    from app.execution.binance_demo_client import BinanceDemoOrderNotFound

    class BracketFailureClient(FakeBinance):
        def __init__(self):
            super().__init__(amount=0.4, close_amount=0.0)
            self.failed_legs = set(failed_legs)
            self.live_algos = []

        async def normalize_protective_trigger(self, *, symbol, side, order_type, stop_price):
            return float(stop_price)

        def validate_protective_order_params(self, **kwargs):
            return None

        async def place_stop_loss(self, **kwargs):
            if "SL" in self.failed_legs:
                raise RuntimeError("injected SL failure")
            self.live_algos.append({"symbol": kwargs["symbol"], "clientAlgoId": kwargs["client_order_id"], "algoId": 101})
            return {"algoId": 101}

        async def place_take_profit(self, **kwargs):
            if "TP" in self.failed_legs:
                raise RuntimeError("injected TP failure")
            self.live_algos.append({"symbol": kwargs["symbol"], "clientAlgoId": kwargs["client_order_id"], "algoId": 102})
            return {"algoId": 102}

        async def verify_protective_algo_order(self, **kwargs):
            return {"orderId": 101 if kwargs["expected_type"] == "STOP_MARKET" else 102}

        async def get_order(self, *, symbol, client_order_id):
            raise BinanceDemoOrderNotFound("Order does not exist")

        async def get_open_algo_orders(self, *, symbol):
            return list(self.live_algos)

        async def cancel_algo_order(self, *, symbol, algo_id=None, client_algo_id=None):
            self.cancelled.append(algo_id or client_algo_id)
            self.live_algos = [
                row for row in self.live_algos
                if str(row.get("algoId")) != str(algo_id)
                and row.get("clientAlgoId") != client_algo_id
            ]
            return {"status": "CANCELED"}

    client = BracketFailureClient()
    executor = IndependentPercentageBracketExecutor(client, enabled=True)
    result = await executor.on_flow_fill(
        symbol="BTCUSDT", side="BUY", average_fill_price=100.0,
        filled_quantity=0.4, trade_id="bracket-failure-" + "-".join(failed_legs),
    )
    assert result["status"] == "EMERGENCY_CLOSED"
    assert result["emergency_close"]["confirmed_flat"] is True
    assert len(client.submissions) == 1
    assert client.amount == 0.0


@pytest.mark.asyncio
async def test_controller_rejects_non_demo_client():
    client = FakeBinance()
    client.base_url = "https://fapi.binance.com"
    controller = EmergencyPositionSafetyController(client, verify_attempts=1, verify_delay_seconds=0)
    with pytest.raises(Exception, match="restricted to Binance Futures Demo"):
        await controller.close_unprotected_position(
            symbol="BTCUSDT", side="BUY", trade_id="live-block",
        )
    assert client.submissions == []
