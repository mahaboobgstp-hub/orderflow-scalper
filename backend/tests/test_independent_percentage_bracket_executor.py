import pytest

from app.execution.independent_percentage_bracket_executor import IndependentPercentageBracketExecutor


class FakeBinance:
    def __init__(self):
        self.submitted = []
        self.verified = []

    async def normalize_protective_trigger(self, *, symbol, side, order_type, stop_price):
        return str(round(float(stop_price), 4))

    def validate_protective_order_params(self, **kwargs):
        return None

    async def place_stop_loss(self, **kwargs):
        self.submitted.append(("SL", kwargs))
        return {"algoId": 101, "clientAlgoId": kwargs["client_order_id"]}

    async def place_take_profit(self, **kwargs):
        self.submitted.append(("TP", kwargs))
        return {"algoId": 102, "clientAlgoId": kwargs["client_order_id"]}

    async def verify_protective_algo_order(self, **kwargs):
        self.verified.append(kwargs)
        return {"orderId": 101 if kwargs["expected_type"] == "STOP_MARKET" else 102}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "side,entry,expected_sl,expected_tp,close_side,position_side",
    [
        ("BUY", 100.0, 99.75, 100.5, "SELL", "LONG"),
        ("SELL", 100.0, 100.25, 99.5, "BUY", "SHORT"),
    ],
)
async def test_flow_fill_uses_actual_average_price_and_verifies_both_algo_legs(
    side, entry, expected_sl, expected_tp, close_side, position_side
):
    client = FakeBinance()
    executor = IndependentPercentageBracketExecutor(
        client, enabled=True, stop_loss_pct=0.25, take_profit_pct=0.5
    )

    result = await executor.on_flow_fill(
        symbol="BTCUSDT", side=side, average_fill_price=entry,
        filled_quantity=0.012, trade_id="binance-order-123",
    )

    assert result["status"] == "PROTECTED"
    assert result["entry_price"] == entry
    assert result["filled_quantity"] == 0.012
    assert result["sl_trigger"] == pytest.approx(expected_sl)
    assert result["tp_trigger"] == pytest.approx(expected_tp)
    assert result["sl_verified"] is True
    assert result["tp_verified"] is True
    assert len(client.submitted) == 2
    assert len(client.verified) == 2
    for _, params in client.submitted:
        assert params["side"] == close_side
        assert params["position_side"] == position_side


@pytest.mark.asyncio
async def test_disabled_executor_does_not_submit_orders():
    client = FakeBinance()
    executor = IndependentPercentageBracketExecutor(client, enabled=False)
    result = await executor.on_flow_fill(
        symbol="BTCUSDT", side="BUY", average_fill_price=100,
        filled_quantity=1, trade_id="disabled-order",
    )
    assert result["status"] == "DISABLED_BY_OPERATOR"
    assert client.submitted == []
    assert client.verified == []


@pytest.mark.asyncio
async def test_same_fill_event_is_idempotent():
    client = FakeBinance()
    executor = IndependentPercentageBracketExecutor(client, enabled=True)
    args = dict(symbol="BTCUSDT", side="BUY", average_fill_price=100,
                filled_quantity=1, trade_id="same-order")
    first = await executor.on_flow_fill(**args)
    second = await executor.on_flow_fill(**args)
    assert first["status"] == second["status"] == "PROTECTED"
    assert len(client.submitted) == 2


def test_flow_does_not_calculate_or_submit_its_own_bracket():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    entry = source[source.index("async def _submit_entry"):source.index("async def _submit_and_verify_protective_pair")]
    assert "calculate_momentum_bracket(" not in entry
    assert "percentage_bracket_executor.on_flow_fill(" in entry
    assert 'if isinstance(five_decision, dict):' in entry
    assert "await self._submit_and_verify_protective_pair" in entry



def test_flow_timer_is_armed_only_after_protection_verification_fails():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    flow_handoff = source.index('if entry_strategy_id == "INDEPENDENT_FLOW":')
    incomplete = source.index('if bracket_result.get("status") == "PROTECTION_INCOMPLETE":', flow_handoff)
    timer_calls = [i for i in range(len(source)) if source.startswith("self.exchange_timer_executor.register_fill(", i)]

    # One registration remains for the isolated Five-Equation legacy timer;
    # the second belongs strictly to Flow's failed-protection branch.
    assert len(timer_calls) == 2
    assert timer_calls[0] < flow_handoff
    assert incomplete < timer_calls[1]
    assert "self.exchange_timer_executor.disarm(" in source[flow_handoff:source.index('if isinstance(five_decision, dict):', flow_handoff)]
    assert '"status": "NOT_REQUIRED"' in source[flow_handoff:]


def test_flow_timer_does_not_register_for_successfully_verified_protection():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    flow_handoff = source.index('if entry_strategy_id == "INDEPENDENT_FLOW":')
    protected = source.index('elif bracket_result.get("status") == "PROTECTED":', flow_handoff)
    incomplete = source.index('if bracket_result.get("status") == "PROTECTION_INCOMPLETE":', flow_handoff)
    assert incomplete < protected
    protected_branch = source[protected:source.index('if isinstance(five_decision, dict):', protected)]
    assert "register_fill(" not in protected_branch
    assert 'reason="PROTECTION_VERIFIED"' in protected_branch
