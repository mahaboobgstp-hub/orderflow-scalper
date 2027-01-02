import pytest

from app.execution.independent_flow_engine import IndependentFlowExecutionEngine


class FakeBracketExecutor:
    def __init__(self):
        self.calls = []

    async def on_flow_fill(self, **kwargs):
        self.calls.append(kwargs)
        return {
            "status": "PROTECTED",
            "sl_verified": True,
            "tp_verified": True,
            "error": None,
        }


@pytest.mark.asyncio
async def test_late_filled_flow_entry_is_handed_to_protection_executor():
    engine = IndependentFlowExecutionEngine.__new__(IndependentFlowExecutionEngine)
    engine.symbol_state = {"BANANAUSDT": {"strategy_id": "INDEPENDENT_FLOW"}}
    engine.percentage_bracket_executor = FakeBracketExecutor()

    async def no_op_reconcile(*, source):
        return None

    engine.reconcile_exchange_positions = no_op_reconcile

    await engine._on_private_order_event({
        "e": "ORDER_TRADE_UPDATE",
        "o": {
            "s": "BANANAUSDT",
            "c": "flowv1BANANAUS568272207",
            "i": 232887480,
            "S": "SELL",
            "X": "FILLED",
            "x": "TRADE",
            "z": "608.3",
            "ap": "3.313",
        },
    })

    assert len(engine.percentage_bracket_executor.calls) == 1
    assert engine.percentage_bracket_executor.calls[0] == {
        "symbol": "BANANAUSDT",
        "side": "SELL",
        "average_fill_price": 3.313,
        "filled_quantity": 608.3,
        "trade_id": "232887480",
        "pair_id": "flowv1BANANAUS568272207",
    }
    assert engine.symbol_state["BANANAUSDT"]["protection_status"] == "PROTECTED"
    assert engine.symbol_state["BANANAUSDT"]["entry_blocked"] is False


@pytest.mark.asyncio
async def test_late_fill_with_missing_protection_blocks_symbol_when_close_unverified():
    engine = IndependentFlowExecutionEngine.__new__(IndependentFlowExecutionEngine)
    engine.symbol_state = {"BANANAUSDT": {"strategy_id": "INDEPENDENT_FLOW"}}

    class IncompleteBracketExecutor:
        async def on_flow_fill(self, **kwargs):
            return {
                "status": "PROTECTION_INCOMPLETE",
                "sl_verified": False,
                "tp_verified": False,
                "emergency_close": {
                    "status": "CLOSE_OUTCOME_UNKNOWN",
                    "confirmed_flat": False,
                },
            }

    engine.percentage_bracket_executor = IncompleteBracketExecutor()

    async def no_op_reconcile(*, source):
        return None

    engine.reconcile_exchange_positions = no_op_reconcile

    await engine._on_private_order_event({
        "e": "ORDER_TRADE_UPDATE",
        "o": {
            "s": "BANANAUSDT",
            "c": "flowv1BANANAUS568272207",
            "i": 232887480,
            "S": "SELL",
            "X": "FILLED",
            "x": "TRADE",
            "z": "608.3",
            "ap": "3.313",
        },
    })

    state = engine.symbol_state["BANANAUSDT"]
    assert state["protection_status"] == "PROTECTION_INCOMPLETE"
    assert state["entry_blocked"] is True
    assert state["emergency_close_pending"] is True


@pytest.mark.asyncio
async def test_duplicate_late_fill_events_reuse_exchange_order_id_for_executor_idempotency():
    engine = IndependentFlowExecutionEngine.__new__(IndependentFlowExecutionEngine)
    engine.symbol_state = {"BANANAUSDT": {"strategy_id": "INDEPENDENT_FLOW"}}
    engine.percentage_bracket_executor = FakeBracketExecutor()

    async def no_op_reconcile(*, source):
        return None

    engine.reconcile_exchange_positions = no_op_reconcile
    event = {
        "e": "ORDER_TRADE_UPDATE",
        "o": {
            "s": "BANANAUSDT",
            "c": "flowv1BANANAUS568272207",
            "i": 232887480,
            "S": "SELL",
            "X": "FILLED",
            "x": "TRADE",
            "z": "608.3",
            "ap": "3.313",
        },
    }

    await engine._on_private_order_event(event)
    await engine._on_private_order_event(event)

    # The downstream bracket executor owns deduplication; every replay of the
    # same exchange fill must carry the identical exchange order identity.
    assert len(engine.percentage_bracket_executor.calls) == 2
    assert [call["trade_id"] for call in engine.percentage_bracket_executor.calls] == [
        "232887480", "232887480",
    ]
    assert all(call["filled_quantity"] == pytest.approx(608.3)
               for call in engine.percentage_bracket_executor.calls)
