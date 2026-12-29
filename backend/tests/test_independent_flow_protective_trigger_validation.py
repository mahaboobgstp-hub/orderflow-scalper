import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


def _client(monkeypatch, mark_price="100"):
    client = BinanceDemoClient()
    captured = []

    async def position_mode():
        return {"dualSidePosition": False}

    async def symbol_info(symbol):
        return {
            "symbol": symbol,
            "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}],
        }

    async def mark(symbol):
        from decimal import Decimal
        return Decimal(mark_price)

    async def signed(method, path, params):
        captured.append((method, path, params))
        return {"algoId": 123, "clientAlgoId": params["clientAlgoId"], "algoStatus": "NEW",
                "orderType": params["type"], "triggerPrice": params["triggerPrice"],
                "symbol": params["symbol"], "side": params["side"]}

    monkeypatch.setattr(client, "get_position_mode", position_mode)
    monkeypatch.setattr(client, "get_exchange_symbol_info", symbol_info)
    monkeypatch.setattr(client, "get_mark_price", mark)
    monkeypatch.setattr(client, "_signed_request", signed)
    return client, captured


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order_type,side,requested,expected",
    [
        ("STOP_MARKET", "SELL", 99.123, "99.1"),
        ("STOP_MARKET", "BUY", 100.123, "100.2"),
        ("TAKE_PROFIT_MARKET", "SELL", 100.123, "100.2"),
        ("TAKE_PROFIT_MARKET", "BUY", 99.123, "99.1"),
    ],
)
async def test_protective_trigger_uses_symbol_tick_size_and_directional_rounding(
    monkeypatch, order_type, side, requested, expected
):
    client, captured = _client(monkeypatch, mark_price="100")
    result = await client.place_protective_order(
        symbol="BTCUSDT",
        side=side,
        position_side="LONG" if side == "SELL" else "SHORT",
        order_type=order_type,
        entry_price=100,
        stop_price=requested,
        client_order_id="flow-protection-test",
    )
    assert captured[0][2]["triggerPrice"] == expected
    assert result["orderId"] == 123


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order_type,side,trigger",
    [
        ("STOP_MARKET", "SELL", 100.0),
        ("STOP_MARKET", "BUY", 99.9),
        ("TAKE_PROFIT_MARKET", "SELL", 99.9),
        ("TAKE_PROFIT_MARKET", "BUY", 100.0),
    ],
)
async def test_protective_trigger_already_crossed_by_mark_price_is_rejected_before_post(
    monkeypatch, order_type, side, trigger
):
    client, captured = _client(monkeypatch, mark_price="100")
    with pytest.raises(BinanceDemoError, match="already crossed or immediately executable"):
        await client.place_protective_order(
            symbol="BTCUSDT",
            side=side,
            position_side="LONG" if side == "SELL" else "SHORT",
            order_type=order_type,
            entry_price=(101 if order_type == "STOP_MARKET" else 99) if side == "SELL" else (99 if order_type == "STOP_MARKET" else 101),
            stop_price=trigger,
            client_order_id="flow-crossed-test",
        )
    assert captured == []


def test_global_unresolved_protection_entry_gate_is_removed():
    from pathlib import Path
    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    assert "GLOBAL_PROTECTION_ENTRY_BLOCK" not in source
    assert "GLOBAL_UNRESOLVED_PROTECTION" not in source
    assert "global_entry_blocked" not in source

def test_flow_protection_recovery_submits_both_legs_concurrently():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index("async def _ensure_exchange_paired_protection")
    end = source.index("async def _manage_open_position", start)
    recovery = source[start:end]

    # A slow SL lookup must not hold the TP leg (or vice versa) behind it.
    assert "await asyncio.gather(" in recovery
    assert "await ensure_leg(" not in recovery
    gather_at = recovery.index("await asyncio.gather(")
    for marker in (
        'ensure_leg(\n                "STOP_MARKET"',
        'ensure_leg(\n                "TAKE_PROFIT_MARKET"',
    ):
        assert marker in recovery[gather_at:]

def test_flow_fill_handoff_is_the_only_flow_sl_tp_entry_point():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index("async def _submit_entry")
    end = source.index("async def _submit_and_verify_protective_pair", start)
    entry = source[start:end]
    assert "percentage_bracket_executor.on_flow_fill(" in entry
    assert "calculate_momentum_bracket(" not in entry
    # The old paired submitter is invoked only by the separate Five-Equation path.
    call = entry.index("await self._submit_and_verify_protective_pair")
    guard = entry.rfind("if isinstance(five_decision, dict):", 0, call)
    assert guard >= 0


@pytest.mark.asyncio
async def test_algo_cancel_treats_exchange_not_found_as_success_only_after_absence_check(monkeypatch):
    client = BinanceDemoClient()

    async def signed(method, path, params):
        raise BinanceDemoError("Binance API error -2011: Unknown order sent")

    async def open_algos(*, symbol=None):
        return []

    monkeypatch.setattr(client, "_signed_request", signed)
    monkeypatch.setattr(client, "get_open_algo_orders", open_algos)

    result = await client.cancel_algo_order(symbol="BTCUSDT", algo_id="123")

    assert result["status"] == "NOT_FOUND_TERMINAL"
    assert result["verified_absent"] is True


@pytest.mark.asyncio
async def test_algo_cancel_does_not_claim_success_when_order_remains_live(monkeypatch):
    client = BinanceDemoClient()

    async def signed(method, path, params):
        raise BinanceDemoError("Binance API error -2011: Unknown order sent")

    async def open_algos(*, symbol=None):
        return [{"symbol": symbol, "orderId": "123", "status": "NEW"}]

    monkeypatch.setattr(client, "_signed_request", signed)
    monkeypatch.setattr(client, "get_open_algo_orders", open_algos)

    with pytest.raises(BinanceDemoError, match="Unknown order sent"):
        await client.cancel_algo_order(symbol="BTCUSDT", algo_id="123")


def test_flow_protection_uses_one_initial_submission_and_no_runtime_repair_loops():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    submit_start = source.index("async def _submit_and_verify_protective_pair")
    submit_end = source.index("async def _ensure_exchange_paired_protection", submit_start)
    initial_submit = source[submit_start:submit_end]
    assert "retry_delays" not in initial_submit
    assert "FLOW_PAIRED_PROTECTION_RETRY" not in initial_submit
    assert "await self._ensure_exchange_paired_protection" not in source
    assert "verify_protective_algo_order" in initial_submit
    # The live verifier is read-only: it must never POST or cancel Algo orders.
    verify_start = source.index("async def _verify_exchange_paired_protection")
    verify_end = source.index("async def _ensure_exchange_paired_protection", verify_start)
    verifier = source[verify_start:verify_end]
    assert "place_stop_loss" not in verifier
    assert "place_take_profit" not in verifier
    assert "cancel_algo_order" not in verifier


@pytest.mark.asyncio
async def test_flow_verifier_reassociates_exact_binance_algo_response_fields(monkeypatch):
    from types import SimpleNamespace
    from app.execution.independent_flow_engine import IndependentFlowExecutionEngine
    from app.execution.binance_demo_client import BinanceDemoClient

    client = BinanceDemoClient()
    raw_algo_rows = [
        {
            "algoId": 1000000348519198,
            "clientAlgoId": "flowxslHOMEUSDT475594705",
            "algoType": "CONDITIONAL",
            "orderType": "STOP_MARKET",
            "symbol": "HOMEUSDT",
            "side": "SELL",
            "algoStatus": "NEW",
            "triggerPrice": "0.0153890",
            "workingType": "MARK_PRICE",
            "closePosition": "true",
            "reduceOnly": "false",
        },
        {
            "algoId": 1000000348519199,
            "clientAlgoId": "flowxtpHOMEUSDT475594705",
            "algoType": "CONDITIONAL",
            "orderType": "TAKE_PROFIT_MARKET",
            "symbol": "HOMEUSDT",
            "side": "SELL",
            "algoStatus": "NEW",
            "triggerPrice": "0.0154720",
            "workingType": "MARK_PRICE",
            "closePosition": "true",
            "reduceOnly": "false",
        },
    ]

    async def signed(method, path, params):
        assert method == "GET"
        assert path == "/fapi/v1/openAlgoOrders"
        assert params == {"symbol": "HOMEUSDT"}
        return raw_algo_rows

    async def position_risk(*, symbol):
        return [{"symbol": symbol, "positionAmt": "129000"}]

    monkeypatch.setattr(client, "_signed_request", signed)
    monkeypatch.setattr(client, "get_position_risk", position_risk)

    engine = object.__new__(IndependentFlowExecutionEngine)
    engine.client = client
    engine.symbol_state = {}
    async def persist(_symbol, _state):
        return True
    engine._persist_exit_state_best_effort = persist

    # Deliberately stale/missing local IDs: exact exchange identity must recover
    # them without issuing another request or submitting/cancelling an order.
    state = SimpleNamespace(
        symbol="HOMEUSDT", side="BUY",
        protective_order_id=None, pending_client_algo_id="old-stop-client-id",
        protective_trigger=0.0153890,
        take_profit_order_id="stale-tp-id", pending_take_profit_client_algo_id=None,
        take_profit_trigger=0.0154720,
        protection_status="EXCHANGE_PROTECTION_MISSING", protection_error="stale",
    )

    await engine._verify_exchange_paired_protection(state)

    assert state.protection_status == "PROTECTED"
    assert state.protection_error is None
    assert state.protective_order_id == "1000000348519198"
    assert state.pending_client_algo_id == "flowxslHOMEUSDT475594705"
    assert state.take_profit_order_id == "1000000348519199"
    assert state.pending_take_profit_client_algo_id == "flowxtpHOMEUSDT475594705"
    assert engine.symbol_state["HOMEUSDT"]["protective_stop_verified"] is True
    assert engine.symbol_state["HOMEUSDT"]["take_profit_verified"] is True


@pytest.mark.asyncio
async def test_flow_verifier_refuses_ambiguous_semantic_algo_matches(monkeypatch):
    from types import SimpleNamespace
    from app.execution.independent_flow_engine import IndependentFlowExecutionEngine
    from app.execution.binance_demo_client import BinanceDemoClient

    client = BinanceDemoClient()
    base = {
        "algoType": "CONDITIONAL", "orderType": "STOP_MARKET",
        "symbol": "HOMEUSDT", "side": "SELL", "algoStatus": "NEW",
        "triggerPrice": "0.0153890", "workingType": "MARK_PRICE",
        "closePosition": "true",
    }
    rows = [
        {**base, "algoId": 101, "clientAlgoId": "stop-a"},
        {**base, "algoId": 102, "clientAlgoId": "stop-b"},
        {
            "algoId": 103, "clientAlgoId": "tp",
            "algoType": "CONDITIONAL", "orderType": "TAKE_PROFIT_MARKET",
            "symbol": "HOMEUSDT", "side": "SELL", "algoStatus": "NEW",
            "triggerPrice": "0.0154720", "workingType": "MARK_PRICE",
            "closePosition": "true",
        },
    ]
    async def signed(method, path, params):
        return rows
    async def position_risk(*, symbol):
        return [{"symbol": symbol, "positionAmt": "129000"}]
    monkeypatch.setattr(client, "_signed_request", signed)
    monkeypatch.setattr(client, "get_position_risk", position_risk)

    engine = object.__new__(IndependentFlowExecutionEngine)
    engine.client = client
    engine.symbol_state = {}
    async def persist(_symbol, _state):
        return True
    engine._persist_exit_state_best_effort = persist
    state = SimpleNamespace(
        symbol="HOMEUSDT", side="BUY", protective_order_id=None,
        pending_client_algo_id=None, protective_trigger=0.0153890,
        take_profit_order_id=None, pending_take_profit_client_algo_id=None,
        take_profit_trigger=0.0154720, protection_status="PENDING", protection_error=None,
    )

    await engine._verify_exchange_paired_protection(state)

    assert state.protection_status == "EXCHANGE_PROTECTION_MISSING"
    assert state.protective_order_id is None
    assert state.take_profit_order_id == "103"
    assert engine.symbol_state["HOMEUSDT"]["protective_stop_verified"] is False
    assert engine.symbol_state["HOMEUSDT"]["take_profit_verified"] is True

# Regression fixtures intentionally model Binance USD-M Algo Service response fields.
