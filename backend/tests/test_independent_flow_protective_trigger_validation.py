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

def test_flow_fill_persistence_does_not_delay_initial_exchange_protection():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index("async def _submit_entry")
    end = source.index("async def _submit_and_verify_protective_pair", start)
    entry = source[start:end]

    # The Binance pair must be submitted before the durable ledger write.
    assert entry.index("await self._submit_and_verify_protective_pair") < entry.index(
        "await persist_filled_position()"
    )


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
    assert "await self._verify_exchange_paired_protection" in source
    # The live verifier is read-only: it must never POST or cancel Algo orders.
    verify_start = source.index("async def _verify_exchange_paired_protection")
    verify_end = source.index("async def _ensure_exchange_paired_protection", verify_start)
    verifier = source[verify_start:verify_end]
    assert "place_stop_loss" not in verifier
    assert "place_take_profit" not in verifier
    assert "cancel_algo_order" not in verifier
