import pytest
from pydantic import ValidationError


def _order(symbol="BTCUSDT", side="BUY"):
    return {
        "symbol": symbol,
        "side": side,
        "amount_usdt": 1000,
        "order_type": "MARKET",
        "stop_loss_pct": 0.5,
        "take_profit_pct": 1.0,
        "leverage": 1,
        "confirm_demo_only": True,
    }


@pytest.mark.asyncio
async def test_manual_demo_batch_calls_existing_guarded_handler_sequentially(monkeypatch):
    from app import main

    calls = []
    monkeypatch.setenv("ORDERFLOW_CHATGPT_TOKEN", "chatgpt-test-token")
    monkeypatch.setenv("CONTROL_API_TOKEN", "internal-test-control-token")

    async def fake_manual_execution(request, x_control_token=None):
        calls.append((request.symbol, request.side, x_control_token))
        return {
            "status": "PROTECTED",
            "protection_verified": True,
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "live_execution_enabled": False,
        }

    monkeypatch.setattr(main, "manual_demo_execution", fake_manual_execution)

    payload = main.ManualDemoExecutionBatchRequest(
        orders=[_order("BTCUSDT", "BUY"), _order("ETHUSDT", "SELL")]
    )
    result = await main.manual_demo_execution_batch(payload, "chatgpt-test-token")

    assert calls == [
        ("BTCUSDT", "BUY", "internal-test-control-token"),
        ("ETHUSDT", "SELL", "internal-test-control-token"),
    ]
    assert result["requested_count"] == 2
    assert result["attempted_count"] == 2
    assert result["protected_count"] == 2
    assert result["failed_or_blocked_count"] == 0
    assert result["live_execution_enabled"] is False


@pytest.mark.asyncio
async def test_manual_demo_batch_continues_after_failure_for_independent_symbol(monkeypatch):
    from app import main
    from fastapi import HTTPException

    monkeypatch.setenv("ORDERFLOW_CHATGPT_TOKEN", "test-token")
    monkeypatch.setenv("CONTROL_API_TOKEN", "internal-test-control-token")
    calls = 0

    async def fake_manual_execution(request, x_control_token=None):
        nonlocal calls
        calls += 1
        if calls != 2:
            return {"status": "PROTECTED", "protection_verified": True}
        raise HTTPException(status_code=423, detail="Persistent kill switch is active.")

    monkeypatch.setattr(main, "manual_demo_execution", fake_manual_execution)
    payload = main.ManualDemoExecutionBatchRequest(
        orders=[_order("BTCUSDT"), _order("ETHUSDT", "SELL"), _order("SOLUSDT")]
    )
    result = await main.manual_demo_execution_batch(payload, "test-token")

    assert result["protected_count"] == 1
    assert result["failed_or_blocked_count"] == 1
    assert result["results"][1]["status"] == "FAILED_OR_BLOCKED"
    assert result["results"][1]["http_status"] == 423
    assert result["results"][2]["status"] == "PROTECTED"
    assert result["attempted_count"] == 3
    assert result["not_attempted_count"] == 0
    assert calls == 3
    assert result["live_execution_enabled"] is False


def test_manual_demo_batch_rejects_more_than_ten_orders():
    from app import main

    with pytest.raises(ValidationError):
        main.ManualDemoExecutionBatchRequest(orders=[_order() for _ in range(11)])


@pytest.mark.asyncio
async def test_manual_demo_status_reads_only_manual_ledger_without_autonomous_reconciliation(monkeypatch):
    from app import main

    class FakeLedger:
        def get_open_positions(self):
            return [
                {"idempotency_key":"manual-one","execution_mode":"MANUAL_DEMO","symbol":"ETHUSDT","side":"BUY","status":"OPEN","filled_quantity":0.01,"exchange_order_id":"123"},
                {"idempotency_key":"auto-one","execution_mode":"AUTONOMOUS_DEMO","symbol":"BTCUSDT","side":"BUY","status":"OPEN","filled_quantity":0.01,"exchange_order_id":"456"},
                {"idempotency_key":"manual-unknown","execution_mode":"MANUAL_DEMO","symbol":"SOLUSDT","side":"BUY","status":"UNKNOWN","filled_quantity":0,"exchange_order_id":None},
            ]

    class FakeService:
        def reconcile_persisted_state(self):
            raise AssertionError("Manual status must not invoke autonomous reconciliation")

        def protection_status(self, key):
            return {"protected": key == "manual-one"}

    monkeypatch.setattr(main, "control_auth", lambda token: None)
    monkeypatch.setattr(main.app.state, "demo_risk_ledger", FakeLedger(), raising=False)
    monkeypatch.setattr(main.app.state, "demo_order_service", FakeService(), raising=False)

    result = await main.manual_demo_execution_status("test-control-token")

    assert result["manual_order_count"] == 2
    assert {row["symbol"] for row in result["manual_orders"]} == {"ETHUSDT", "SOLUSDT"}
    assert result["autonomous_kill_switch_applied"] is False
    assert result["account_flatness_required"] is False
    unknown = next(row for row in result["manual_orders"] if row["status"] == "UNKNOWN")
    assert unknown["order_reconciliation_required"] is True
