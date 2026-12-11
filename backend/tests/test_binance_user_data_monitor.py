import pytest

from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor


@pytest.mark.asyncio
async def test_order_trade_event_uses_reservation_scoped_processor_without_global_reconciliation():
    calls = []

    class Client:
        pass

    async def process_event(event):
        calls.append(event)

    monitor = BinanceDemoUserDataMonitor(client=Client(), on_event=process_event)
    await monitor._handle_event({"e": "ORDER_TRADE_UPDATE", "E": 123, "o": {"s": "BTCUSDT"}})

    assert len(calls) == 1
    assert calls[0]["e"] == "ORDER_TRADE_UPDATE"
    assert monitor.status()["global_reconciliation_enabled"] is False
    assert monitor.status()["reservation_event_processing"] is True


@pytest.mark.asyncio
async def test_account_and_algo_events_do_not_trigger_account_wide_rest_reconciliation():
    calls = []

    class Client:
        pass

    async def process_event(event):
        calls.append(event)

    monitor = BinanceDemoUserDataMonitor(client=Client(), on_event=process_event)
    await monitor._handle_event({"e": "ACCOUNT_UPDATE", "E": 456})
    await monitor._handle_event({"e": "ALGO_UPDATE", "E": 457})

    assert calls == []
    assert monitor.status()["global_reconciliation_enabled"] is False


@pytest.mark.asyncio
async def test_private_stream_disconnect_uses_independent_safety_callback():
    calls = []

    class Client:
        pass

    async def disconnected():
        calls.append("disconnected")

    monitor = BinanceDemoUserDataMonitor(client=Client(), on_disconnect=disconnected)
    await monitor._notify_disconnect()

    assert calls == ["disconnected"]
