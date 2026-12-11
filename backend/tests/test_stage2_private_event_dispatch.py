import pytest

from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor


class FakeClient:
    pass


@pytest.mark.asyncio
async def test_order_trade_update_dispatches_only_reservation_scoped_processor():
    calls = []

    async def on_event(event):
        calls.append(("reservation_event", event["o"]["i"]))

    monitor = BinanceDemoUserDataMonitor(client=FakeClient(), on_event=on_event)
    await monitor._handle_event({"e": "ORDER_TRADE_UPDATE", "E": 123, "o": {"i": 9001}})

    assert calls == [("reservation_event", 9001)]
    assert monitor.status()["reservation_event_processing"] is True
    assert monitor.status()["global_reconciliation_enabled"] is False


@pytest.mark.asyncio
async def test_non_order_private_event_does_not_trigger_rest_reconciliation():
    calls = []

    async def on_event(event):
        calls.append(event["e"])

    monitor = BinanceDemoUserDataMonitor(client=FakeClient(), on_event=on_event)
    await monitor._handle_event({"e": "ACCOUNT_UPDATE", "E": 456})
    await monitor._handle_event({"e": "ALGO_UPDATE", "E": 457})

    assert calls == []
    assert monitor.status()["global_reconciliation_enabled"] is False


@pytest.mark.asyncio
async def test_order_event_processor_failure_propagates_without_global_reconciliation():
    calls = []

    async def on_event(_event):
        calls.append("reservation_event")
        raise RuntimeError("authoritative fill lookup failed")

    monitor = BinanceDemoUserDataMonitor(client=FakeClient(), on_event=on_event)
    with pytest.raises(RuntimeError, match="authoritative fill lookup failed"):
        await monitor._handle_event({"e": "ORDER_TRADE_UPDATE", "o": {"i": 9001}})

    assert calls == ["reservation_event"]


@pytest.mark.parametrize("event_type", [
    "ALGO_UPDATE", "ACCOUNT_UPDATE", "CONDITIONAL_ORDER_TRIGGER_REJECT", "listenKeyExpired",
])
@pytest.mark.asyncio
async def test_non_order_event_does_not_trigger_reservation_processor_or_global_reconciliation(event_type):
    calls = []

    async def on_event(event):
        calls.append(event["e"])

    monitor = BinanceDemoUserDataMonitor(client=FakeClient(), on_event=on_event)
    await monitor._handle_event({"e": event_type, "E": 789})

    assert calls == []
    assert monitor.status()["global_reconciliation_enabled"] is False
