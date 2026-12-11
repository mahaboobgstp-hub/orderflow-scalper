import pytest

from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor


class FakeClient:
    pass


@pytest.mark.asyncio
async def test_order_trade_update_dispatches_entry_processor_before_reconciliation():
    calls = []

    async def on_event(event):
        calls.append(("entry", event["o"]["i"]))

    async def on_reconcile(reason):
        calls.append(("reconcile", reason))
        return {"complete": True}

    monitor = BinanceDemoUserDataMonitor(
        client=FakeClient(),
        on_event=on_event,
        on_reconcile=on_reconcile,
    )

    await monitor._handle_event({
        "e": "ORDER_TRADE_UPDATE",
        "E": 123,
        "o": {"i": 9001},
    })

    assert calls == [
        ("entry", 9001),
        ("reconcile", "USER_STREAM_ORDER_TRADE_UPDATE"),
    ]
    assert monitor.status()["entry_fill_event_processor"] is True


@pytest.mark.asyncio
async def test_non_entry_private_event_does_not_call_entry_processor():
    calls = []

    async def on_event(event):
        calls.append(("entry", event["e"]))

    async def on_reconcile(reason):
        calls.append(("reconcile", reason))
        return {"complete": True}

    monitor = BinanceDemoUserDataMonitor(
        client=FakeClient(),
        on_event=on_event,
        on_reconcile=on_reconcile,
    )

    await monitor._handle_event({"e": "ACCOUNT_UPDATE", "E": 456})

    assert calls == [("reconcile", "USER_STREAM_ACCOUNT_UPDATE")]
    assert monitor.status()["last_event"]["event"] == "ACCOUNT_UPDATE"


@pytest.mark.asyncio
async def test_entry_event_processor_failure_prevents_successful_reconciliation():
    calls = []

    async def on_event(_event):
        calls.append("entry")
        raise RuntimeError("authoritative fill lookup failed")

    async def on_reconcile(reason):
        calls.append(reason)
        return {"complete": True}

    monitor = BinanceDemoUserDataMonitor(
        client=FakeClient(),
        on_event=on_event,
        on_reconcile=on_reconcile,
    )

    with pytest.raises(RuntimeError, match="authoritative fill lookup failed"):
        await monitor._handle_event({"e": "ORDER_TRADE_UPDATE", "o": {"i": 9001}})

    assert calls == ["entry"]


@pytest.mark.parametrize(
    "event_type",
    ["ALGO_UPDATE", "ACCOUNT_UPDATE", "CONDITIONAL_ORDER_TRIGGER_REJECT", "listenKeyExpired"],
)
@pytest.mark.asyncio
async def test_each_protection_or_account_event_triggers_immediate_reservation_reconciliation(event_type):
    calls = []

    async def on_event(event):
        calls.append(("event", event["e"]))

    async def on_reconcile(reason):
        calls.append(("reconcile", reason))
        return {"complete": True}

    monitor = BinanceDemoUserDataMonitor(
        client=FakeClient(),
        on_event=on_event,
        on_reconcile=on_reconcile,
    )

    await monitor._handle_event({"e": event_type, "E": 789})

    assert calls == [("reconcile", "USER_STREAM_" + event_type)]
