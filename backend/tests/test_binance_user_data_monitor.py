import pytest

from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor


@pytest.mark.asyncio
async def test_private_user_stream_event_is_logged_without_payload(caplog):
    class Client:
        pass

    async def reconcile(_reason):
        return {"complete": True}

    monitor = BinanceDemoUserDataMonitor(
        client=Client(),
        on_reconcile=reconcile,
    )
    caplog.set_level("INFO")

    await monitor._handle_event({"e": "ACCOUNT_UPDATE", "E": 123456789})

    assert monitor.status()["last_event"] == {
        "event": "ACCOUNT_UPDATE",
        "event_time": 123456789,
    }
    assert "private user-stream event received" in caplog.text
    assert "123456789" in caplog.text
    assert "ACCOUNT_UPDATE" in caplog.text
