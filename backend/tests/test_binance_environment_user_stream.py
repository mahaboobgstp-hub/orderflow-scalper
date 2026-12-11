import pytest

from app.execution.binance_user_data_monitor import (
    BinanceDemoUserDataMonitor,
    BinanceLiveUserDataMonitor,
)


class FakeClient:
    async def create_user_data_listen_key(self):
        return "A" * 24

    async def keepalive_user_data_listen_key(self, key):
        return None

    @staticmethod
    def user_data_stream_url(key):
        return "wss://demo-fstream.binance.com/ws/" + key


@pytest.mark.asyncio
async def test_demo_private_monitor_defaults_to_demo_host_and_mode():
    monitor = BinanceDemoUserDataMonitor(
        client=FakeClient(), on_reconcile=lambda reason: None
    )
    assert monitor.stream_host == "demo-fstream.binance.com"
    assert monitor.mode == "BINANCE_FUTURES_DEMO_ONLY"
    assert monitor.status()["mode"] == "BINANCE_FUTURES_DEMO_ONLY"


@pytest.mark.asyncio
async def test_live_private_monitor_uses_live_host_and_live_mode():
    async def reconcile(reason):
        return {"complete": True}

    monitor = BinanceLiveUserDataMonitor(
        client=FakeClient(), on_reconcile=reconcile
    )
    key = "B" * 24
    url = monitor.stream_url_builder(key)
    assert url == "wss://fstream.binance.com/ws/" + key
    assert monitor.stream_host == "fstream.binance.com"
    assert monitor.mode == "BINANCE_FUTURES_LIVE"
    assert monitor.status()["mode"] == "BINANCE_FUTURES_LIVE"


def test_live_private_monitor_rejects_malformed_listen_key():
    monitor = BinanceLiveUserDataMonitor(
        client=FakeClient(), on_reconcile=lambda reason: None
    )
    with pytest.raises(RuntimeError, match="Invalid Binance Live listenKey"):
        monitor.stream_url_builder("not a valid listen key")


def test_monitor_rejects_unapproved_stream_host():
    with pytest.raises(ValueError, match="Unsupported Binance Futures private-stream host"):
        BinanceDemoUserDataMonitor(
            client=FakeClient(),
            on_reconcile=lambda reason: None,
            stream_host="attacker.example",
        )
