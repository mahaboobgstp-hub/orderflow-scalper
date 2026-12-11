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


@pytest.mark.asyncio
async def test_private_stream_logs_connection_only_after_rest_reconciliation(monkeypatch, caplog):
    import json

    from app.execution import binance_user_data_monitor as module

    reconciliations = []

    class Client:
        async def create_user_data_listen_key(self):
            return "test-listen-key"

        def user_data_stream_url(self, listen_key):
            assert listen_key == "test-listen-key"
            return "wss://demo-fstream.binance.com/ws/test-listen-key"

        async def keepalive_user_data_listen_key(self, listen_key):
            return None

    class FakeSocket:
        def __init__(self, monitor):
            self.monitor = monitor
            self.sent = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self.sent:
                raise StopAsyncIteration
            self.sent = True
            self.monitor._stop.set()
            return json.dumps({"e": "ACCOUNT_UPDATE", "E": 987654321})

    monitor = BinanceDemoUserDataMonitor(
        client=Client(),
        on_reconcile=lambda reason: _record_reconcile(reconciliations, reason),
    )

    async def fake_reconcile(reason):
        reconciliations.append(reason)
        return {"complete": True}

    monitor.on_reconcile = fake_reconcile
    monkeypatch.setattr(
        module.websockets,
        "connect",
        lambda *args, **kwargs: FakeSocket(monitor),
    )
    caplog.set_level("INFO")

    await monitor.run()

    assert "private user stream connected after successful REST reconciliation" in caplog.text
    assert "private user-stream event received" in caplog.text
    assert "ACCOUNT_UPDATE" in caplog.text
    assert monitor.status()["last_event"] == {
        "event": "ACCOUNT_UPDATE",
        "event_time": 987654321,
    }
    assert reconciliations == ["USER_STREAM_CONNECT", "USER_STREAM_ACCOUNT_UPDATE"]


async def _record_reconcile(reconciliations, reason):
    reconciliations.append(reason)
    return {"complete": True}
