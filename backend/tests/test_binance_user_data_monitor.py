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


@pytest.mark.asyncio
async def test_algo_update_diagnostics_log_reason_and_current_ao_schema(caplog):
    class Client:
        pass

    monitor = BinanceDemoUserDataMonitor(client=Client())
    event = {
        "e": "ALGO_UPDATE", "E": 1234, "T": 1233, "fs": "UM",
        "ao": {
            "s": "BTCUSDT", "caid": "flowxsl123", "aid": 456,
            "at": "CONDITIONAL", "o": "STOP_MARKET", "X": "EXPIRED",
            "S": "SELL", "ps": "BOTH", "tp": "99.0", "p": "99.0",
            "wt": "MARK_PRICE", "cp": True, "R": False, "ai": "",
            "ap": "0", "aq": "0", "act": "0", "tt": 0,
            "rm": "Reduce Only reject", "ia": False,
        },
    }
    with caplog.at_level("INFO"):
        await monitor._handle_event(event)

    line = next(record.getMessage() for record in caplog.records
                if "BINANCE_ALGO_UPDATE_DIAGNOSTICS" in record.getMessage())
    assert "symbol=BTCUSDT" in line
    assert "status=EXPIRED" in line
    assert "failure_reason=Reduce Only reject" in line
    assert "working_type=MARK_PRICE" in line
    assert "flowxsl123" in line


@pytest.mark.asyncio
async def test_algo_update_diagnostics_support_legacy_o_payload(caplog):
    class Client:
        pass

    monitor = BinanceDemoUserDataMonitor(client=Client())
    with caplog.at_level("INFO"):
        await monitor._handle_event({
            "e": "ALGO_UPDATE", "E": 10,
            "o": {"s": "ETHUSDT", "X": "CANCELED", "rm": "operator request"},
        })
    assert any(
        "BINANCE_ALGO_UPDATE_DIAGNOSTICS" in record.getMessage()
        and "failure_reason=operator request" in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.asyncio
async def test_current_ao_algo_event_is_normalized_for_engine_callback():
    calls = []

    class Client:
        pass

    async def process_algo(event):
        calls.append(event)

    monitor = BinanceDemoUserDataMonitor(client=Client(), on_algo_event=process_algo)
    await monitor._handle_event({
        "e": "ALGO_UPDATE", "E": 100,
        "ao": {"s": "BTCUSDT", "caid": "flowxsl123", "X": "EXPIRED"},
    })

    assert len(calls) == 1
    assert calls[0]["o"]["s"] == "BTCUSDT"
    assert calls[0]["o"]["caid"] == "flowxsl123"
