import pytest

from app.execution.exchange_timer_executor import ExchangeTimerExecutor


class FakeBinance:
    def __init__(self, amount="1"):
        self.amount = amount
        self.close_calls = []
        self.mode = {"dualSidePosition": False}
        self.close_error = None

    async def get_position_mode(self):
        return self.mode

    async def get_position_risk(self, *, symbol):
        return [{"symbol": symbol, "positionAmt": self.amount}]

    async def close_position_market_order(self, **kwargs):
        self.close_calls.append(kwargs)
        if self.close_error:
            raise self.close_error
        self.amount = "0"
        return {"orderId": "timer-close-1", "status": "FILLED"}


def registered(executor, trade_id="entry-1"):
    return executor.register_fill(
        trade_id=trade_id, symbol="BTCUSDT", side="BUY",
        quantity=1, entry_price=100, filled_at_ms=1000,
    )


@pytest.mark.asyncio
async def test_timer_disabled_by_default_does_not_register_or_close():
    client = FakeBinance()
    executor = ExchangeTimerExecutor(client)
    result = registered(executor)
    assert result["status"] == "DISABLED"
    assert executor.status()["registered_positions"] == 0
    assert client.close_calls == []


@pytest.mark.asyncio
async def test_due_timer_submits_reduce_only_close_and_verifies_flat():
    client = FakeBinance()
    executor = ExchangeTimerExecutor(client)
    executor.configure(enabled=True, duration_seconds=10)
    registered(executor)
    result = await executor.execute_due("entry-1", now_ms=11000)
    assert result["status"] == "CLOSED_VERIFIED"
    assert result["verified_flat"] is True
    assert len(client.close_calls) == 1
    assert client.close_calls[0]["quantity"] == 1
    assert client.close_calls[0]["side"] == "SELL"
    assert client.close_calls[0]["client_order_id"].startswith("tmr")


@pytest.mark.asyncio
async def test_position_closed_manually_before_timer_is_not_submitted_again():
    client = FakeBinance(amount="0")
    executor = ExchangeTimerExecutor(client)
    executor.configure(enabled=True)
    registered(executor)
    result = await executor.execute_due("entry-1", now_ms=12000)
    assert result["status"] == "CLOSED_EXTERNALLY"
    assert client.close_calls == []


@pytest.mark.asyncio
async def test_timer_rejects_hedge_mode_without_sending_close():
    client = FakeBinance()
    client.mode = {"dualSidePosition": True}
    executor = ExchangeTimerExecutor(client)
    executor.configure(enabled=True)
    registered(executor)
    result = await executor.execute_due("entry-1", now_ms=12000)
    assert result["status"] == "CLOSE_FAILED"
    assert "One-way Mode" in result["last_error"]
    assert client.close_calls == []


@pytest.mark.asyncio
async def test_timer_does_not_close_opposite_direction_position():
    client = FakeBinance(amount="-1")
    executor = ExchangeTimerExecutor(client)
    executor.configure(enabled=True)
    registered(executor)
    result = await executor.execute_due("entry-1", now_ms=12000)
    assert result["status"] == "CLOSE_FAILED"
    assert "direction differs" in result["last_error"]
    assert client.close_calls == []


@pytest.mark.asyncio
async def test_repeated_due_tick_does_not_duplicate_verified_close():
    client = FakeBinance()
    executor = ExchangeTimerExecutor(client)
    executor.configure(enabled=True)
    registered(executor)
    first = await executor.execute_due("entry-1", now_ms=12000)
    second = await executor.execute_due("entry-1", now_ms=13000)
    assert first["status"] == second["status"] == "CLOSED_VERIFIED"
    assert len(client.close_calls) == 1


@pytest.mark.asyncio
async def test_disabling_timer_disarms_pending_deadlines_even_after_reenable():
    client = FakeBinance()
    executor = ExchangeTimerExecutor(client)
    executor.configure(enabled=True, duration_seconds=10)
    registered(executor)
    executor.configure(enabled=False)
    executor.configure(enabled=True)
    result = await executor.execute_due("entry-1", now_ms=12000)
    assert result["status"] == "DISARMED"
    assert client.close_calls == []



@pytest.mark.asyncio
async def test_unchecking_timer_during_binance_read_blocks_close():
    import asyncio

    entered = asyncio.Event()
    release = asyncio.Event()

    class DelayedBinance(FakeBinance):
        async def get_position_risk(self, *, symbol):
            entered.set()
            await release.wait()
            return await super().get_position_risk(symbol=symbol)

    client = DelayedBinance()
    executor = ExchangeTimerExecutor(client)
    executor.configure(enabled=True, duration_seconds=1)
    registered(executor)
    task = asyncio.create_task(executor.execute_due("entry-1", now_ms=2000))
    await entered.wait()
    executor.configure(enabled=False)
    release.set()
    result = await task

    assert result["status"] == "DISARMED"
    assert result["disarm_reason"] == "EXECUTOR_DISABLED_BEFORE_SUBMISSION"
    assert client.close_calls == []
