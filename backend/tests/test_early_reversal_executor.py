import asyncio

import pytest

from app.execution.early_reversal_executor import IndependentEarlyReversalExecutor


class FakeFeeder:
    def __init__(self):
        self.symbols = None

    async def set_symbols(self, symbols):
        self.symbols = list(symbols)


class FakeBinance:
    def __init__(self, amount="1"):
        self.amount = amount
        self.close_calls = []

    async def get_position_risk(self, *, symbol=None):
        rows = [{"symbol": "BTCUSDT", "positionAmt": self.amount, "entryPrice": "100"}]
        return [row for row in rows if symbol is None or row["symbol"] == symbol]

    async def close_position_market_order(self, **kwargs):
        self.close_calls.append(kwargs)
        self.amount = "0"
        return {"orderId": "early-reversal-1", "status": "FILLED"}


@pytest.mark.asyncio
async def test_disabled_executor_does_not_reconcile_or_close():
    client = FakeBinance()
    executor = IndependentEarlyReversalExecutor(client)
    feeder = FakeFeeder()
    executor.feeder = feeder
    assert client.close_calls == []
    assert executor.status()["enabled"] is False


def make_confirmed_executor(amount="1"):
    client = FakeBinance(amount)
    executor = IndependentEarlyReversalExecutor(client)
    executor.configure(enabled=True)
    now = 10_000
    executor.ingest_book({
        "symbol": "BTCUSDT", "received_at_ms": now,
        "bids": [[99.9, 1], [99.8, 1]], "asks": [[100.0, 10], [100.1, 10]],
    })
    # buyer_is_maker=True represents aggressive sells.
    for index in range(6):
        executor.ingest_trade({"s": "BTCUSDT", "T": now - index * 10,
                               "q": 2, "m": True})
    return executor, client, now


def test_buy_reversal_requires_fresh_opposing_flow_and_book():
    executor, _, now = make_confirmed_executor("1")
    confirmed, evidence = executor._opposing_evidence("BTCUSDT", "BUY", now)
    assert confirmed is True
    assert evidence["reason"] == "OPPOSING_FLOW_CONFIRMED"


def test_sell_position_does_not_treat_sell_flow_as_opposing():
    executor, _, now = make_confirmed_executor("-1")
    confirmed, _ = executor._opposing_evidence("BTCUSDT", "SELL", now)
    assert confirmed is False


def test_stale_book_is_not_reversal_confirmation():
    executor, _, now = make_confirmed_executor("1")
    confirmed, evidence = executor._opposing_evidence("BTCUSDT", "BUY", now + 5000)
    assert confirmed is False
    assert evidence["reason"] == "BOOK_STALE_OR_MISSING"


@pytest.mark.asyncio
async def test_close_uses_reduce_only_client_and_verifies_flat():
    executor, client, _ = make_confirmed_executor("1")
    result = await executor._close("BTCUSDT", {"reason": "test"})
    assert result["status"] == "CLOSED_VERIFIED"
    assert result["verified_flat"] is True
    assert len(client.close_calls) == 1
    assert client.close_calls[0]["side"] == "SELL"
    assert client.close_calls[0]["quantity"] == 1


@pytest.mark.asyncio
async def test_unchecking_early_reversal_during_binance_read_blocks_close():
    entered = asyncio.Event()
    release = asyncio.Event()

    class DelayedBinance(FakeBinance):
        async def get_position_risk(self, *, symbol=None):
            entered.set()
            await release.wait()
            return await super().get_position_risk(symbol=symbol)

    client = DelayedBinance()
    executor = IndependentEarlyReversalExecutor(client)
    executor.configure(enabled=True)
    task = asyncio.create_task(executor._close("BTCUSDT", {"reason": "race-test"}))
    await entered.wait()
    executor.configure(enabled=False)
    release.set()
    result = await task

    assert result["status"] == "DISABLED"
    assert result["reason"] == "EXECUTOR_DISABLED_BEFORE_SUBMISSION"
    assert client.close_calls == []
