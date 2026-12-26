import pytest

from app.execution.binance_percentage_executor import BinancePercentageExecutor


class FakeBinance:
    def __init__(self, amount="1", bid="10.7", ask="10.71"):
        self.amount = amount
        self.bid = bid
        self.ask = ask
        self.close_calls = []
        self.position_reads = 0
        self.order_reads = 0
        self.orders = [{
            "symbol": "BTCUSDT", "side": "SELL",
            "type": "TAKE_PROFIT_MARKET", "stopPrice": "11", "status": "NEW",
        }]

    async def get_position_risk(self, *, symbol=None):
        self.position_reads += 1
        return [{"symbol": "BTCUSDT", "positionAmt": self.amount, "entryPrice": "10"}]

    async def get_all_open_orders(self):
        self.order_reads += 1
        return self.orders

    async def get_book_ticker(self, symbol):
        return {"bidPrice": self.bid, "askPrice": self.ask}

    async def get_position_mode(self):
        return {"dualSidePosition": False}

    async def close_position_market_order(self, **kwargs):
        self.close_calls.append(kwargs)
        self.amount = "0"
        return {"orderId": "percentage-close-1", "status": "FILLED"}


@pytest.mark.asyncio
async def test_reconcile_discovers_position_and_original_binance_tp():
    client = FakeBinance(bid="10.69")
    executor = BinancePercentageExecutor(client)
    executor.configure(enabled=True)
    result = await executor.reconcile()
    row = result["positions"][0]
    assert row["entry_price"] == 10
    assert row["take_profit_price"] == 11
    assert row["trigger_price"] == pytest.approx(10.7)
    assert row["status"] == "MONITORING"


@pytest.mark.asyncio
async def test_70_percent_progress_closes_and_verifies_binance_position():
    client = FakeBinance(bid="10.70")
    executor = BinancePercentageExecutor(client)
    executor.configure(enabled=True, target_progress_pct=70)
    await executor.reconcile()
    row = await executor.evaluate_position("BTCUSDT:BUY")
    assert row["status"] == "CLOSED_VERIFIED"
    assert row["verified_flat"] is True
    assert len(client.close_calls) == 1
    assert client.close_calls[0]["side"] == "SELL"
    assert client.close_calls[0]["quantity"] == 1
    assert client.close_calls[0]["client_order_id"].startswith("pct")


@pytest.mark.asyncio
async def test_disabled_executor_does_not_reconcile_or_submit_close():
    client = FakeBinance(bid="11.1")
    executor = BinancePercentageExecutor(client)
    result = await executor.reconcile()
    assert result["status"] == "DISABLED"
    assert client.position_reads == 0
    assert client.order_reads == 0
    assert client.close_calls == []


@pytest.mark.asyncio
async def test_position_without_unique_take_profit_is_not_closed():
    client = FakeBinance(bid="11.1")
    client.orders = []
    executor = BinancePercentageExecutor(client)
    executor.configure(enabled=True)
    await executor.reconcile()
    row = executor.status()["positions"][0]
    assert row["status"] == "WAITING_FOR_TP"
    assert row["trigger_price"] is None
    assert client.close_calls == []


@pytest.mark.asyncio
async def test_already_flat_position_is_not_submitted_again():
    client = FakeBinance(amount="0", bid="11.1")
    executor = BinancePercentageExecutor(client)
    executor.configure(enabled=True)
    await executor.reconcile()
    assert executor.status()["active_positions"] == 0
    assert client.close_calls == []



@pytest.mark.asyncio
async def test_unchecking_percentage_during_position_read_blocks_close():
    import asyncio

    entered = asyncio.Event()
    release = asyncio.Event()

    class DelayedBinance(FakeBinance):
        async def get_position_risk(self, *, symbol=None):
            if symbol is not None:
                entered.set()
                await release.wait()
            return await super().get_position_risk(symbol=symbol)

    client = DelayedBinance(bid="10.70")
    executor = BinancePercentageExecutor(client)
    executor.configure(enabled=True, target_progress_pct=70)
    await executor.reconcile()
    task = asyncio.create_task(executor.evaluate_position("BTCUSDT:BUY"))
    await entered.wait()
    executor.configure(enabled=False)
    release.set()
    result = await task

    assert result["status"] == "MONITORING"
    assert client.close_calls == []
