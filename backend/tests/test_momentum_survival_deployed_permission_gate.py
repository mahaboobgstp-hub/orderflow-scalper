"""Permission revocation tests for the separately deployed Momentum Survival service."""
import asyncio

import pytest

from app.momentum_survival_executor import IndependentMomentumSurvivalExecutor


class FakeBinance:
    def __init__(self):
        self.position_reads = 0
        self.close_calls = []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def get_position_risk(self, *, symbol=None):
        self.position_reads += 1
        self.entered.set()
        await self.release.wait()
        return [{"symbol": "BTCUSDT", "positionAmt": "1", "entryPrice": "100"}]

    async def close_position_market_order(self, **kwargs):
        self.close_calls.append(kwargs)
        return {"orderId": "should-not-submit"}


@pytest.mark.asyncio
async def test_deployed_momentum_disabled_blocks_close_before_binance_read():
    client = FakeBinance()
    executor = IndependentMomentumSurvivalExecutor(client)
    result = await executor._close(
        {"symbol": "BTCUSDT", "side": "BUY", "entry_price": 100},
        {"reason": "disabled-test"},
    )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXECUTOR_DISABLED"
    assert client.position_reads == 0
    assert client.close_calls == []


@pytest.mark.asyncio
async def test_deployed_momentum_uncheck_during_binance_read_blocks_close():
    client = FakeBinance()
    executor = IndependentMomentumSurvivalExecutor(client)
    executor.enabled = True
    task = asyncio.create_task(executor._close(
        {"symbol": "BTCUSDT", "side": "BUY", "entry_price": 100},
        {"reason": "permission-race-test"},
    ))
    await client.entered.wait()
    executor.enabled = False
    client.release.set()
    result = await task

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXECUTOR_DISABLED_BEFORE_SUBMISSION"
    assert client.position_reads == 1
    assert client.close_calls == []
