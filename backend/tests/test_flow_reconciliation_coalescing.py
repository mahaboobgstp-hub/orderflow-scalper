import asyncio

import pytest

from app.execution.independent_flow_engine import IndependentFlowExecutionEngine


@pytest.mark.asyncio
async def test_concurrent_flow_reconciliation_requests_share_snapshot_and_one_trailing_refresh():
    started = asyncio.Event()
    release = asyncio.Event()

    class Client:
        base_url = "https://demo-fapi.binance.com"

        def __init__(self):
            self.position_reads = 0

        async def get_position_risk(self):
            self.position_reads += 1
            if self.position_reads == 1:
                started.set()
                await release.wait()
            return []

    client = Client()
    engine = IndependentFlowExecutionEngine(client, object())

    first = asyncio.create_task(engine.reconcile_exchange_positions(source="periodic_loop"))
    await started.wait()
    second = asyncio.create_task(engine.reconcile_exchange_positions(source="private_order_event"))
    third = asyncio.create_task(engine.reconcile_exchange_positions(source="private_order_event"))
    await asyncio.sleep(0)
    release.set()

    results = await asyncio.gather(first, second, third)

    assert results == [{}, {}, {}]
    # The overlapping event requests collapse into one trailing refresh rather
    # than causing two additional serialized full-account REST reads.
    assert client.position_reads == 2
    assert engine._reconciliation_task is None
    assert engine._reconciliation_coalesced_requests == 2


@pytest.mark.asyncio
async def test_sequential_flow_reconciliation_requests_each_get_fresh_snapshot():
    class Client:
        base_url = "https://demo-fapi.binance.com"

        def __init__(self):
            self.position_reads = 0

        async def get_position_risk(self):
            self.position_reads += 1
            return []

    client = Client()
    engine = IndependentFlowExecutionEngine(client, object())

    await engine.reconcile_exchange_positions(source="periodic_loop")
    await engine.reconcile_exchange_positions(source="private_order_event")

    assert client.position_reads == 2
