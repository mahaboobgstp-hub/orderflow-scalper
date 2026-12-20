import asyncio

import pytest

from app.execution.binance_demo_client import BinanceDemoClient


@pytest.mark.asyncio
async def test_exchange_info_is_cached_for_repeated_preflight_reads():
    client = BinanceDemoClient()
    calls = 0
    payload = {"symbols": [{"symbol": "BTCUSDT", "status": "TRADING"}]}

    async def fake_public_get(path, params=None, **kwargs):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        assert path == "/fapi/v1/exchangeInfo"
        return payload

    client._public_get = fake_public_get

    first = await client.get_exchange_info()
    second = await client.get_exchange_info()

    assert first is payload
    assert second is payload
    assert calls == 1


@pytest.mark.asyncio
async def test_concurrent_exchange_info_reads_share_one_request():
    client = BinanceDemoClient()
    calls = 0
    payload = {"symbols": [{"symbol": "ETHUSDT", "status": "TRADING"}]}

    async def fake_public_get(path, params=None, **kwargs):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.02)
        return payload

    client._public_get = fake_public_get

    results = await asyncio.gather(
        client.get_exchange_info(),
        client.get_exchange_info(),
        client.get_exchange_info(),
    )

    assert calls == 1
    assert all(result is payload for result in results)


@pytest.mark.asyncio
async def test_exchange_info_cache_is_kept_warm_for_twenty_four_hours():
    client = BinanceDemoClient()
    assert client._exchange_info_cache_ttl_seconds == 86400.0


@pytest.mark.asyncio
async def test_preflight_warmup_primes_metadata_and_server_clock_concurrently():
    client = BinanceDemoClient()
    started = set()
    both_started = asyncio.Event()

    async def warm_metadata():
        started.add("metadata")
        if len(started) == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=0.5)
        return {"symbols": []}

    async def warm_clock(*, timeout_seconds):
        started.add("clock")
        if len(started) == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=0.5)
        return 0

    client.get_exchange_info = warm_metadata
    client._sync_server_time = warm_clock
    await client.warm_preflight()
    assert started == {"metadata", "clock"}
