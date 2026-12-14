import asyncio
import time

import pytest

from app.services.momentum_survival_standalone import StandaloneMomentumSurvivalService


def make_book(symbol="BTCUSDT", ts=None, mid=100.0, bid_qty=8.0, ask_qty=2.0):
    ts = int(time.time() * 1000) if ts is None else ts
    return {
        "symbol": symbol, "received_at_ms": ts,
        "bids": [[mid - 0.01, bid_qty], [mid - 0.02, bid_qty]],
        "asks": [[mid + 0.01, ask_qty], [mid + 0.02, ask_qty]],
    }


@pytest.mark.asyncio
async def test_standalone_service_ingests_market_data_without_stage_runtime():
    service = StandaloneMomentumSurvivalService()
    await service.start()
    try:
        base = int(time.time() * 1000)
        for index in range(15):
            assert service.ingest_book(make_book(ts=base + index * 1000, mid=100 + index * 0.02))
            service.ingest_trade({
                "symbol": "BTCUSDT", "timestamp_ms": base + index * 1000,
                "quantity": 1.0, "buyer_is_maker": False,
            })
        await asyncio.wait_for(service.queue.join(), timeout=3)
        status = service.status()
        assert status["architecture"] == "STANDALONE_PARALLEL_SERVICE"
        assert status["processed_events"] >= 15
        assert status["symbols_with_data"] == 1
        assert status["worker_running"] is True
    finally:
        await service.stop()


@pytest.mark.asyncio
async def test_manual_and_automatic_clients_share_the_same_assessment_interface():
    service = StandaloneMomentumSurvivalService()
    await service.start()
    try:
        base = int(time.time() * 1000)
        for index in range(4):
            service.ingest_book(make_book(ts=base + index * 1000, mid=100 + index * 0.01))
        await asyncio.wait_for(service.queue.join(), timeout=3)
        manual_result = await service.assess("BTCUSDT", "BUY")
        automatic_result = await service.assess("BTCUSDT", "BUY")
        assert manual_result == automatic_result
        assert manual_result["engine"] == "momentum_survival"
        assert manual_result["mode"] == "SHADOW_ONLY"
        assert manual_result["execution_authorized"] is False
    finally:
        await service.stop()


@pytest.mark.asyncio
async def test_assessment_fails_closed_when_market_data_is_missing_or_stale():
    service = StandaloneMomentumSurvivalService(max_event_age_ms=1000)
    missing = await service.assess("BTCUSDT", "BUY")
    assert missing["status"] == "NO_LIVE_MARKET_DATA"
    await service.start()
    try:
        service.ingest_book(make_book(ts=int(time.time() * 1000) - 5000))
        await asyncio.wait_for(service.queue.join(), timeout=3)
        stale = await service.assess("BTCUSDT", "BUY")
        assert stale["status"] == "STALE_MARKET_DATA"
        assert stale["execution_authorized"] is False
    finally:
        await service.stop()


def test_ingestion_is_non_blocking_and_bounded():
    service = StandaloneMomentumSurvivalService(queue_capacity=256)
    service._running = True
    service.queue = asyncio.Queue(maxsize=256)
    for index in range(300):
        service.ingest_book(make_book(ts=100000 + index, mid=100 + index * 0.001))
    assert service.queue.qsize() == 256
    assert service.status()["dropped_events"] == 44
