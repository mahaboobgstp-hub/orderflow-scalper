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
async def test_service_coalesces_bursty_books_and_processes_latest_snapshot():
    service = StandaloneMomentumSurvivalService()
    await service.start()
    try:
        base = int(time.time() * 1000)
        for index in range(15):
            assert service.ingest_book(make_book(ts=base + index * 1000, mid=100 + index * 0.02))
            assert service.ingest_trade({
                "symbol": "BTCUSDT", "timestamp_ms": base + index * 1000,
                "quantity": 1.0, "buyer_is_maker": False,
            })
        await asyncio.wait_for(service._book_queue.join(), timeout=3)
        status = service.status()
        assert status["architecture"] == "STANDALONE_PARALLEL_SERVICE"
        assert status["received_books"] == 15
        assert status["coalesced_books"] > 0
        assert status["processed_books"] == 1
        assert status["symbols_with_data"] == 1
        assert status["worker_running"] is True
        assert status["queue_depth"] == 0
        assert status["last_processing_ms"] >= 0
        assert status["average_processing_ms"] >= 0
        assert status["last_queue_wait_ms"] >= 0
    finally:
        await service.stop()


@pytest.mark.asyncio
async def test_manual_and_automatic_clients_share_the_same_assessment_interface():
    service = StandaloneMomentumSurvivalService()
    await service.start()
    try:
        service.ingest_book(make_book())
        await asyncio.wait_for(service._book_queue.join(), timeout=3)
        manual_result = await service.assess("BTCUSDT", "BUY")
        automatic_result = await service.assess("BTCUSDT", "BUY")
        # The shared interface must return the same research assessment contract.
        # Generation time and observed data age are expected to differ per request.
        for result in (manual_result, automatic_result):
            result.pop("generated_at_ms", None)
            result.pop("age_ms", None)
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
    service._latest_features["BTCUSDT"] = {
        "price_move_pct": 0.0, "delta_ratio": 0.0, "book_imbalance": 0.0,
        "path_efficiency": 0.0, "spread_pct": 0.01,
    }
    service._latest_event_ms["BTCUSDT"] = int(time.time() * 1000) - 5000
    stale = await service.assess("BTCUSDT", "BUY")
    assert stale["status"] == "STALE_MARKET_DATA"
    assert stale["execution_authorized"] is False


def test_ingestion_is_non_blocking_and_bounded_by_symbol_and_queue_capacity():
    service = StandaloneMomentumSurvivalService(max_symbols=256)
    service._running = True
    for index in range(300):
        symbol = f"T{index:03d}USDT"
        service.ingest_book(make_book(symbol=symbol, ts=100000 + index, mid=100 + index * 0.001))
    assert service._book_queue.qsize() == 256
    assert len(service._known_symbols) == 256
    assert service.status()["dropped_symbols"] == 44


def test_same_symbol_bursts_use_one_queue_slot_and_one_pending_book():
    service = StandaloneMomentumSurvivalService(max_symbols=8)
    service._running = True
    for index in range(300):
        service.ingest_book(make_book(ts=100000 + index, mid=100 + index * 0.001))
    assert service._book_queue.qsize() == 1
    assert len(service._pending_books) == 1
    assert service.status()["coalesced_books"] == 299
    assert service._pending_books["BTCUSDT"]["timestamp_ms"] == 100299


def test_trade_buffers_are_aggregated_into_bounded_second_buckets():
    service = StandaloneMomentumSurvivalService(max_symbols=2, max_trade_buckets_per_symbol=10)
    service._running = True
    for index in range(200):
        service.ingest_trade({
            "symbol": "BTCUSDT", "timestamp_ms": 100000 + index,
            "quantity": 1.0, "buyer_is_maker": False,
        })
    assert len(service._trades["BTCUSDT"]) == 1
    assert service._trades["BTCUSDT"][0][1] == 200.0
    assert len(service._known_symbols) == 1



@pytest.mark.asyncio
async def test_persistence_latency_cannot_block_research_market_worker():
    class SlowRepository:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def save_momentum_survival_sample(self, sample):
            self.started.set()
            await self.release.wait()
            return True

        async def complete_momentum_survival_sample(self, sample):
            self.started.set()
            await self.release.wait()
            return True

    repo = SlowRepository()
    service = StandaloneMomentumSurvivalService(repository=repo)
    await service.start()
    try:
        service._enqueue_persistence("origin", {"id": "sample"})
        await asyncio.wait_for(repo.started.wait(), timeout=1)
        service.ingest_book(make_book())
        await asyncio.wait_for(service._book_queue.join(), timeout=2)
        assert service.status()["processed_books"] == 1
        assert service.status()["persistence_worker_running"] is True
    finally:
        repo.release.set()
        await service.stop()


@pytest.mark.asyncio
async def test_estimator_failure_does_not_stop_service_or_touch_trading_state(monkeypatch):
    service = StandaloneMomentumSurvivalService()
    await service.start()
    try:
        def fail_compute(*args, **kwargs):
            raise RuntimeError("simulated research estimator failure")

        monkeypatch.setattr(service, "_compute_observation", fail_compute)
        service.ingest_book(make_book())
        await asyncio.wait_for(service._book_queue.join(), timeout=2)
        status = service.status()
        assert status["running"] is True
        assert status["worker_running"] is True
        assert status["invalid_events"] == 1
        assert status["last_worker_error"] == "WORKER_RuntimeError"
    finally:
        await service.stop()



def test_research_origin_creation_has_global_and_per_symbol_rate_caps():
    service = StandaloneMomentumSurvivalService()
    features = {
        "price_move_pct": 0.2,
        "delta_ratio": 0.8,
        "book_imbalance": 0.7,
        "path_efficiency": 0.9,
        "spread_pct": 0.01,
    }

    service.engine.mark_candidate = lambda *args, **kwargs: {"candidate": True}

    def compute(symbol, timestamp):
        event = {
            "symbol": symbol, "timestamp_ms": timestamp, "mid": 100.0,
            "spread_pct": 0.01, "bids": [], "asks": [],
        }
        return service._compute_observation(symbol, event, features)[1]

    first = compute("BTCUSDT", 100_000)
    global_limited = compute("ETHUSDT", 103_000)
    symbol_limited = compute("BTCUSDT", 120_000)
    next_allowed = compute("BTCUSDT", 135_000)

    assert first is not None
    assert global_limited is None
    assert symbol_limited is None
    assert next_allowed is not None



@pytest.mark.asyncio
async def test_service_returns_barrier_assessment_without_authorizing_execution():
    service = StandaloneMomentumSurvivalService()
    await service.start()
    try:
        service.ingest_book(make_book())
        await asyncio.wait_for(service._book_queue.join(), timeout=2)
        result = await service.assess(
            "BTCUSDT", "BUY", take_profit_pct=0.5, stop_loss_pct=0.25
        )
        assert result["execution_authorized"] is False
        assert result["mode"] == "SHADOW_ONLY"
        assert result["barrier_assessment"]["status"] == "WARMING_UP"
        assert result["barrier_assessment"]["take_profit_pct"] == 0.5
        assert result["barrier_assessment"]["stop_loss_pct"] == 0.25
    finally:
        await service.stop()



def test_engine_memory_caps_are_applied_exactly_as_configured():
    service = StandaloneMomentumSurvivalService(max_symbols=800)
    assert service.engine.max_samples_per_symbol == 50
    assert service.engine.max_pending_per_symbol == 40
    assert service._book_queue.maxsize == 800
    assert service._persist_queue.maxsize == 256



@pytest.mark.asyncio
async def test_worker_restart_marks_unfinished_origins_incomplete_before_hydration():
    class RecoveryRepository:
        def __init__(self):
            self.expired = False

        async def mark_interrupted_momentum_survival_samples(self):
            self.expired = True
            return 7

        async def load_recent_momentum_survival_samples(self, limit=500):
            assert self.expired is True
            assert limit == 500
            return []

    repository = RecoveryRepository()
    service = StandaloneMomentumSurvivalService(repository=repository)
    await service.start()
    try:
        await asyncio.wait_for(service._hydrate_task, timeout=2)
        status = service.status()
        assert status["interrupted_origins_marked_incomplete"] == 7
        assert status["training_history_loaded"] is True
    finally:
        await service.stop()
