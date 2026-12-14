import asyncio
import time

from app.services.coin_scanner import CoinMarketScanner


class FakeClient:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


def run(coro):
    return asyncio.run(coro)


def test_stage1_discovers_and_filters_eligible_contracts_without_order_book_calls():
    scanner = CoinMarketScanner(min_quote_volume_usdt=1_000_000)
    calls = []

    async def fake_get(client, path, params=None):
        calls.append(path)
        if path.endswith("/exchangeInfo"):
            return {"symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
                {"symbol": "ETHUSDT", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
                {"symbol": "ETHUSDT_OLD", "status": "BREAK", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
                {"symbol": "SOLUSDC", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDC"},
                {"symbol": "BNBUSDT", "status": "TRADING", "contractType": "CURRENT_QUARTER", "quoteAsset": "USDT"},
            ]}
        if path.endswith("/ticker/24hr"):
            return [
                {"symbol": "BTCUSDT", "lastPrice": "100", "highPrice": "103", "lowPrice": "97",
                 "quoteVolume": "50000000", "count": "50000", "priceChangePercent": "2"},
                {"symbol": "ETHUSDT", "lastPrice": "100", "highPrice": "101", "lowPrice": "99",
                 "quoteVolume": "100000", "count": "500", "priceChangePercent": "0.2"},
            ]
        raise AssertionError(f"Stage 1 must not request market-book data: {path}")

    scanner._get = fake_get
    result = run(scanner.discover_universe())
    assert calls == ["/fapi/v1/exchangeInfo"]
    assert result["universe_count"] == 2
    assert result["symbols"] == ["BTCUSDT", "ETHUSDT"]
    assert result["count"] == result["universe_count"]
    assert result["criteria"]["market_quality_filtering"] == "DEFERRED_TO_STAGE2"
    assert result["refreshed_at_ms"] > 0


def test_stage1_can_publish_zero_eligible_symbols_without_retaining_stale_feed_membership():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    class EmptyScanner:
        async def discover_universe(self):
            return {"symbols": [], "count": 0, "universe_count": 3, "markets": []}

    class RecordingFeeder:
        def __init__(self):
            self.subscriptions = []

        async def set_symbols(self, symbols):
            self.subscriptions.append(list(symbols))

    async def exercise():
        feeder = RecordingFeeder()
        runtime = AutonomousPaperRuntime(EmptyScanner(), None, {}, [], feeder=feeder)
        runtime._feed_subscription_symbols = ("BTCUSDT", "ETHUSDT")
        runtime._running = True
        task = asyncio.create_task(runtime._stage_refresh_loop())
        await asyncio.sleep(0.05)
        runtime._running = False
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert feeder.subscriptions == [[]]
        assert runtime._stage1_error is None
        assert runtime._stage1_universe["symbols"] == []
        assert runtime._stage2_snapshot["markets"] == []

    run(exercise())


def test_stage1_handoff_is_the_only_trigger_for_stage2_feed_membership():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    class ScheduledScanner:
        def __init__(self):
            self.universe_calls = 0
            self.filter_calls = 0

        async def discover_universe(self):
            self.universe_calls += 1
            return {
                "symbols": ["BTCUSDT", "ETHUSDT"],
                "count": 2,
                "universe_count": 10,
                "markets": [
                    {"symbol": "BTCUSDT", "suitability_score": 90},
                    {"symbol": "ETHUSDT", "suitability_score": 85},
                ],
            }

        async def filter_universe(self, universe):
            self.filter_calls += 1
            return {
                "scanner": "stage2_market_eligibility", "universe_count": 10,
                "symbols": ["BTCUSDT"], "markets": [{"symbol": "BTCUSDT", "spread_pct": 0.01}],
                "candidate_count": 1, "selected_count": 1, "rejection_counts": {},
            }

    class RecordingFeeder:
        def __init__(self):
            self.subscriptions = []

        async def set_symbols(self, symbols):
            self.subscriptions.append(list(symbols))

    async def exercise():
        scanner = ScheduledScanner()
        feeder = RecordingFeeder()
        runtime = AutonomousPaperRuntime(scanner, None, {"min_suitability_score": 70}, [], feeder=feeder)
        runtime._running = True
        task = asyncio.create_task(runtime._stage_refresh_loop())
        await asyncio.sleep(0.05)
        runtime._running = False
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert scanner.universe_calls == 1
        assert scanner.filter_calls == 1
        assert feeder.subscriptions == [["BTCUSDT"]]
        assert runtime._stage1_interval_seconds == 3 * 60 * 60
        assert runtime._stage2_interval_seconds == 3 * 60
        assert runtime._stage1_last_success_at is not None
        assert runtime._stage2_last_success_at is not None
        assert runtime._stage2_snapshot["universe_count"] == 10
        assert runtime._stage2_snapshot["symbols"] == ["BTCUSDT"]
        assert runtime._stage1_universe["count"] == 2
        assert runtime._stage1_universe["symbols"] == ["BTCUSDT", "ETHUSDT"]
        assert runtime._stage2_next_due_monotonic > 0

    run(exercise())




def test_stage2_subscription_failure_obeys_retry_backoff():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    class Scanner:
        async def discover_universe(self):
            return {
                "symbols": ["BTCUSDT"], "count": 1, "universe_count": 1,
                "markets": [{"symbol": "BTCUSDT"}],
            }

        async def filter_universe(self, universe):
            return {"symbols": ["BTCUSDT"], "markets": [{"symbol": "BTCUSDT"}],
                    "universe_count": 1, "candidate_count": 1}

    class FailingFeeder:
        def __init__(self):
            self.attempts = 0

        async def set_symbols(self, symbols):
            self.attempts += 1
            raise RuntimeError("simulated subscription-control failure")

    async def exercise():
        feeder = FailingFeeder()
        runtime = AutonomousPaperRuntime(Scanner(), None, {}, [], feeder=feeder)
        runtime._running = True
        task = asyncio.create_task(runtime._stage_refresh_loop())
        await asyncio.sleep(0.1)
        runtime._running = False
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert feeder.attempts == 1
        assert runtime._stage2_error is not None
        assert runtime._stage2_next_due_monotonic > 0

    run(exercise())


def test_stage2_event_driven_status_has_no_fake_next_scan_timestamp():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    runtime = AutonomousPaperRuntime(None, None, {}, [])
    runtime._stage2_last_success_at = 123.0
    runtime._stage2_next_due_monotonic = None
    status = runtime.status()
    assert status["pipeline"]["stage2_eligibility"]["refresh_mode"] == "STAGE2_MARKET_FILTERS_EVERY_180_SECONDS"
    assert status["pipeline"]["stage2_eligibility"]["next_scan_at"] is None


def test_stage4_handoff_is_bounded_and_does_not_await_execution():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    runtime = AutonomousPaperRuntime(None, None, {"same_symbol_cooldown_seconds": 120}, [])
    runtime.demo_execution_callback = None
    runtime._execution_queue = asyncio.Queue(maxsize=1)
    runtime._execution_symbols_inflight = set()
    candidate = {"symbol": "BTCUSDT", "status": "ELIGIBLE_DEMO_CANDIDATE"}
    result = {"symbol": "BTCUSDT", "decision": "BUY"}
    assert runtime._enqueue_stage4_execution(candidate, result) is True
    assert result["demo_execution"]["status"] == "PENDING"
    assert runtime._execution_queue.qsize() == 1
    # A duplicate signal for the same symbol is not enqueued twice.
    duplicate = {"symbol": "BTCUSDT", "decision": "BUY"}
    assert runtime._enqueue_stage4_execution(candidate, duplicate) is False
    assert runtime._execution_queue.qsize() == 1
    assert duplicate["demo_execution"]["status"] == "ALREADY_QUEUED_OR_IN_PROGRESS"
    # A full queue explicitly defers the signal without placing an order.
    runtime._execution_symbols_inflight.clear()
    deferred = {"symbol": "ETHUSDT", "decision": "BUY"}
    assert runtime._enqueue_stage4_execution(
        {"symbol": "ETHUSDT", "status": "ELIGIBLE_DEMO_CANDIDATE"}, deferred
    ) is False
    assert deferred["demo_execution"]["status"] == "DEFERRED"
    assert runtime._execution_queue.qsize() == 1

def test_stage4_pending_signals_are_discarded_at_session_boundary():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    runtime = AutonomousPaperRuntime(None, None, {}, [])
    runtime._execution_queue = asyncio.Queue(maxsize=2)
    runtime._execution_symbols_inflight = {"SOLUSDT"}
    result = {"symbol": "ETHUSDT", "decision": "BUY"}
    candidate = {"symbol": "ETHUSDT", "status": "ELIGIBLE_DEMO_CANDIDATE"}
    assert runtime._enqueue_stage4_execution(candidate, result) is True

    runtime._discard_pending_stage4("Session ended before execution")

    assert runtime._execution_queue.empty()
    assert runtime._execution_symbols_inflight == {"SOLUSDT"}
    assert result["demo_execution"]["status"] == "CANCELLED_NOT_SUBMITTED"


def test_stage4_worker_cancellation_marks_exchange_outcome_unknown():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    async def scenario():
        started = asyncio.Event()
        never_finish = asyncio.Event()
        runtime = AutonomousPaperRuntime(None, None, {}, [])

        async def callback(candidate, config):
            started.set()
            await never_finish.wait()
            return {"status": "PROTECTED_DEMO_POSITION"}

        runtime.demo_execution_callback = callback
        runtime._running = True
        result = {"symbol": "SOLUSDT", "decision": "BUY"}
        runtime._enqueue_stage4_execution(
            {"symbol":"SOLUSDT","status":"ELIGIBLE_DEMO_CANDIDATE","expires_at_ms":int(time.time()*1000)+60_000}, result
        )
        worker = asyncio.create_task(runtime._execution_worker())
        await started.wait()
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass
        assert result["demo_execution"]["status"] == "INTERRUPTED_UNKNOWN"
        assert "reservation-scoped verification" in result["demo_execution"]["reason"]
        assert "SOLUSDT" not in runtime._execution_symbols_inflight

    run(scenario())



def test_stage2_applies_all_five_market_filters_and_reports_rejections(monkeypatch):
    scanner = CoinMarketScanner(
        min_quote_volume_usdt=5_000_000,
        max_spread_pct=0.12,
        min_24h_range_pct=1.0,
        max_24h_range_pct=35.0,
        min_suitability_score=70,
    )
    tickers = []
    books = []
    cases = [
        ("PASSUSDT", 20_000_000, 102, 98, 99.99, 100.01, 100_000, 2),
        ("LOWVOLUSDT", 4_000_000, 102, 98, 99.99, 100.01, 100_000, 2),
        ("WIDESPREADUSDT", 20_000_000, 102, 98, 99, 101, 100_000, 2),
        ("LOWRANGEUSDT", 20_000_000, 100.2, 99.8, 99.99, 100.01, 100_000, 2),
        ("HIGHRANGEUSDT", 20_000_000, 120, 80, 99.99, 100.01, 100_000, 2),
        ("LOWSCOREUSDT", 5_000_000, 101, 99, 99.99, 100.01, 0, -10),
    ]
    for symbol, volume, high, low, bid, ask, count, change in cases:
        tickers.append({"symbol": symbol, "lastPrice": "100", "highPrice": str(high),
            "lowPrice": str(low), "quoteVolume": str(volume), "count": str(count),
            "priceChangePercent": str(change)})
        books.append({"symbol": symbol, "bidPrice": str(bid), "askPrice": str(ask)})

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False

    monkeypatch.setattr("app.services.coin_scanner.httpx.AsyncClient", FakeAsyncClient)

    async def fake_get(client, path, params=None):
        if path.endswith("/ticker/24hr"): return tickers
        if path.endswith("/ticker/bookTicker"): return books
        if path.endswith("/klines"):
            now = int(__import__("time").time() * 1000)
            return [[now - (60-i)*60_000, "100", "101", "99", "100.5", "10",
                     now - (60-i)*60_000 + 59_999] for i in range(60)]
        raise AssertionError(path)

    scanner._get = fake_get
    result = run(scanner.filter_universe({"symbols": [row[0] for row in cases]}))
    assert result["symbols"] == ["PASSUSDT"]
    assert result["markets"][0]["spread_pct"] == 0.02
    assert len(result["markets"][0]["candles_1m"]) == 60
    assert result["candle_history_count"] == 1
    assert result["candle_history_missing_count"] == 0
    assert result["rejection_counts"] == {
        "low_24h_quote_volume": 1,
        "spread_too_wide": 1,
        "daily_range_below_minimum": 1,
        "daily_range_above_maximum": 1,
        "suitability_below_minimum": 1,
    }


def test_stage4_starts_ten_workers_and_runs_ten_distinct_symbols_concurrently():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    async def exercise():
        runtime = AutonomousPaperRuntime(None, None, {}, [])
        runtime._running = True
        runtime._queue_decision_persistence = lambda rows: None
        started_symbols = set()
        all_started = asyncio.Event()
        release = asyncio.Event()

        async def callback(candidate, config):
            started_symbols.add(candidate["symbol"])
            if len(started_symbols) == 10:
                all_started.set()
            await release.wait()
            return {"status": "PROTECTED_DEMO_POSITION"}

        runtime.demo_execution_callback = callback
        now_ms = int(time.time() * 1000)
        for index in range(10):
            symbol = f"COIN{index}USDT"
            candidate = {
                "candidate_id": f"candidate-{index}",
                "symbol": symbol,
                "status": "ELIGIBLE_DEMO_CANDIDATE",
                "created_at_ms": now_ms,
                "expires_at_ms": now_ms + 60_000,
            }
            assert runtime._enqueue_stage4_execution(candidate, {"symbol": symbol, "decision": "BUY"})

        runtime._start_stage4_workers()
        await asyncio.wait_for(all_started.wait(), timeout=1.0)
        assert started_symbols == {f"COIN{index}USDT" for index in range(10)}
        assert sum(not task.done() for task in runtime._execution_worker_tasks) == 10
        assert sum(state["state"] == "BUSY" for state in runtime._stage4_worker_runtime.values()) == 10
        assert runtime._execution_queue.qsize() == 0

        release.set()
        await asyncio.wait_for(runtime._execution_queue.join(), timeout=1.0)
        assert all(state["last_execution_ms"] is not None for state in runtime._stage4_worker_runtime.values())
        runtime._running = False
        for task in runtime._execution_worker_tasks:
            task.cancel()
        await asyncio.gather(*runtime._execution_worker_tasks, return_exceptions=True)

    run(exercise())


def test_stage4_worker_telemetry_reports_active_busy_idle_and_queue_state():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    async def exercise():
        runtime = AutonomousPaperRuntime(None, None, {}, [])
        release = asyncio.Event()

        async def worker_placeholder():
            await release.wait()

        runtime._execution_worker_tasks = [
            asyncio.create_task(worker_placeholder()) for _ in range(10)
        ]
        runtime._stage4_worker_runtime = {
            worker_id: {"state": "BUSY" if worker_id < 3 else "IDLE",
                        "last_queue_wait_ms": 1.25 if worker_id < 3 else None}
            for worker_id in range(10)
        }
        snapshot = runtime._stage4_worker_snapshot()
        assert snapshot["configured_workers"] == 10
        assert snapshot["active_worker_tasks"] == 10
        assert snapshot["busy_workers"] == 3
        assert snapshot["idle_workers"] == 7
        assert snapshot["queue_depth"] == 0
        assert snapshot["queue_capacity"] == 100
        assert len(snapshot["workers"]) == 10

        release.set()
        await asyncio.gather(*runtime._execution_worker_tasks)

    run(exercise())
