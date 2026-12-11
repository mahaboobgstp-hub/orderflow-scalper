import asyncio

from app.services.coin_scanner import CoinMarketScanner


class FakeClient:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


def run(coro):
    return asyncio.run(coro)


def test_stage1_discovers_only_trading_usdt_perpetual_contracts():
    scanner = CoinMarketScanner()
    async def fake_get(client, path, params=None):
        return {"symbols": [
            {"symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
            {"symbol": "ETHUSDT", "status": "TRADING", "contractType": "CURRENT_QUARTER", "quoteAsset": "USDT"},
            {"symbol": "SOLUSDC", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDC"},
            {"symbol": "OLDUSDT", "status": "BREAK", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
        ]}
    scanner._get = fake_get
    result = run(scanner.discover_universe())
    assert result["symbols"] == ["BTCUSDT"]
    assert result["count"] == 1
    assert result["refreshed_at_ms"] > 0


def test_stage2_uses_bulk_tickers_and_returns_eligible_pairs_without_klines():
    scanner = CoinMarketScanner(min_quote_volume_usdt=1_000_000)
    calls = []
    async def fake_get(client, path, params=None):
        calls.append(path)
        if path.endswith("/ticker/24hr"):
            return [{"symbol": "BTCUSDT", "lastPrice": "100", "highPrice": "103",
                     "lowPrice": "97", "quoteVolume": "50000000", "count": "50000",
                     "priceChangePercent": "2"}]
        if path.endswith("/ticker/bookTicker"):
            # A wide spread is reported for Stage 3 to validate against current feed;
            # Stage 2 must not discard a pair on this fast-changing condition.
            return [{"symbol": "BTCUSDT", "bidPrice": "99", "askPrice": "101"}]
        raise AssertionError(f"Unexpected REST request: {path}")
    scanner._get = fake_get
    result = run(scanner.filter_universe({"symbols": ["BTCUSDT"], "count": 1}))
    assert calls == ["/fapi/v1/ticker/24hr", "/fapi/v1/ticker/bookTicker"]
    assert result["universe_count"] == 1
    assert result["total_symbols_scanned"] == 1
    assert result["candidate_count"] == 1
    assert result["markets"][0]["symbol"] == "BTCUSDT"
    assert result["markets"][0]["spread_pct"] > scanner.max_spread_pct
    assert result["markets"][0]["status"] == "CANDIDATE"


def test_stage_refresh_runs_outside_stage3_and_uses_independent_intervals():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime

    class ScheduledScanner:
        def __init__(self):
            self.universe_calls = 0
            self.eligibility_calls = 0

        async def discover_universe(self):
            self.universe_calls += 1
            return {"symbols": ["BTCUSDT", "ETHUSDT"], "count": 2}

        async def filter_universe(self, universe):
            self.eligibility_calls += 1
            return {"markets": [{"symbol": "BTCUSDT"}], "universe_count": universe["count"]}

    async def exercise():
        scanner = ScheduledScanner()
        runtime = AutonomousPaperRuntime(scanner, None, {}, [])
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
        assert scanner.eligibility_calls == 1
        assert runtime._stage1_interval_seconds == 3 * 60 * 60
        assert runtime._stage2_interval_seconds == 3 * 60
        assert runtime._stage1_last_success_at is not None
        assert runtime._stage2_last_success_at is not None
        assert runtime._stage2_snapshot["universe_count"] == 2

    run(exercise())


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
    assert duplicate["demo_execution"]["status"] == "PENDING"
    # A full queue explicitly defers the signal without placing an order.
    runtime._execution_symbols_inflight.clear()
    deferred = {"symbol": "ETHUSDT", "decision": "BUY"}
    assert runtime._enqueue_stage4_execution(
        {"symbol": "ETHUSDT", "status": "ELIGIBLE_DEMO_CANDIDATE"}, deferred
    ) is False
    assert deferred["demo_execution"]["status"] == "DEFERRED"
    assert runtime._execution_queue.qsize() == 1
