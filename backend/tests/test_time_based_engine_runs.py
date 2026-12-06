import asyncio
import time

import pytest

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


class EmptyScanner:
    min_quote_volume_usdt = 0

    async def scan(self, **kwargs):
        return {"markets": [], "total_symbols_scanned": 0, "candidate_count": 0}


class EmptyPaperEngine:
    positions = []
    closed_trades = []
    orders = []
    fee_rate = 0.0004


@pytest.mark.parametrize("duration", [3600, 7200, 86400, 604800])
def test_runtime_accepts_supported_time_based_run_durations(duration):
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": duration},
        watchlist=[],
    )
    assert runtime.status()["run_duration_seconds"] == duration


def test_runtime_rejects_unsupported_run_duration():
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 20},
        watchlist=[],
    )

    async def run():
        with pytest.raises(RuntimeError, match="Run duration"):
            await runtime.start()

    asyncio.run(run())


def test_pause_freezes_remaining_time_and_resume_continues_it():
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )

    async def run():
        await runtime.start()
        runtime.pause()
        runtime._run_remaining_seconds = 123
        paused = runtime.status()
        assert paused["state"] == "PAUSED"
        assert paused["run_remaining_seconds"] == 123
        runtime.resume()
        resumed = runtime.status()
        assert resumed["state"] == "RUNNING"
        assert 120 <= resumed["run_remaining_seconds"] <= 123
        await runtime.stop()

    asyncio.run(run())


def test_runtime_stops_when_active_duration_expires():
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )

    async def run():
        await runtime.start()
        runtime._run_deadline_monotonic = time.monotonic() - 1
        assert runtime._finish_if_expired() is True
        status = runtime.status()
        assert status["state"] == "STOPPED"
        assert status["stop_reason"] == "DURATION_COMPLETE"
        await runtime.stop()

    asyncio.run(run())


def test_runtime_supervises_unexpected_scan_loop_exit():
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )

    async def run():
        calls = {"count": 0}
        blocked = asyncio.Event()

        async def flaky_loop():
            calls["count"] += 1
            if calls["count"] == 1:
                return
            await blocked.wait()

        runtime._loop = flaky_loop
        runtime._supervisor_restart_delay_seconds = 0.001
        await runtime.start()
        await asyncio.sleep(0.02)
        status = runtime.status()
        assert calls["count"] >= 2
        assert status["runtime_task_alive"] is True
        assert status["runtime_task_restart_count"] >= 1
        await runtime.stop()

    asyncio.run(run())


def test_saved_duration_change_updates_active_session_without_resetting_elapsed_time():
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )

    async def run():
        await runtime.start()
        runtime._started_at = time.time() - 600
        runtime._run_remaining_seconds = 3000
        runtime._run_deadline_monotonic = time.monotonic() + 3000
        runtime.apply_config({"run_duration_seconds": 86400})
        status = runtime.status()
        assert status["run_duration_seconds"] == 86400
        assert status["configured_run_duration_seconds"] == 86400
        assert 85200 <= status["run_remaining_seconds"] <= 86400
        await runtime.stop()

    asyncio.run(run())
