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
        # Startup now schedules independent Stage 1/2 and Stage 3 tasks as
        # well as the supervisor. Wait for the supervisor's second pass rather
        # than assuming all tasks run within one fixed 20ms scheduling window.
        deadline = time.monotonic() + 1.0
        while calls["count"] < 2 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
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



def test_persisted_session_snapshot_contains_wall_clock_expiry():
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )

    async def run():
        await runtime.start()
        snapshot = runtime.session_snapshot()
        assert snapshot["active"] is True
        assert snapshot["state"] == "RUNNING"
        assert snapshot["mode"] == "BINANCE_FUTURES_DEMO_ONLY"
        assert snapshot["duration_seconds"] == 3600
        assert snapshot["started_at"]
        assert snapshot["expires_at"]
        await runtime.stop()

    asyncio.run(run())


def test_runtime_restores_unexpired_operator_session_after_process_restart():
    from datetime import datetime, timedelta, timezone

    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )
    now = datetime.now(timezone.utc)
    session = {
        "active": True,
        "state": "RUNNING",
        "mode": "BINANCE_FUTURES_DEMO_ONLY",
        "duration_seconds": 86400,
        "started_at": (now - timedelta(minutes=10)).isoformat(),
        "expires_at": (now + timedelta(hours=23, minutes=50)).isoformat(),
    }

    async def run():
        restored = await runtime.restore_session(session)
        assert restored is True
        status = runtime.status()
        assert status["state"] == "RUNNING"
        assert status["run_duration_seconds"] == 86400
        assert 85700 <= status["run_remaining_seconds"] <= 85800
        await runtime.stop()

    asyncio.run(run())


@pytest.mark.parametrize("session", [
    {"active": False, "state": "STOPPED", "mode": "BINANCE_FUTURES_DEMO_ONLY",
     "duration_seconds": 3600, "started_at": "2026-01-01T00:00:00+00:00",
     "expires_at": "2026-01-01T01:00:00+00:00"},
    {"active": True, "state": "PAUSED", "mode": "BINANCE_FUTURES_DEMO_ONLY",
     "duration_seconds": 3600, "started_at": "2026-01-01T00:00:00+00:00",
     "expires_at": "2026-01-01T01:00:00+00:00"},
    {"active": True, "state": "RUNNING", "mode": "LIVE",
     "duration_seconds": 3600, "started_at": "2026-01-01T00:00:00+00:00",
     "expires_at": "2026-01-01T01:00:00+00:00"},
])
def test_runtime_does_not_restore_stopped_paused_or_non_demo_session(session):
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )

    async def run():
        assert await runtime.restore_session(session) is False
        assert runtime.status()["state"] == "STOPPED"

    asyncio.run(run())



def test_runtime_does_not_restore_expired_session():
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )
    expired = {
        "active": True,
        "state": "RUNNING",
        "mode": "BINANCE_FUTURES_DEMO_ONLY",
        "duration_seconds": 3600,
        "started_at": "2026-01-01T00:00:00+00:00",
        "expires_at": "2026-01-01T01:00:00+00:00",
    }

    async def run():
        assert await runtime.restore_session(expired) is False
        assert runtime.status()["state"] == "STOPPED"

    asyncio.run(run())


def test_feed_subscription_membership_changes_are_applied_immediately():
    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )
    assert runtime._feed_subscription_refresh_due(["BTCUSDT", "ETHUSDT"], 100.0)
    runtime._feed_subscription_symbols = ("BTCUSDT", "ETHUSDT")
    runtime._last_feed_subscription_refresh_monotonic = 100.0
    assert not runtime._feed_subscription_refresh_due(["BTCUSDT", "ETHUSDT"], 101.0)
    assert runtime._feed_subscription_refresh_due(["BTCUSDT", "SOLUSDT"], 101.0)


def test_shadow_restore_runs_scanner_without_stage4_order_workers():
    from datetime import datetime, timedelta, timezone

    runtime = AutonomousPaperRuntime(
        scanner=EmptyScanner(),
        paper_engine=EmptyPaperEngine(),
        config={"run_duration_seconds": 3600},
        watchlist=[],
    )
    now = datetime.now(timezone.utc)
    session = {
        "active": True, "state": "RUNNING", "mode": "BINANCE_FUTURES_DEMO_ONLY",
        "duration_seconds": 3600,
        "started_at": (now - timedelta(minutes=1)).isoformat(),
        "expires_at": (now + timedelta(minutes=59)).isoformat(),
    }

    async def run():
        restored = await runtime.restore_session(session, shadow_only=True)
        assert restored is True
        status = runtime.status()
        assert status["state"] == "RUNNING"
        assert status["runtime_mode"] == "SHADOW_ONLY"
        assert status["order_submission_enabled"] is False
        assert "SHADOW_ONLY_RUNTIME_NO_ORDER_SUBMISSION" in status["automatic_demo_execution_blockers"]
        assert runtime._execution_worker_tasks == []
        result = {}
        queued = runtime._enqueue_stage4_execution(
            {"symbol": "BTCUSDT", "candidate_id": "shadow-test"},
            result,
        )
        assert queued is False
        assert result["demo_execution"]["status"] == "SHADOW_ONLY_NOT_SUBMITTED"
        assert runtime._execution_queue.qsize() == 0
        await runtime.stop()

    asyncio.run(run())
