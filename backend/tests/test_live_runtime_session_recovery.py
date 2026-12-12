import asyncio
import time
from datetime import datetime, timedelta, timezone

import pytest

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


class FakeLiveLedger:
    def __init__(self, active=False):
        self.active = active
        self.kill_switch_calls = []

    def kill_switch_status(self):
        return {"active": self.active, "reason": "LIVE_NOT_ARMED" if self.active else None}

    def set_kill_switch(self, active, reason):
        self.kill_switch_calls.append((active, reason))
        self.active = active


class FakeStreamMonitor:
    def __init__(self, connected=True):
        self.connected = connected


def build_live_runtime():
    config = {
        "execution_environment": "BINANCE_FUTURES_LIVE",
        "entry_mode": "AUTONOMOUS_LIVE",
        "live_auto_execution_enabled": True,
        "exchange_enabled": {"binance": True},
    }
    runtime = AutonomousPaperRuntime(
        scanner=object(),
        paper_engine=object(),
        config=config,
        watchlist=[],
        live_execution_callback=lambda candidate, config: None,
        live_risk_engine=object(),
    )
    runtime.live_execution_router_ready = True
    runtime.live_execution_server_enabled = True
    runtime.live_schema_isolation_certified = True
    runtime.live_risk_storage_ready = True
    runtime.live_risk_ledger = FakeLiveLedger(active=False)
    runtime.live_risk_reconciliation = {"complete": True}
    runtime.live_read_only_preflight = {
        "read_only_preflight_passed": True,
        "position_mode": "ONE_WAY",
    }
    runtime.live_user_stream_monitor = FakeStreamMonitor(connected=True)
    runtime.live_startup_recovery_status = {"attempted": True, "complete": True}
    return runtime


def live_session():
    now = datetime.now(timezone.utc)
    return {
        "active": True,
        "state": "RUNNING",
        "started_at": (now - timedelta(minutes=2)).isoformat(),
        "expires_at": (now + timedelta(minutes=30)).isoformat(),
        "duration_seconds": 3600,
        "mode": "BINANCE_FUTURES_LIVE",
        "entry_mode": "AUTONOMOUS_LIVE",
        "auto_execution_enabled": True,
    }


def fake_task_scheduler(monkeypatch):
    created = []

    def create_task(coro):
        coro.close()
        created.append(True)
        return object()

    monkeypatch.setattr(asyncio, "create_task", create_task)
    return created


def test_live_session_snapshot_persists_live_mode_and_auto_execution_intent():
    runtime = build_live_runtime()
    runtime._running = True
    runtime._paused = False
    runtime._started_at = time.time()
    runtime._run_duration_seconds = 3600
    runtime._run_expires_at = (datetime.now(timezone.utc) + timedelta(minutes=30)).isoformat()

    snapshot = runtime.session_snapshot()

    assert snapshot["active"] is True
    assert snapshot["mode"] == "BINANCE_FUTURES_LIVE"
    assert snapshot["entry_mode"] == "AUTONOMOUS_LIVE"
    assert snapshot["auto_execution_enabled"] is True


def test_demo_session_snapshot_remains_demo_only():
    runtime = AutonomousPaperRuntime(
        scanner=object(),
        paper_engine=object(),
        config={
            "execution_environment": "BINANCE_FUTURES_DEMO",
            "entry_mode": "AUTONOMOUS_DEMO",
            "demo_auto_execution_enabled": True,
        },
        watchlist=[],
    )
    runtime._running = True
    runtime._paused = False
    runtime._started_at = time.time()
    runtime._run_duration_seconds = 3600
    runtime._run_expires_at = (datetime.now(timezone.utc) + timedelta(minutes=30)).isoformat()

    assert runtime.session_snapshot()["mode"] == "BINANCE_FUTURES_DEMO_ONLY"


@pytest.mark.asyncio
async def test_live_session_restores_only_after_complete_live_recovery(monkeypatch):
    runtime = build_live_runtime()
    created = fake_task_scheduler(monkeypatch)

    restored = await runtime.restore_session(live_session())

    assert restored is True
    assert runtime._running is True
    assert runtime._paused is False
    assert len(created) == 4
    assert runtime.session_snapshot()["mode"] == "BINANCE_FUTURES_LIVE"


@pytest.mark.parametrize(
    "gate",
    [
        "schema",
        "server_flag",
        "router",
        "ledger",
        "kill_switch",
        "reconciliation",
        "preflight",
        "position_mode",
        "private_stream",
        "startup_recovery",
        "auto_execution",
        "entry_mode",
        "session_auto_execution",
    ],
)
@pytest.mark.asyncio
async def test_live_session_restore_fails_closed_when_any_gate_is_missing(monkeypatch, gate):
    runtime = build_live_runtime()
    session = live_session()
    if gate == "schema":
        runtime.live_schema_isolation_certified = False
    elif gate == "server_flag":
        runtime.live_execution_server_enabled = False
    elif gate == "router":
        runtime.live_execution_router_ready = False
    elif gate == "ledger":
        runtime.live_risk_storage_ready = False
    elif gate == "kill_switch":
        runtime.live_risk_ledger.active = True
    elif gate == "reconciliation":
        runtime.live_risk_reconciliation = {"complete": False}
    elif gate == "preflight":
        runtime.live_read_only_preflight["read_only_preflight_passed"] = False
    elif gate == "position_mode":
        runtime.live_read_only_preflight["position_mode"] = "HEDGE"
    elif gate == "private_stream":
        runtime.live_user_stream_monitor.connected = False
    elif gate == "startup_recovery":
        runtime.live_startup_recovery_status = {"complete": False}
    elif gate == "auto_execution":
        runtime.config["live_auto_execution_enabled"] = False
    elif gate == "entry_mode":
        runtime.config["entry_mode"] = "MANUAL_LIVE"
    elif gate == "session_auto_execution":
        session["auto_execution_enabled"] = False

    created = fake_task_scheduler(monkeypatch)
    restored = await runtime.restore_session(session)

    assert restored is False
    assert runtime._running is False
    assert created == []


@pytest.mark.asyncio
async def test_live_session_cannot_restore_when_current_environment_is_demo(monkeypatch):
    runtime = build_live_runtime()
    runtime.config["execution_environment"] = "BINANCE_FUTURES_DEMO"
    created = fake_task_scheduler(monkeypatch)

    restored = await runtime.restore_session(live_session())

    assert restored is False
    assert runtime._running is False
    assert created == []


@pytest.mark.asyncio
async def test_live_session_restore_rejects_future_start_timestamp(monkeypatch):
    runtime = build_live_runtime()
    session = live_session()
    now = datetime.now(timezone.utc)
    session["started_at"] = (now + timedelta(minutes=5)).isoformat()
    session["expires_at"] = (now + timedelta(minutes=30)).isoformat()
    created = fake_task_scheduler(monkeypatch)

    restored = await runtime.restore_session(session)

    assert restored is False
    assert runtime._running is False
    assert created == []


@pytest.mark.asyncio
async def test_live_session_restore_rejects_expiry_beyond_declared_duration(monkeypatch):
    runtime = build_live_runtime()
    session = live_session()
    now = datetime.now(timezone.utc)
    session["started_at"] = (now - timedelta(hours=2)).isoformat()
    session["expires_at"] = (now + timedelta(minutes=30)).isoformat()
    created = fake_task_scheduler(monkeypatch)

    restored = await runtime.restore_session(session)

    assert restored is False
    assert runtime._running is False
    assert created == []


@pytest.mark.asyncio
async def test_demo_session_restore_remains_supported(monkeypatch):
    runtime = AutonomousPaperRuntime(
        scanner=object(),
        paper_engine=object(),
        config={
            "execution_environment": "BINANCE_FUTURES_DEMO",
            "entry_mode": "AUTONOMOUS_DEMO",
            "demo_auto_execution_enabled": True,
        },
        watchlist=[],
    )
    now = datetime.now(timezone.utc)
    session = {
        "active": True,
        "state": "RUNNING",
        "started_at": (now - timedelta(minutes=2)).isoformat(),
        "expires_at": (now + timedelta(minutes=30)).isoformat(),
        "duration_seconds": 3600,
        "mode": "BINANCE_FUTURES_DEMO_ONLY",
    }
    created = fake_task_scheduler(monkeypatch)

    restored = await runtime.restore_session(session)

    assert restored is True
    assert runtime._running is True
    assert len(created) == 4
    assert runtime.session_snapshot()["mode"] == "BINANCE_FUTURES_DEMO_ONLY"
