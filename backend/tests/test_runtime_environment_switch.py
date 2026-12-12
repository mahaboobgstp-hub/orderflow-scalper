import pytest

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


class FakeFeeder:
    def __init__(self):
        self.environment = "DEMO"
        self.streams = {"BTCUSDT": object()}
        self.calls = []

    async def set_environment(self, environment):
        self.calls.append(environment)
        self.environment = environment
        return {"environment": environment, "active": ["BTCUSDT"]}


class FakeScanner:
    base_url = "https://demo-fapi.binance.com"


def build_runtime():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime._running = False
    runtime.live_execution_router_ready = True
    runtime.live_schema_isolation_certified = True
    runtime.feeder = FakeFeeder()
    runtime.scanner = FakeScanner()
    runtime.config = {"execution_environment": "BINANCE_FUTURES_DEMO"}
    runtime.environment_switch_guard = None
    return runtime


@pytest.mark.asyncio
async def test_environment_switch_requires_flat_account_guard():
    runtime = build_runtime()
    async def reject(target):
        return False
    runtime.environment_switch_guard = reject

    with pytest.raises(RuntimeError, match="PREFLIGHT_FAILED"):
        await runtime.switch_market_data_environment("BINANCE_FUTURES_LIVE")

    assert runtime.feeder.environment == "DEMO"
    assert runtime.scanner.base_url == "https://demo-fapi.binance.com"


@pytest.mark.asyncio
async def test_environment_switch_updates_scanner_and_same_feeder_after_guard():
    runtime = build_runtime()
    seen = []
    async def allow(target):
        seen.append(target)
        return True
    runtime.environment_switch_guard = allow

    result = await runtime.switch_market_data_environment("BINANCE_FUTURES_LIVE")

    assert seen == ["BINANCE_FUTURES_LIVE"]
    assert result["environment"] == "BINANCE_FUTURES_LIVE"
    assert runtime.feeder.environment == "LIVE"
    assert runtime.scanner.base_url == "https://fapi.binance.com"
    assert runtime.config["execution_environment"] == "BINANCE_FUTURES_LIVE"


@pytest.mark.asyncio
async def test_live_environment_switch_is_blocked_until_router_certified():
    runtime = build_runtime()
    runtime.live_execution_router_ready = False

    with pytest.raises(RuntimeError, match="ROUTER_NOT_CERTIFIED"):
        await runtime.switch_market_data_environment("BINANCE_FUTURES_LIVE")


@pytest.mark.asyncio
async def test_environment_switch_is_blocked_while_runtime_running():
    runtime = build_runtime()
    runtime._running = True

    with pytest.raises(RuntimeError, match="RUNTIME"):
        await runtime.switch_market_data_environment("BINANCE_FUTURES_DEMO")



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
    connected = True


def build_live_ready_runtime():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime._running = True
    runtime._paused = False
    runtime.config = {
        "execution_environment": "BINANCE_FUTURES_LIVE",
        "live_auto_execution_enabled": True,
        "entry_mode": "AUTONOMOUS_LIVE",
        "exchange_enabled": {"binance": True},
    }
    runtime.live_execution_callback = lambda candidate, config: None
    runtime.live_risk_engine = object()
    runtime.live_execution_router_ready = True
    runtime.live_schema_isolation_certified = True
    runtime.feeder = FakeFeeder()
    runtime.scanner = FakeScanner()
    runtime.environment_switch_guard = None
    runtime.live_execution_server_enabled = True
    runtime.live_risk_storage_ready = True
    runtime.live_risk_ledger = FakeLiveLedger(active=False)
    runtime.live_risk_reconciliation = {"complete": True}
    runtime.live_read_only_preflight = {"read_only_preflight_passed": True, "position_mode": "ONE_WAY"}
    runtime.live_user_stream_monitor = FakeStreamMonitor()
    return runtime


def test_live_autonomous_readiness_requires_every_independent_gate():
    runtime = build_live_ready_runtime()
    result = runtime._automatic_live_execution_readiness()
    assert result == {"enabled": True, "blockers": []}


def test_live_autonomous_readiness_fails_closed_when_live_kill_switch_active():
    runtime = build_live_ready_runtime()
    runtime.live_risk_ledger = FakeLiveLedger(active=True)
    result = runtime._automatic_live_execution_readiness()
    assert result["enabled"] is False
    assert "LIVE_PERSISTENT_KILL_SWITCH_ACTIVE" in result["blockers"]


def test_live_autonomous_readiness_fails_closed_when_private_stream_disconnected():
    runtime = build_live_ready_runtime()
    runtime.live_user_stream_monitor = None
    result = runtime._automatic_live_execution_readiness()
    assert result["enabled"] is False
    assert "BINANCE_LIVE_PRIVATE_STREAM_DISCONNECTED" in result["blockers"]



def test_live_autonomous_readiness_blocks_when_environment_risk_engine_missing():
    runtime = build_live_ready_runtime()
    runtime.live_risk_engine = None
    result = runtime._automatic_live_execution_readiness()
    assert result["enabled"] is False
    assert "LIVE_RISK_ENGINE_NOT_CONFIGURED" in result["blockers"]



@pytest.mark.asyncio
async def test_switching_from_live_to_demo_persistently_disarms_live():
    runtime = build_live_ready_runtime()
    runtime._running = False
    runtime.config["execution_environment"] = "BINANCE_FUTURES_LIVE"
    calls = []
    runtime.live_risk_ledger = type("Ledger", (), {
        "set_kill_switch": lambda self, active, reason: calls.append((active, reason))
    })()
    result = await runtime.switch_market_data_environment("BINANCE_FUTURES_DEMO")
    assert result["environment"] == "BINANCE_FUTURES_DEMO"
    assert calls == [(True, "LIVE_ENVIRONMENT_DESELECTED")]



@pytest.mark.asyncio
async def test_restart_restores_persisted_live_feed_even_when_positions_need_management():
    runtime = build_live_ready_runtime()
    runtime._running = False
    calls = []
    async def blocked_user_switch(target):
        calls.append(target)
        return False
    runtime.environment_switch_guard = blocked_user_switch
    result = await runtime.restore_market_data_environment("BINANCE_FUTURES_LIVE")
    assert result["restored_after_restart"] is True
    assert result["environment"] == "BINANCE_FUTURES_LIVE"
    assert calls == []


@pytest.mark.asyncio
async def test_live_environment_switch_requires_schema_isolation_certification():
    runtime = build_runtime()
    runtime.live_schema_isolation_certified = False

    with pytest.raises(RuntimeError, match="BINANCE_LIVE_SCHEMA_ISOLATION_NOT_CERTIFIED"):
        await runtime.switch_market_data_environment("BINANCE_FUTURES_LIVE")


@pytest.mark.asyncio
async def test_persisted_live_environment_restore_requires_schema_isolation_certification():
    runtime = build_runtime()
    runtime.live_schema_isolation_certified = False

    with pytest.raises(RuntimeError, match="BINANCE_LIVE_SCHEMA_ISOLATION_NOT_CERTIFIED"):
        await runtime.restore_market_data_environment("BINANCE_FUTURES_LIVE")


@pytest.mark.asyncio
async def test_switching_back_to_demo_does_not_write_live_ledger_before_schema_certification():
    runtime = build_live_ready_runtime()
    runtime._running = False
    runtime.config["execution_environment"] = "BINANCE_FUTURES_LIVE"
    runtime.live_schema_isolation_certified = False

    result = await runtime.switch_market_data_environment("BINANCE_FUTURES_DEMO")

    assert result["environment"] == "BINANCE_FUTURES_DEMO"
    assert runtime.live_risk_ledger.kill_switch_calls == []



def test_live_autonomous_readiness_fails_closed_when_schema_isolation_uncertified():
    runtime = build_live_ready_runtime()
    runtime.live_schema_isolation_certified = False

    result = runtime._automatic_live_execution_readiness()

    assert result["enabled"] is False
    assert "LIVE_SCHEMA_ISOLATION_NOT_CERTIFIED" in result["blockers"]


def test_live_autonomous_readiness_fails_closed_when_account_is_not_one_way():
    runtime = build_live_ready_runtime()
    runtime.live_read_only_preflight["position_mode"] = "HEDGE"

    result = runtime._automatic_live_execution_readiness()

    assert result["enabled"] is False
    assert "BINANCE_LIVE_ONE_WAY_POSITION_MODE_REQUIRED" in result["blockers"]
