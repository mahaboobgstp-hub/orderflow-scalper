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
