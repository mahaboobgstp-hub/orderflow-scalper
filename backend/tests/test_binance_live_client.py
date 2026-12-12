import pytest

from app.execution.binance_demo_client import BinanceDemoError
from app.execution.binance_environment import (
    BinanceEnvironmentConfig,
    BinanceExecutionEnvironment,
)
from app.execution.binance_live_client import (
    BinanceLiveClient, BinanceLiveError, BinanceLiveOrderNotFound,
)


class FakeSharedClient:
    def __init__(self):
        self.base_url = "https://demo-fapi.binance.com"
        self.api_key = "demo-key"
        self.api_secret = "demo-secret"

    async def get_account(self):
        return {"wallet": "live-account"}

    async def failing_read(self):
        raise BinanceDemoError("Binance Demo account request failed.")

    async def close(self):
        self.closed = True


def live_config(*, enabled=False):
    return BinanceEnvironmentConfig(
        environment=BinanceExecutionEnvironment.LIVE,
        base_url="https://fapi.binance.com",
        api_key="live-key",
        api_secret="live-secret",
        execution_enabled=enabled,
        server_execution_requested=enabled,
        router_certified=enabled,
        schema_isolation_certified=enabled,
    )


def test_live_adapter_injects_only_live_endpoint_and_credentials():
    client = BinanceLiveClient(config=live_config(), client_factory=FakeSharedClient)

    assert client.base_url == "https://fapi.binance.com"
    assert client.api_key == "CONFIGURED"
    assert client.api_secret == "CONFIGURED"
    assert client.environment is BinanceExecutionEnvironment.LIVE
    assert client.execution_enabled is False


@pytest.mark.asyncio
async def test_live_adapter_delegates_shared_read_methods():
    client = BinanceLiveClient(config=live_config(), client_factory=FakeSharedClient)

    assert await client.get_account() == {"wallet": "live-account"}


@pytest.mark.asyncio
async def test_live_adapter_translates_demo_specific_error_labels():
    client = BinanceLiveClient(config=live_config(), client_factory=FakeSharedClient)

    with pytest.raises(BinanceLiveError, match="Binance Live account request failed"):
        await client.failing_read()


def test_live_adapter_rejects_demo_config():
    demo = BinanceEnvironmentConfig(
        environment=BinanceExecutionEnvironment.DEMO,
        base_url="https://demo-fapi.binance.com",
        api_key="demo-key",
        api_secret="demo-secret",
        execution_enabled=True,
    )
    with pytest.raises(Exception, match="requires the Live"):
        BinanceLiveClient(config=demo, client_factory=FakeSharedClient)


def test_live_adapter_requires_live_credentials():
    incomplete = BinanceEnvironmentConfig(
        environment=BinanceExecutionEnvironment.LIVE,
        base_url="https://fapi.binance.com",
        api_key="",
        api_secret="",
        execution_enabled=True,
    )
    with pytest.raises(Exception, match="credentials are not configured"):
        BinanceLiveClient(config=incomplete, client_factory=FakeSharedClient)


def test_live_adapter_rejects_untrusted_injected_endpoint():
    unsafe = BinanceEnvironmentConfig(
        environment=BinanceExecutionEnvironment.LIVE,
        base_url="https://attacker.example",
        api_key="live-key",
        api_secret="live-secret",
        execution_enabled=False,
    )
    with pytest.raises(Exception, match="Unsafe Binance Live endpoint"):
        BinanceLiveClient(config=unsafe, client_factory=FakeSharedClient)



def test_live_errors_preserve_shared_order_service_exception_contracts():
    from app.execution.binance_demo_client import BinanceDemoError, BinanceDemoOrderNotFound

    assert issubclass(BinanceLiveError, BinanceDemoError)
    assert issubclass(BinanceLiveOrderNotFound, BinanceDemoOrderNotFound)
    assert issubclass(BinanceLiveOrderNotFound, BinanceLiveError)
