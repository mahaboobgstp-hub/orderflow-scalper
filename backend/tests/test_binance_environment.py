import pytest

from app.execution.binance_environment import (
    BinanceEnvironmentConfigurationError,
    BinanceExecutionEnvironment,
    load_binance_environment,
)


def test_demo_environment_remains_default_and_uses_only_demo_credentials(monkeypatch):
    monkeypatch.setenv("BINANCE_DEMO_API_KEY", "demo-key")
    monkeypatch.setenv("BINANCE_DEMO_API_SECRET", "demo-secret")
    monkeypatch.setenv("BINANCE_LIVE_API_KEY", "live-key")
    monkeypatch.setenv("BINANCE_LIVE_API_SECRET", "live-secret")
    monkeypatch.delenv("DEMO_EXECUTION_ENABLED", raising=False)

    config = load_binance_environment()

    assert config.environment is BinanceExecutionEnvironment.DEMO
    assert config.base_url == "https://demo-fapi.binance.com"
    assert config.api_key == "demo-key"
    assert config.api_secret == "demo-secret"
    assert config.execution_enabled is False


def test_live_environment_uses_only_live_credentials_and_is_disabled_by_default(monkeypatch):
    monkeypatch.setenv("BINANCE_DEMO_API_KEY", "demo-key")
    monkeypatch.setenv("BINANCE_DEMO_API_SECRET", "demo-secret")
    monkeypatch.delenv("BINANCE_LIVE_API_KEY", raising=False)
    monkeypatch.delenv("BINANCE_LIVE_API_SECRET", raising=False)
    monkeypatch.delenv("BINANCE_LIVE_EXECUTION_ENABLED", raising=False)

    config = load_binance_environment(BinanceExecutionEnvironment.LIVE)

    assert config.environment is BinanceExecutionEnvironment.LIVE
    assert config.base_url == "https://fapi.binance.com"
    assert config.api_key == ""
    assert config.api_secret == ""
    assert config.execution_enabled is False
    assert config.credentials_configured is False
    with pytest.raises(BinanceEnvironmentConfigurationError):
        config.require_execution_ready()


def test_live_environment_requires_its_own_server_flag_and_credentials(monkeypatch):
    monkeypatch.setenv("BINANCE_LIVE_API_KEY", "live-key")
    monkeypatch.setenv("BINANCE_LIVE_API_SECRET", "live-secret")
    monkeypatch.setenv("BINANCE_LIVE_EXECUTION_ENABLED", "true")
    monkeypatch.setenv("BINANCE_LIVE_ROUTER_CERTIFIED", "true")
    monkeypatch.setenv("BINANCE_LIVE_SCHEMA_ISOLATION_CERTIFIED", "true")

    config = load_binance_environment("BINANCE_FUTURES_LIVE")

    assert config.credentials_configured is True
    assert config.execution_enabled is True
    assert config.server_execution_requested is True
    assert config.router_certified is True
    assert config.schema_isolation_certified is True
    config.require_execution_ready()


@pytest.mark.parametrize(
    ("environment", "variable", "value"),
    [
        (BinanceExecutionEnvironment.DEMO, "BINANCE_DEMO_BASE_URL", "https://fapi.binance.com"),
        (BinanceExecutionEnvironment.LIVE, "BINANCE_LIVE_BASE_URL", "https://demo-fapi.binance.com"),
        (BinanceExecutionEnvironment.LIVE, "BINANCE_LIVE_BASE_URL", "https://attacker.example"),
        (BinanceExecutionEnvironment.DEMO, "BINANCE_DEMO_BASE_URL", "http://demo-fapi.binance.com"),
    ],
)
def test_environment_rejects_cross_environment_or_unsafe_endpoint(monkeypatch, environment, variable, value):
    monkeypatch.setenv(variable, value)
    with pytest.raises(BinanceEnvironmentConfigurationError):
        load_binance_environment(environment)


def test_live_environment_never_falls_back_to_demo_credentials(monkeypatch):
    monkeypatch.setenv("BINANCE_DEMO_API_KEY", "demo-key")
    monkeypatch.setenv("BINANCE_DEMO_API_SECRET", "demo-secret")
    monkeypatch.delenv("BINANCE_LIVE_API_KEY", raising=False)
    monkeypatch.delenv("BINANCE_LIVE_API_SECRET", raising=False)

    config = load_binance_environment("BINANCE_FUTURES_LIVE")

    assert config.api_key != "demo-key"
    assert config.api_secret != "demo-secret"
    assert config.credentials_configured is False


def test_live_server_flag_alone_cannot_enable_order_mutations(monkeypatch):
    monkeypatch.setenv("BINANCE_LIVE_API_KEY", "live-key")
    monkeypatch.setenv("BINANCE_LIVE_API_SECRET", "live-secret")
    monkeypatch.setenv("BINANCE_LIVE_EXECUTION_ENABLED", "true")
    monkeypatch.delenv("BINANCE_LIVE_ROUTER_CERTIFIED", raising=False)

    config = load_binance_environment(BinanceExecutionEnvironment.LIVE)

    assert config.server_execution_requested is True
    assert config.router_certified is False
    assert config.execution_enabled is False
    with pytest.raises(BinanceEnvironmentConfigurationError):
        config.require_execution_ready()


def test_live_schema_isolation_certification_is_required_even_when_other_flags_are_true(monkeypatch):
    monkeypatch.setenv("BINANCE_LIVE_API_KEY", "live-key")
    monkeypatch.setenv("BINANCE_LIVE_API_SECRET", "live-secret")
    monkeypatch.setenv("BINANCE_LIVE_EXECUTION_ENABLED", "true")
    monkeypatch.setenv("BINANCE_LIVE_ROUTER_CERTIFIED", "true")
    monkeypatch.delenv("BINANCE_LIVE_SCHEMA_ISOLATION_CERTIFIED", raising=False)

    config = load_binance_environment(BinanceExecutionEnvironment.LIVE)

    assert config.server_execution_requested is True
    assert config.router_certified is True
    assert config.schema_isolation_certified is False
    assert config.execution_enabled is False
    with pytest.raises(BinanceEnvironmentConfigurationError):
        config.require_execution_ready()
