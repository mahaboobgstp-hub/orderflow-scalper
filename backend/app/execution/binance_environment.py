"""Explicit, fail-closed Binance Futures environment configuration.

This module only resolves configuration. It does not create a client or submit
orders. Demo remains the default. Live requires its own credentials and an
independent server-side execution flag; credentials are never borrowed across
environments.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from enum import Enum
from urllib.parse import urlparse


class BinanceExecutionEnvironment(str, Enum):
    DEMO = "BINANCE_FUTURES_DEMO"
    LIVE = "BINANCE_FUTURES_LIVE"


class BinanceEnvironmentConfigurationError(RuntimeError):
    pass


@dataclass(frozen=True)
class BinanceEnvironmentConfig:
    environment: BinanceExecutionEnvironment
    base_url: str
    api_key: str
    api_secret: str
    execution_enabled: bool
    server_execution_requested: bool = False
    router_certified: bool = False
    schema_isolation_certified: bool = False

    def __post_init__(self) -> None:
        if self.environment is BinanceExecutionEnvironment.LIVE and not (
            self.server_execution_requested and self.router_certified and self.schema_isolation_certified
        ):
            object.__setattr__(self, "execution_enabled", False)

    @property
    def is_live(self) -> bool:
        return self.environment is BinanceExecutionEnvironment.LIVE

    @property
    def credentials_configured(self) -> bool:
        return bool(self.api_key and self.api_secret)

    def require_execution_ready(self) -> None:
        if not self.execution_enabled:
            raise BinanceEnvironmentConfigurationError(
                f"{self.environment.value} order execution is disabled by the server."
            )
        if not self.credentials_configured:
            raise BinanceEnvironmentConfigurationError(
                f"{self.environment.value} API credentials are not configured."
            )


def _as_bool(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _validate_base_url(value: str, *, expected_host: str, label: str) -> str:
    candidate = value.strip().rstrip("/")
    parsed = urlparse(candidate)
    if (
        parsed.scheme != "https"
        or parsed.hostname != expected_host
        or parsed.port is not None
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
    ):
        raise BinanceEnvironmentConfigurationError(
            f"Unsafe {label} Binance Futures endpoint rejected."
        )
    return candidate


def load_binance_environment(
    environment: BinanceExecutionEnvironment | str = BinanceExecutionEnvironment.DEMO,
) -> BinanceEnvironmentConfig:
    """Resolve one explicitly selected environment without cross-environment fallback."""
    try:
        selected = BinanceExecutionEnvironment(environment)
    except (TypeError, ValueError) as exc:
        raise BinanceEnvironmentConfigurationError(
            "Unsupported Binance execution environment."
        ) from exc

    if selected is BinanceExecutionEnvironment.DEMO:
        base_url = _validate_base_url(
            os.getenv("BINANCE_DEMO_BASE_URL", "https://demo-fapi.binance.com"),
            expected_host="demo-fapi.binance.com",
            label="Demo",
        )
        return BinanceEnvironmentConfig(
            environment=selected,
            base_url=base_url,
            api_key=os.getenv("BINANCE_DEMO_API_KEY", "").strip(),
            api_secret=os.getenv("BINANCE_DEMO_API_SECRET", "").strip(),
            execution_enabled=_as_bool(os.getenv("DEMO_EXECUTION_ENABLED"), False),
        )

    base_url = _validate_base_url(
        os.getenv("BINANCE_LIVE_BASE_URL", "https://fapi.binance.com"),
        expected_host="fapi.binance.com",
        label="Live",
    )
    return BinanceEnvironmentConfig(
        environment=selected,
        base_url=base_url,
        api_key=os.getenv("BINANCE_LIVE_API_KEY", "").strip(),
        api_secret=os.getenv("BINANCE_LIVE_API_SECRET", "").strip(),
        execution_enabled=(
            _as_bool(os.getenv("BINANCE_LIVE_EXECUTION_ENABLED"), False)
            and _as_bool(os.getenv("BINANCE_LIVE_ROUTER_CERTIFIED"), False)
            and _as_bool(os.getenv("BINANCE_LIVE_SCHEMA_ISOLATION_CERTIFIED"), False)
        ),
        server_execution_requested=_as_bool(os.getenv("BINANCE_LIVE_EXECUTION_ENABLED"), False),
        router_certified=_as_bool(os.getenv("BINANCE_LIVE_ROUTER_CERTIFIED"), False),
        schema_isolation_certified=_as_bool(os.getenv("BINANCE_LIVE_SCHEMA_ISOLATION_CERTIFIED"), False),
    )
