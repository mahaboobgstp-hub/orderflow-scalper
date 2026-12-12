"""Live USDⓈ-M Futures adapter sharing the certified Binance REST implementation.

The adapter composes the existing client implementation rather than copying
order/signing logic. It injects only the independently validated Live endpoint
and Live credentials. Live execution authorization remains a separate backend
gate and is never enabled by constructing this client.
"""
from __future__ import annotations

import inspect
from urllib.parse import urlparse
from functools import wraps
from typing import Any, Callable

from app.execution.binance_demo_client import (
    BinanceDemoClient, BinanceDemoError, BinanceDemoOrderNotFound,
)
from app.execution.binance_environment import (
    BinanceEnvironmentConfigurationError,
    BinanceEnvironmentConfig,
    BinanceExecutionEnvironment,
    load_binance_environment,
)


class BinanceLiveError(BinanceDemoError):
    """Live exchange request or validation failed."""


class BinanceLiveOrderNotFound(BinanceDemoOrderNotFound, BinanceLiveError):
    """A complete Live standard/Algo history lookup proved an order absent."""


def _new_shared_client():
    # Do not inherit a user-overridden Demo URL when constructing the Live adapter.
    return BinanceDemoClient(base_url="https://demo-fapi.binance.com")


class BinanceLiveClient:
    def __init__(
        self,
        *,
        config: BinanceEnvironmentConfig | None = None,
        client_factory: Callable[[], Any] = _new_shared_client,
    ):
        resolved = config or load_binance_environment(BinanceExecutionEnvironment.LIVE)
        if resolved.environment is not BinanceExecutionEnvironment.LIVE:
            raise BinanceEnvironmentConfigurationError(
                "BinanceLiveClient requires the Live execution environment."
            )
        parsed = urlparse(resolved.base_url)
        if (
            parsed.scheme != "https"
            or parsed.hostname != "fapi.binance.com"
            or parsed.port is not None
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or parsed.path not in {"", "/"}
        ):
            raise BinanceEnvironmentConfigurationError(
                "Unsafe Binance Live endpoint rejected."
            )
        if not resolved.credentials_configured:
            raise BinanceEnvironmentConfigurationError(
                "Binance Live API credentials are not configured."
            )

        # The wrapped client supplies the shared, Demo-regression-tested signing,
        # timestamp, precision, order, Algo-order and reconciliation methods.
        # Its constructor is deliberately invoked with its own safe Demo
        # default; the endpoint and credentials are then replaced atomically
        # from the independently validated Live configuration before use.
        client = client_factory()
        client.base_url = resolved.base_url
        client.api_key = resolved.api_key
        client.api_secret = resolved.api_secret
        self.__client = client
        self.environment = BinanceExecutionEnvironment.LIVE
        self.execution_enabled = resolved.execution_enabled

    def __getattribute__(self, name: str):
        if name in {"_client", "_BinanceLiveClient__client"}:
            raise AttributeError(name)
        return object.__getattribute__(self, name)

    def _translate_error(self, exc: Exception) -> BinanceLiveError:
        message = " ".join(str(exc).split()).replace("Binance Demo", "Binance Live")
        if isinstance(exc, BinanceDemoOrderNotFound):
            return BinanceLiveOrderNotFound(message or "Binance Live order not found.")
        return BinanceLiveError(message or "Binance Live request failed.")

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)
        wrapped = object.__getattribute__(self, "_BinanceLiveClient__client")
        if name in {"api_key", "api_secret"}:
            # Internal lifecycle code only needs a configured/not-configured signal.
            return "CONFIGURED" if getattr(wrapped, name, None) else None
        target = getattr(wrapped, name)
        if not callable(target):
            return target

        # This flag gates new exposure only. Protective-order placement,
        # verified cancellations and reduce-only closes must remain available
        # to secure or unwind an already-filled position after disarming.
        order_mutations = {"set_leverage", "place_market_order"}
        if name in order_mutations and not self.execution_enabled:
            async def blocked(*args, **kwargs):
                raise BinanceLiveError("Binance Live order execution is disabled by the server.")
            return blocked

        if inspect.iscoroutinefunction(target):
            @wraps(target)
            async def async_call(*args, **kwargs):
                try:
                    return await target(*args, **kwargs)
                except BinanceDemoError as exc:
                    raise self._translate_error(exc) from exc
            return async_call

        @wraps(target)
        def sync_call(*args, **kwargs):
            try:
                return target(*args, **kwargs)
            except BinanceDemoError as exc:
                raise self._translate_error(exc) from exc
        return sync_call

    async def aclose(self) -> None:
        client = object.__getattribute__(self, "_BinanceLiveClient__client")
        close = getattr(client, "aclose", None) or getattr(client, "close", None)
        if callable(close):
            result = close()
            if inspect.isawaitable(result):
                await result

    async def close(self) -> None:
        await self.aclose()
