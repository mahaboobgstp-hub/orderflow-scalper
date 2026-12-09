import os
from dataclasses import dataclass


def _as_bool(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    binance_api_key: str = os.getenv("BINANCE_DEMO_API_KEY", "")
    binance_api_secret: str = os.getenv("BINANCE_DEMO_API_SECRET", "")
    binance_base_url: str = os.getenv(
        "BINANCE_DEMO_BASE_URL",
        "https://demo-fapi.binance.com",
    )
    execution_enabled: bool = _as_bool(
        os.getenv("DEMO_EXECUTION_ENABLED"),
        False,
    )
    # Manual operator-initiated Demo execution is independently gated so
    # enabling it never requires enabling autonomous/Phase 6 execution.
    manual_demo_execution_enabled: bool = _as_bool(
        os.getenv("MANUAL_DEMO_EXECUTION_ENABLED"),
        False,
    )
    max_order_quantity: float = float(
        os.getenv("MAX_DEMO_ORDER_QUANTITY", "0.001")
    )


    binance_public_enabled: bool = _as_bool(os.getenv("BINANCE_PUBLIC_WS_ENABLED"), False)
    bybit_public_enabled: bool = _as_bool(os.getenv("BYBIT_PUBLIC_WS_ENABLED"), False)
    delta_public_enabled: bool = _as_bool(os.getenv("DELTA_PUBLIC_WS_ENABLED"), False)
    bybit_public_symbol: str = os.getenv("BYBIT_PUBLIC_SYMBOL", "BTCUSDT")
    delta_public_symbol: str = os.getenv("DELTA_PUBLIC_SYMBOL", "BTCUSD")


settings = Settings()
