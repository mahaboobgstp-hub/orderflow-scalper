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
    max_order_quantity: float = float(
        os.getenv("MAX_DEMO_ORDER_QUANTITY", "0.001")
    )

    # Live credentials are isolated from Demo credentials. Live execution is
    # explicitly disabled by default and must be separately enabled only after
    # environment-specific reconciliation and protection certification.
    binance_live_api_key: str = os.getenv("BINANCE_LIVE_API_KEY", "")
    binance_live_api_secret: str = os.getenv("BINANCE_LIVE_API_SECRET", "")
    binance_live_auth_type: str = os.getenv("BINANCE_LIVE_AUTH_TYPE", "hmac").strip().lower()
    binance_live_private_key_path: str = os.getenv("BINANCE_LIVE_PRIVATE_KEY_PATH", "")
    binance_live_base_url: str = os.getenv(
        "BINANCE_LIVE_BASE_URL",
        "https://fapi.binance.com",
    )
    live_execution_enabled: bool = _as_bool(
        os.getenv("LIVE_EXECUTION_ENABLED"),
        False,
    )
    # Separate explicit certification gate. Live cannot submit until the
    # environment-scoped risk reservation lifecycle is certified end-to-end.
    live_risk_reservations_enabled: bool = _as_bool(
        os.getenv("LIVE_RISK_RESERVATIONS_ENABLED"),
        False,
    )
    trading_environment: str = os.getenv("TRADING_ENVIRONMENT", "demo").strip().lower()


    binance_public_enabled: bool = _as_bool(os.getenv("BINANCE_PUBLIC_WS_ENABLED"), False)
    bybit_public_enabled: bool = _as_bool(os.getenv("BYBIT_PUBLIC_WS_ENABLED"), False)
    delta_public_enabled: bool = _as_bool(os.getenv("DELTA_PUBLIC_WS_ENABLED"), False)
    bybit_public_symbol: str = os.getenv("BYBIT_PUBLIC_SYMBOL", "BTCUSDT")
    delta_public_symbol: str = os.getenv("DELTA_PUBLIC_SYMBOL", "BTCUSD")


settings = Settings()
