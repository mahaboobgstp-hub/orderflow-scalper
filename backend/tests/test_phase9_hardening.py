import math

import pytest

from app.services.market_context_dummy_api import DummyMarketContextAPI
from app.services.market_regime_context import MarketRegimeContextEngine


def test_provider_is_deterministic_in_market_values_and_marks_provenance():
    provider = DummyMarketContextAPI()
    first = provider.get_candles("btcusdt", "1m", 120)
    second = provider.get_candles("BTCUSDT", "1m", 120)
    assert first["provider"] == "dummy_ohlcv_api"
    assert first["data_mode"] == "DUMMY"
    assert first["is_live"] is False
    assert first["symbol"] == "BTCUSDT"
    assert [{k: c[k] for k in ("open", "high", "low", "close", "volume")} for c in first["candles"]] == [{k: c[k] for k in ("open", "high", "low", "close", "volume")} for c in second["candles"]]
    assert "Not market data" in first["note"]


@pytest.mark.parametrize(("interval", "step"), [
    ("1m", 60_000), ("3m", 180_000), ("5m", 300_000),
    ("15m", 900_000), ("1h", 3_600_000),
])
def test_provider_uses_expected_candle_interval(interval, step):
    data = DummyMarketContextAPI().get_candles("ETHUSDT", interval, 40)
    candles = data["candles"]
    assert len(candles) == 40
    assert all(candles[i + 1]["timestamp_ms"] - candles[i]["timestamp_ms"] == step
               for i in range(len(candles) - 1))


def test_provider_bounds_candle_count_and_keeps_valid_ohlcv():
    provider = DummyMarketContextAPI()
    assert len(provider.get_candles("BTCUSDT", limit=1)["candles"]) == 40
    assert len(provider.get_candles("BTCUSDT", limit=900)["candles"]) == 500
    for candle in provider.get_candles("BTCUSDT", limit=60)["candles"]:
        assert candle["low"] <= min(candle["open"], candle["close"])
        assert candle["high"] >= max(candle["open"], candle["close"])
        assert candle["volume"] >= 0


def test_engine_reports_provenance_and_bounded_finite_metrics():
    payload = DummyMarketContextAPI().get_candles("BTCUSDT", "1m", 120)
    result = MarketRegimeContextEngine().analyze(payload)
    assert result["engine"] == "phase9_market_regime_context"
    assert result["data_provider"] == "dummy_ohlcv_api"
    assert result["data_mode"] == "DUMMY"
    assert result["is_live"] is False
    assert result["candle_count"] == 120
    for value in result["metrics"].values():
        if value is not None:
            assert math.isfinite(value)
    assert result["classification"]["trend"] in {"UPTREND", "DOWNTREND", "RANGING"}
    assert result["classification"]["volatility_state"] in {"EXPANSION", "COMPRESSION", "NORMAL"}
    assert result["classification"]["volatility_spike"] in {"TRUE", "FALSE"}
    assert len(result["diagnostics"]) >= 3


def test_engine_filters_invalid_candles_instead_of_using_them():
    payload = DummyMarketContextAPI().get_candles("BTCUSDT", "1m", 120)
    payload["candles"][0]["high"] = 0
    payload["candles"][1]["close"] = float("nan")
    result = MarketRegimeContextEngine().analyze(payload)
    assert result["candle_count"] == 118


@pytest.mark.parametrize("payload", [None, [], "bad", 42])
def test_engine_rejects_non_object_payload_without_crashing(payload):
    with pytest.raises((ValueError, TypeError, AttributeError)):
        MarketRegimeContextEngine().analyze(payload)


@pytest.mark.parametrize(("fast", "slow"), [(2, 36), (12, 2), (60, 90), (12, 201)])
def test_engine_clamps_out_of_range_periods_safely(fast, slow):
    payload = DummyMarketContextAPI().get_candles("BTCUSDT", "1m", 260)
    result = MarketRegimeContextEngine().analyze(payload, fast, slow)
    assert result["candle_count"] == 260
    assert result["classification"]["market_regime"]


def test_engine_rejects_insufficient_valid_candles():
    payload = DummyMarketContextAPI().get_candles("BTCUSDT", "1m", 40)
    payload["candles"] = payload["candles"][:20]
    with pytest.raises(ValueError, match="At least 40 valid candles"):
        MarketRegimeContextEngine().analyze(payload)
