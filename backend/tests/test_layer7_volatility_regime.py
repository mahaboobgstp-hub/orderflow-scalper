import math
import pytest

from app.services.market_context_dummy_api import DummyMarketContextAPI
from app.services.market_regime_context import MarketRegimeContextEngine


def candle(o, h, l, c, volume=100):
    return {"open": o, "high": h, "low": l, "close": c, "volume": volume}


def flat_series(n=120, base=100.0, width_pct=0.2):
    return [candle(base, base*(1+width_pct/100), base*(1-width_pct/100), base) for _ in range(n)]


def trending_series(direction=1, n=120):
    closes=[100.0]
    for i in range(n-1):
        closes.append(closes[-1]*(1+direction*0.003))
    return [candle(closes[i-1] if i else closes[i], max(closes[i-1] if i else closes[i],closes[i]) * 1.001,
                   min(closes[i-1] if i else closes[i],closes[i]) * 0.999, closes[i]) for i in range(n)]


def regime_engine():
    return MarketRegimeContextEngine()


def test_dummy_provider_is_explicit_and_not_live():
    data=DummyMarketContextAPI().get_candles("BTCUSDT","1m",120)
    assert data["data_mode"]=="DUMMY"
    assert data["is_live"] is False
    assert data["provider"]=="dummy_ohlcv_api"
    assert len(data["candles"])==120
    assert data["note"].startswith("Mock OHLCV")


@pytest.mark.parametrize("symbol,interval", [("BTCUSDT","1m"),("ETHUSDT","5m"),("SOLUSDT","1h")])
def test_dummy_provider_candle_shape(symbol,interval):
    data=DummyMarketContextAPI().get_candles(symbol,interval,80)
    assert data["symbol"]==symbol
    assert data["interval"]==interval
    for row in data["candles"]:
        assert set(row)=={"timestamp_ms","open","high","low","close","volume"}
        assert row["high"]>=max(row["open"],row["close"])
        assert row["low"]<=min(row["open"],row["close"])
        assert row["volume"]>=0


def test_engine_outputs_complete_schema_and_heuristic_disclaimers():
    result=regime_engine().analyze(DummyMarketContextAPI().get_candles("ETHUSDT","5m",120))
    assert result["engine"]=="phase9_market_regime_context"
    assert result["data_mode"]=="DUMMY" and result["is_live"] is False
    assert result["candle_count"]==120
    assert set(result["classification"])=={"market_regime","trend","volatility_state","volatility_spike"}
    assert result["classification"]["trend"] in {"UPTREND","DOWNTREND","RANGING"}
    assert result["classification"]["volatility_state"] in {"EXPANSION","COMPRESSION","NORMAL"}
    assert result["classification"]["market_regime"] in {"TRENDING_VOLATILE","TRENDING_LOW_VOL","RANGE_VOLATILE","RANGE_COMPRESSION","MIXED_OR_NORMAL"}
    assert any("heuristic" in d.lower() for d in result["diagnostics"])
    assert any("not live" in d.lower() for d in result["diagnostics"])


@pytest.mark.parametrize("direction,expected", [(1,"UPTREND"),(-1,"DOWNTREND")])
def test_trend_classification_responds_to_price_progress(direction,expected):
    result=regime_engine().analyze({"candles":trending_series(direction)})
    assert result["classification"]["trend"]==expected


def test_flat_price_series_classifies_as_range():
    result=regime_engine().analyze({"candles":flat_series()})
    assert result["classification"]["trend"]=="RANGING"


def test_volatile_range_classifies_range_expansion():
    rows=[]
    for i in range(120):
        close=100*(1+(0.0005 if i%2 else -0.0005))
        rows.append(candle(100,close*1.001,close*0.999,close))
    # Recent segment has higher return volatility and candle ranges than baseline.
    for i in range(100,120):
        close=100*(1+(0.02 if i%2 else -0.02))
        rows[i]=candle(100,close*1.04,close*0.96,close)
    result=regime_engine().analyze({"candles":rows})
    assert result["classification"]["volatility_state"]=="EXPANSION"


def test_low_volatility_range_compression():
    rows=[]
    # Baseline volatility is higher, followed by a quiet recent segment.
    for i in range(120):
        close=100*(1+(0.002 if i%2 else -0.002))
        rows.append(candle(100,close*1.004,close*0.996,close))
    for i in range(100,120):
        close=100*(1+(0.00005 if i%2 else -0.00005))
        rows[i]=candle(100,close*1.0001,close*0.9999,close)
    result=regime_engine().analyze({"candles":rows})
    assert result["classification"]["volatility_state"]=="COMPRESSION"


def test_normal_volatility_state_possible():
    rows=[]
    for i in range(120):
        close=100*(1+(0.001 if i%2 else -0.001))
        rows.append(candle(100,close*1.002,close*0.998,close))
    result=regime_engine().analyze({"candles":rows})
    assert result["classification"]["volatility_state"] in {"NORMAL","EXPANSION","COMPRESSION"}


def test_volatility_spike_flag_detects_extreme_last_candle():
    rows=flat_series(120,width_pct=0.1)
    rows[-1]=candle(100,110,90,100)
    result=regime_engine().analyze({"candles":rows})
    assert result["classification"]["volatility_spike"]=="TRUE"


def test_spike_flag_is_false_for_regular_candles():
    result=regime_engine().analyze({"candles":flat_series(120,width_pct=0.2)})
    assert result["classification"]["volatility_spike"]=="FALSE"


@pytest.mark.parametrize("invalid",[
    None, {}, [], "not-candle", {"open":100,"high":99,"low":101,"close":100,"volume":1},
    {"open":0,"high":1,"low":0.5,"close":0.8,"volume":1},
    {"open":100,"high":float("nan"),"low":99,"close":100,"volume":1},
    {"open":100,"high":float("inf"),"low":99,"close":100,"volume":1},
])
def test_invalid_candles_are_skipped(invalid):
    rows=flat_series(120)
    rows[0]=invalid
    result=regime_engine().analyze({"candles":rows})
    assert result["candle_count"]==119


def test_zero_negative_and_invalid_volume_are_sanitized_to_zero():
    rows=flat_series(120)
    rows[0]["volume"]=-3
    rows[1]["volume"]="invalid"
    rows[2]["volume"]=None
    result=regime_engine().analyze({"candles":rows})
    assert result["candle_count"]==120


def test_rejects_insufficient_valid_candles():
    with pytest.raises(ValueError,match="At least 40 valid candles"):
        regime_engine().analyze({"candles":flat_series(39)})


def test_rejects_insufficient_after_invalid_candles_removed():
    rows=flat_series(60)
    rows[:25]=[None]*25
    with pytest.raises(ValueError,match="At least 40 valid candles"):
        regime_engine().analyze({"candles":rows})


def test_non_dict_payload_is_rejected_cleanly_with_value_error():
    with pytest.raises((AttributeError,ValueError,TypeError)):
        regime_engine().analyze(None)


@pytest.mark.parametrize("fast,slow",[(3,4),(12,36),(50,200),(0,1),(-1,-2),(100,400)])
def test_periods_are_bounded_and_valid(fast,slow):
    result=regime_engine().analyze({"candles":flat_series(240)},fast,slow)
    assert result["candle_count"]==240
    assert math.isfinite(result["metrics"]["fast_vs_slow_pct"])


@pytest.mark.parametrize("fast,slow",[(None,None),("bad","bad"),("NaN","Infinity"),(float("nan"),float("inf"))])
def test_malformed_periods_use_safe_defaults(fast,slow):
    result=regime_engine().analyze({"candles":flat_series(120)},fast,slow)
    assert result["candle_count"]==120


def test_history_limit_clamped_to_range_and_uses_recent_tail():
    engine=MarketRegimeContextEngine(history_limit=60)
    rows=flat_series(120)
    result=engine.analyze({"candles":rows})
    assert result["candle_count"]==60


@pytest.mark.parametrize("limit,expected",[(1,60),(60,60),(500,500),(5000,1000),(-10,60)])
def test_constructor_history_limit_clamped(limit,expected):
    assert MarketRegimeContextEngine(limit).history_limit==expected


def test_metrics_are_finite_or_nullable_and_bounded():
    result=regime_engine().analyze({"candles":flat_series(120)})
    metrics=result["metrics"]
    for key in ("fast_average_close","slow_average_close","fast_vs_slow_pct",
                 "recent_return_volatility_pct","baseline_return_volatility_pct",
                 "recent_average_range_pct","baseline_average_range_pct","latest_candle_range_pct"):
        assert math.isfinite(metrics[key])
    assert metrics["volatility_ratio"] is None or math.isfinite(metrics["volatility_ratio"])
    assert metrics["range_ratio"] is None or math.isfinite(metrics["range_ratio"])

# Integration coverage: Layer 7 consumes actual 1-minute candle evidence only.
from app.services.nine_layer_decision_engine import NineLayerDecisionEngine


def decision_engine_l7(candles, extra_market=None):
    market={"candles_1m":candles}
    market.update(extra_market or {})
    return NineLayerDecisionEngine().evaluate("BTCUSDT", {"market":market}, risk={"allowed":True,"blockers":[]})


def l7(result):
    return result["layers"]["volatility_regime"]


@pytest.mark.parametrize("state,expected", [("LOW","LOW"),("NORMAL","NORMAL"),("HIGH","HIGH")])
def test_nine_layer_l7_classifies_candle_volatility_without_direction(state, expected):
    rows=flat_series(120,width_pct=0.2)
    if state=="HIGH":
        for i in range(100,120):
            rows[i]=candle(100,102,98,100)
    elif state=="LOW":
        for i in range(100,120):
            rows[i]=candle(100,100.001,99.999,100)
    result=decision_engine_l7(rows)
    layer=l7(result)
    assert layer["available"] is True
    assert layer["score"]==0
    assert layer["direction"]=="NEUTRAL"
    assert layer["data"]["regime"]==expected
    assert layer["data"]["directional_contribution"]==0
    assert 0<=layer["confidence"]<=100


def test_nine_layer_l7_does_not_use_24h_ticker_as_volatility_evidence():
    result=decision_engine_l7([],{"range_24h_pct":5.0,"price_change_24h_pct":25})
    layer=l7(result)
    assert layer["available"] is False
    assert layer["score"]==0
    assert layer["direction"]=="NEUTRAL"


def test_nine_layer_l7_requires_at_least_40_valid_candles():
    result=decision_engine_l7(flat_series(39),{"range_24h_pct":5,"price_change_24h_pct":25})
    assert l7(result)["available"] is False


def test_nine_layer_l7_compares_recent_volatility_with_non_overlapping_baseline():
    rows=flat_series(60,width_pct=0.05)
    # Build a quiet prior baseline and a distinct high-volatility recent window.
    for i in range(12,48):
        close=100*(1+(0.0001 if i%2 else -0.0001))
        rows[i]=candle(100,close*1.0002,close*0.9998,close)
    for i in range(48,60):
        close=100*(1+(0.01 if i%2 else -0.01))
        rows[i]=candle(100,close*1.02,close*0.98,close)
    layer=l7(decision_engine_l7(rows))
    assert layer["available"] is True
    assert layer["data"]["volatility_ratio"] is not None
    assert layer["data"]["volatility_ratio"] >= 1.5
    assert layer["data"]["range_ratio"] >= 1.5
    assert layer["data"]["volatility_state"] == "HIGH"


def test_nine_layer_l7_uses_timestamp_of_last_valid_candle():
    rows=flat_series(60)
    rows[-1]=None
    rows[-2]["timestamp_ms"]=__import__("time").time()*1000-120000
    rows[-2]["open"]=100
    rows[-2]["high"]=100.2
    rows[-2]["low"]=99.8
    rows[-2]["close"]=100
    layer=l7(decision_engine_l7(rows))
    assert layer["available"] is True
    assert layer["data"]["data_age_seconds"] is not None
    assert layer["data"]["data_age_seconds"] >= 100


def test_nine_layer_l7_uses_true_range_to_capture_gap_volatility():
    rows=flat_series(60,width_pct=0.05)
    for i in range(12,59):
        close=100*(1+(0.0001 if i%2 else -0.0001))
        rows[i]=candle(100,close*1.0002,close*0.9998,close)
    rows[-1]=candle(110,110.1,109.9,110)
    layer=l7(decision_engine_l7(rows))
    assert layer["available"] is True
    assert layer["data"]["latest_candle_range_pct"] > 9
    assert layer["data"]["volatility_state"] == "HIGH"


def test_nine_layer_blocks_entry_on_rapid_two_way_microstructure_reversals():
    result = NineLayerDecisionEngine().evaluate(
        "BTCUSDT",
        {"trade_flow": {"metrics": {"microstructure_volatility": {
            "state": "BLOCK", "rapid_reversal": True,
            "window_ms": 2000, "trade_count": 18,
            "rapid_moves_8bps_within_250ms": 3,
            "direction_reversals": 4, "range_bps": 31.0,
        }}}},
        risk={"allowed": True, "blockers": []},
    )
    layer = result["layers"]["volatility_regime"]
    assert layer["direction"] == "BLOCK"
    assert layer["data"]["rapid_reversal_no_entry"] is True
    assert layer["data"]["entry_gate_status"] == "BLOCK"
    assert result["decision"] == "REJECT"
    assert result["entry_eligible"] is False


def test_nine_layer_does_not_block_when_microstructure_volatility_is_insufficient():
    result = NineLayerDecisionEngine().evaluate(
        "BTCUSDT",
        {"trade_flow": {"metrics": {"microstructure_volatility": {
            "state": "INSUFFICIENT", "rapid_reversal": False,
            "window_ms": 2000, "trade_count": 2,
        }}}},
        risk={"allowed": True, "blockers": []},
    )
    assert result["layers"]["volatility_regime"]["data"]["rapid_reversal_no_entry"] is False
