from app.api.market_alerts import calculate_market_score


def _market(symbol, drift=0.0003, volume=10.0):
    candles = []
    price = 100.0
    for index in range(30):
        if index >= 15:
            price *= 1.0 + drift
        candles.append({
            "open": price,
            "high": price * 1.0002,
            "low": price * 0.9998,
            "close": price,
            "volume": volume if index >= 15 else volume / 2,
        })
    return {"symbol": symbol, "spread_pct": 0.02, "candles_1m": candles}


def test_market_score_notifies_only_at_or_above_threshold():
    scan = {"markets": [_market(f"COIN{i}USDT") for i in range(8)]}
    result = calculate_market_score(scan)
    assert result["score"] >= 60
    assert result["notify"] is True
    assert result["threshold"] == 60


def test_market_score_suppresses_low_movement_choppy_conditions():
    markets = [_market(f"COIN{i}USDT", drift=0.0, volume=0.0) for i in range(8)]
    for row in markets:
        row["spread_pct"] = 1.0
    scan = {"markets": markets}
    result = calculate_market_score(scan)
    assert result["score"] < 60
    assert result["notify"] is False
    assert result["regime"] == "LOW_MOVEMENT_OR_FEE_DOMINATED"


def test_market_score_rejects_insufficient_symbol_history():
    try:
        calculate_market_score({"markets": [_market("BTCUSDT")] * 4})
    except ValueError as exc:
        assert "need at least 5" in str(exc)
    else:
        raise AssertionError("Expected insufficient-history ValueError")
