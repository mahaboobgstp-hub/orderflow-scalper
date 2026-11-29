from app.services.opportunity_ranker import OpportunityRanker


def row(symbol, volume, spread, range_pct, trades, momentum, accel=1.0):
    return {
        "symbol": symbol,
        "quote_volume_24h": volume,
        "spread_pct": spread,
        "range_24h_pct": range_pct,
        "trade_count_24h": trades,
        "price_change_24h_pct": momentum,
        "volume_acceleration_ratio_5m": accel,
    }


def test_ranker_sorts_high_quality_rows_and_exposes_components():
    result = OpportunityRanker().rank([
        row("LOW", 1_000_000, 0.3, 0.2, 500, -5, None),
        row("HIGH", 30_000_000, 0.02, 10, 25_000, 8, 2.5),
    ])
    assert result["mode"] == "READ_ONLY_PUBLIC_MARKET_DATA"
    assert result["trade_signal"] is False
    assert result["execution_enabled"] is False
    assert result["markets"][0]["symbol"] == "HIGH"
    components = result["markets"][0]["phase_c_score_components"]
    assert set(components) == {
        "volume", "spread", "range", "trade_activity", "momentum_proxy", "activity_acceleration"
    }
    assert result["markets"][0]["phase_c_rank"] == 1


def test_quality_flags_and_filtered_status_are_reported():
    result = OpportunityRanker().rank([
        row("BAD", 100, 0.5, 0, 0, -50, None),
    ])
    market = result["markets"][0]
    assert "LOW_VOLUME" in market["phase_c_quality_flags"]
    assert "WIDE_SPREAD" in market["phase_c_quality_flags"]
    assert "RANGE_UNAVAILABLE" in market["phase_c_quality_flags"]
    assert market["phase_c_review_status"] == "FILTERED"
    assert "ACTIVITY_ACCELERATION_UNAVAILABLE" in market["phase_c_quality_flags"]


def test_invalid_numeric_inputs_are_safely_defaulted():
    result = OpportunityRanker().rank([{
        "symbol": "SAFE",
        "quote_volume_24h": "NaN",
        "spread_pct": "inf",
        "range_24h_pct": None,
        "trade_count_24h": "bad",
        "price_change_24h_pct": None,
        "volume_acceleration_ratio_5m": "NaN",
    }])
    market = result["markets"][0]
    assert market["phase_c_score"] >= 0
    assert market["phase_c_review_status"] == "FILTERED"
    assert market["phase_c_quality_flags"]


def test_score_is_bounded_and_component_weights_sum_to_100():
    maximum = row("MAX", 30_000_000, 0.02, 8, 10_000, 10, 2.0)
    result = OpportunityRanker().rank([maximum])
    market = result["markets"][0]
    assert result["score_maximum"] == 100
    assert sum(result["score_weights"].values()) == 100
    assert market["phase_c_score"] == 100
    assert sum(market["phase_c_score_components"].values()) == 100


def test_acceleration_only_rewards_increase_above_baseline():
    rows = [
        row("COOL", 5_000_000, 0.12, 8, 10_000, 0, 0.5),
        row("STABLE", 5_000_000, 0.12, 8, 10_000, 0, 1.0),
        row("FAST", 5_000_000, 0.12, 8, 10_000, 0, 2.0),
    ]
    markets = {m["symbol"]: m for m in OpportunityRanker().rank(rows)["markets"]}
    assert markets["COOL"]["phase_c_score_components"]["activity_acceleration"] == 0
    assert markets["STABLE"]["phase_c_score_components"]["activity_acceleration"] == 0
    assert markets["FAST"]["phase_c_score_components"]["activity_acceleration"] == 5


def test_scanner_volume_field_name_is_recognized_and_components_are_capped():
    result = OpportunityRanker().rank([{
        "symbol": "FIELD",
        "quote_volume_24h": 20_000_000,
        "spread_pct": 0.01,
        "range_24h_pct": 50,
        "trade_count_24h": 100_000,
        "price_change_24h_pct": 100,
        "volume_acceleration_ratio_5m": 100,
    }])
    market = result["markets"][0]
    components = market["phase_c_score_components"]
    assert components["volume"] == 25
    assert components["spread"] == 20
    assert components["range"] == 15
    assert components["trade_activity"] == 20
    assert components["momentum_proxy"] == 15
    assert components["activity_acceleration"] == 5
    assert market["phase_c_score"] <= 100
