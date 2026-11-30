from app.services.opportunity_ranker import OpportunityRanker


def test_ranker_assigns_rank_and_explainable_components():
    ranker = OpportunityRanker()
    rows = [
        {"symbol": "LOWVOLUSDT", "quote_volume_24h": 1_000_000, "spread_pct": 0.2,
         "range_24h_pct": 5, "trade_count_24h": 2000, "price_change_24h_pct": 2,
         "volume_acceleration_ratio_5m": 1.2},
        {"symbol": "STRONGUSDT", "quote_volume_24h": 12_000_000, "spread_pct": 0.04,
         "range_24h_pct": 8, "trade_count_24h": 18000, "price_change_24h_pct": 4,
         "volume_acceleration_ratio_5m": 1.5},
    ]
    result = ranker.rank(rows)
    assert result["ranked_count"] == 2
    assert result["markets"][0]["symbol"] == "STRONGUSDT"
    assert result["markets"][0]["phase_c_rank"] == 1
    assert "phase_c_score_components" in result["markets"][0]
    assert result["markets"][0]["phase_c_review_status"] == "REVIEW_CANDIDATE"
    assert result["markets"][1]["phase_c_review_status"] == "FILTERED"


def test_ranker_handles_missing_and_nonfinite_values():
    ranker = OpportunityRanker()
    result = ranker.rank([
        {"symbol": "SAFEUSDT", "quote_volume_24h": "nan", "spread_pct": "inf",
         "range_24h_pct": 0, "trade_count_24h": None,
         "price_change_24h_pct": "bad", "volume_acceleration_ratio_5m": None},
        {},
        None,
    ])
    assert result["ranked_count"] == 1
    row = result["markets"][0]
    assert row["phase_c_rank"] == 1
    assert "ACTIVITY_ACCELERATION_UNAVAILABLE" in row["phase_c_quality_flags"]
    assert result["execution_enabled"] is False
    assert result["trade_signal"] is False


def test_ranker_component_caps_prevent_score_inflation():
    ranker = OpportunityRanker()
    row = ranker.rank([{
        "symbol": "EXTREMEUSDT", "quote_volume_24h": 1_000_000_000,
        "spread_pct": 0.00001, "range_24h_pct": 1_000,
        "trade_count_24h": 10_000_000, "price_change_24h_pct": 1_000,
        "volume_acceleration_ratio_5m": 1_000,
    }])["markets"][0]
    c = row["phase_c_score_components"]
    assert c["volume"] == 25
    assert c["spread"] == 20
    assert 14.8 <= c["range"] <= 15
    assert c["trade_activity"] == 20
    assert c["momentum_proxy"] == 15
    assert c["activity_acceleration"] == 5
    assert 99.8 <= row["phase_c_score"] <= 100


def test_ranker_scores_are_bounded_with_nonfinite_inputs():
    ranker = OpportunityRanker()
    rows = [
        {"symbol": "INVALIDUSDT", "quote_volume_24h": "nan", "spread_pct": "inf",
         "range_24h_pct": "nan", "trade_count_24h": "inf",
         "price_change_24h_pct": "nan", "volume_acceleration_ratio_5m": "inf"},
        {"symbol": "NORMALUSDT", "quote_volume_24h": 5_000_000, "spread_pct": 0.12,
         "range_24h_pct": 8, "trade_count_24h": 10_000,
         "price_change_24h_pct": 0, "volume_acceleration_ratio_5m": 1},
    ]
    result = ranker.rank(rows)
    for row in result["markets"]:
        assert 0 <= row["phase_c_score"] <= 100
        c = row["phase_c_score_components"]
        assert 0 <= c["volume"] <= 25
        assert 0 <= c["spread"] <= 20
        assert 0 <= c["range"] <= 15
        assert 0 <= c["trade_activity"] <= 20
        assert 0 <= c["momentum_proxy"] <= 15
        assert 0 <= c["activity_acceleration"] <= 5


def test_acceleration_score_rewards_only_above_baseline_ratio():
    ranker = OpportunityRanker()
    ratios = [0.5, 1.0, 1.5, 2.0, 4.0]
    scored = []
    for ratio in ratios:
        row = ranker.rank([{
            "symbol": f"R{ratio}USDT", "quote_volume_24h": 5_000_000,
            "spread_pct": 0.12, "range_24h_pct": 8, "trade_count_24h": 10_000,
            "price_change_24h_pct": 0, "volume_acceleration_ratio_5m": ratio,
        }])["markets"][0]
        scored.append(row["phase_c_score_components"]["activity_acceleration"])
    assert scored == [0, 0, 2.5, 5, 5]



def test_calibrated_curves_preserve_differentiation_below_component_caps():
    ranker = OpportunityRanker()
    moderate = ranker.rank([{
        "symbol": "MODERATEUSDT", "quote_volume_24h": 20_000_000,
        "spread_pct": 0.02, "range_24h_pct": 8,
        "trade_count_24h": 500_000, "price_change_24h_pct": 0,
        "volume_acceleration_ratio_5m": 1.0,
    }])["markets"][0]
    c = moderate["phase_c_score_components"]
    assert 0 < c["volume"] < 25
    assert 0 < c["spread"] < 20
    assert 0 < c["range"] < 15
    assert 0 < c["trade_activity"] < 20


def test_calibrated_score_curves_are_monotonic_for_quality_inputs():
    ranker = OpportunityRanker()
    samples = [
        {"symbol": "A", "quote_volume_24h": 5_000_000, "spread_pct": 0.10,
         "range_24h_pct": 4, "trade_count_24h": 100_000, "price_change_24h_pct": 0,
         "volume_acceleration_ratio_5m": 1.0},
        {"symbol": "B", "quote_volume_24h": 20_000_000, "spread_pct": 0.02,
         "range_24h_pct": 8, "trade_count_24h": 500_000, "price_change_24h_pct": 0,
         "volume_acceleration_ratio_5m": 1.5},
    ]
    scores = {row["symbol"]: row for row in ranker.rank(samples)["markets"]}
    assert scores["A"]["phase_c_score"] < scores["B"]["phase_c_score"]
    for row in scores.values():
        assert 0 <= row["phase_c_score"] <= 100
