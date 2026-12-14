import pytest

from app.services.momentum_survival import MomentumSurvivalEngine


def features(index=0):
    return {
        "price_move_pct": 0.12,
        "delta_ratio": 0.35,
        "book_imbalance": 0.25,
        "path_efficiency": 0.8,
        "spread_pct": 0.03,
    }


def feed(engine, symbol="SOLUSDT", count=220, start=1_000_000):
    for i in range(count):
        # Smooth deterministic path with small oscillations; no random test flakiness.
        price = 100.0 + (i * 0.002) + ((i % 4) - 1.5) * 0.0005
        timestamp = start + i * 5000
        engine.observe(symbol, timestamp, price, features(i))
        engine.mark_candidate(
            symbol, "BUY", timestamp, f"{symbol}-{i}",
            {"price": price, "feature_vector": features(i), "decision_snapshot": {"test": True}},
        )


def test_warming_up_never_claims_untrained_probabilities():
    engine = MomentumSurvivalEngine(min_samples=10)
    feed(engine, count=15)
    result = engine.predict("SOLUSDT", "BUY", features())
    assert result["status"] == "WARMING_UP"
    assert result["execution_authorized"] is False
    assert result["predictions"] == {}


def test_forward_labels_produce_all_horizons_after_warmup():
    engine = MomentumSurvivalEngine(min_samples=10)
    feed(engine, count=220)
    result = engine.predict("SOLUSDT", "BUY", features())
    assert result["status"] == "RESEARCH_READY"
    assert result["mode"] == "SHADOW_ONLY"
    assert set(result["predictions"]) == {"5", "10", "15", "20", "30", "60"}
    for prediction in result["predictions"].values():
        assert 0.0 <= prediction["continuation_probability"] <= 1.0
        assert prediction["mfe_median_pct"] >= 0.0
        assert prediction["mae_p75_pct"] >= 0.0
        assert prediction["comparable_samples"] >= 10
    assert engine.status()["labelled_examples"] == len(engine._samples["SOLUSDT"])


def test_sparse_symbol_uses_cross_symbol_nearest_neighbour_fallback():
    engine = MomentumSurvivalEngine(min_samples=10)
    feed(engine, symbol="SOLUSDT", count=220)
    result = engine.predict("ETHUSDT", "BUY", features())
    assert result["status"] == "RESEARCH_READY"
    assert result["sample_scope"] == "CROSS_SYMBOL_NEAREST_NEIGHBOURS"
    assert result["same_symbol_counts_by_horizon"] == {str(x): 0 for x in (5, 10, 15, 20, 30, 60)}
    assert all(item["sample_scope"] == "CROSS_SYMBOL_NEAREST_NEIGHBOURS"
               for item in result["predictions"].values())


def test_pooled_fallback_prefers_same_symbol_when_enough_examples_exist():
    engine = MomentumSurvivalEngine(min_samples=10)
    feed(engine, symbol="SOLUSDT", count=220)
    feed(engine, symbol="ETHUSDT", count=220)
    result = engine.predict("SOLUSDT", "BUY", features())
    assert result["status"] == "RESEARCH_READY"
    assert result["sample_scope"] == "SAME_SYMBOL"


def test_non_monotonic_observations_are_rejected():
    engine = MomentumSurvivalEngine()
    assert engine.observe("BTCUSDT", 10000, 100, features())["accepted"] is True
    rejected = engine.observe("BTCUSDT", 10000, 101, features())
    assert rejected == {"accepted": False, "reason": "NON_MONOTONIC_TIMESTAMP"}


def test_large_observation_gap_resets_unmatured_paths():
    engine = MomentumSurvivalEngine(max_observation_gap_ms=8000)
    engine.observe("BTCUSDT", 10000, 100, features())
    engine.observe("BTCUSDT", 30000, 101, features())
    assert engine.status()["rejected_observation_gaps"] == 1
    assert len(engine._pending["BTCUSDT"]) == 1


def test_invalid_direction_does_not_generate_prediction():
    engine = MomentumSurvivalEngine()
    result = engine.predict("BTCUSDT", "HOLD", features())
    assert result["status"] == "NOT_APPLICABLE"
    assert result["execution_authorized"] is False


@pytest.mark.parametrize("price", [0, -1, float("nan"), float("inf"), None])
def test_invalid_prices_are_rejected(price):
    engine = MomentumSurvivalEngine()
    assert engine.observe("BTCUSDT", 10000, price, features())["accepted"] is False


def test_cached_prediction_is_available_only_after_async_cache_update():
    engine = MomentumSurvivalEngine(min_samples=10)
    feed(engine, count=220)
    cached = engine.predict_and_cache("SOLUSDT", "BUY", features(), now_ms=2_100_000)
    assert cached["status"] == "RESEARCH_READY"
    fresh = engine.latest_prediction("SOLUSDT", "BUY", now_ms=2_105_000, max_age_ms=10000)
    assert fresh["cache_status"] == "FRESH"
    assert fresh["age_ms"] == 5000
    stale = engine.latest_prediction("SOLUSDT", "BUY", now_ms=2_120_001, max_age_ms=10000)
    assert stale["status"] == "STALE"
    assert stale["execution_authorized"] is False


def test_incomplete_feature_vector_is_rejected_not_filled_with_neutral_values():
    engine = MomentumSurvivalEngine()
    result = engine.observe("SOLUSDT", 10000, 100, {"price_move_pct": 0.1})
    assert result == {"accepted": False, "reason": "INCOMPLETE_FEATURE_VECTOR"}
    prediction = engine.predict("SOLUSDT", "BUY", {"price_move_pct": 0.1})
    assert prediction["status"] == "INSUFFICIENT_FEATURES"
    assert prediction["execution_authorized"] is False


def test_only_directional_candidate_origins_enter_training_corpus():
    engine = MomentumSurvivalEngine(min_samples=10)
    for i in range(220):
        timestamp = 1_000_000 + i * 5000
        price = 100 + i * 0.002
        engine.observe("SOLUSDT", timestamp, price, features(i))
        if i in (0, 30, 60, 90, 120, 150, 180):
            engine.mark_candidate(
                "SOLUSDT", "BUY", timestamp, f"candidate-{i}",
                {"price": price, "feature_vector": features(i)},
            )
    assert engine.status()["labelled_examples"] > 0
    assert all(sample.get("sample_id", "").startswith("candidate-")
               for sample in engine._samples["SOLUSDT"])


def test_durable_completed_samples_hydrate_same_symbol_estimator():
    source = MomentumSurvivalEngine(min_samples=10)
    feed(source, count=220)
    durable_rows = [{
        "id": sample.get("sample_id"),
        "symbol": "SOLUSDT",
        "observed_at_ms": sample["timestamp_ms"],
        "feature_vector": features(),
        "labels": {
            **{str(k): v for k, v in sample["labels"].items()},
            "forward_path": [
                {"offset_ms": offset, "return_pct": ret}
                for offset, ret in sample.get("forward_path", [])
            ],
        },
        "label_status": "COMPLETE",
    } for sample in source._samples["SOLUSDT"]]
    restored = MomentumSurvivalEngine(min_samples=10)
    loaded = restored.load_completed_samples("SOLUSDT", durable_rows)
    assert loaded == len(durable_rows)
    result = restored.predict("SOLUSDT", "BUY", features())
    assert result["status"] == "RESEARCH_READY"


def test_observation_gap_emits_incomplete_candidate_label():
    engine = MomentumSurvivalEngine(max_observation_gap_ms=8000)
    engine.observe("SOLUSDT", 10000, 100, features())
    engine.mark_candidate("SOLUSDT", "BUY", 10000, "gap-candidate", {
        "price": 100, "feature_vector": features(),
    })
    result = engine.observe("SOLUSDT", 30000, 101, features())
    assert result["completed_samples"] == [{
        "id": "gap-candidate", "symbol": "SOLUSDT",
        "label_status": "INCOMPLETE_GAP", "labelled_at_ms": 30000,
    }]


def test_candidate_origin_preserves_initial_stage4_disposition():
    engine = MomentumSurvivalEngine()
    engine.observe("SOLUSDT", 10000, 100, features())
    record = engine.mark_candidate("SOLUSDT", "BUY", 10000, "candidate-disposition", {
        "price": 100, "feature_vector": features(),
        "stage4_status": "NOT_QUALIFIED",
    })
    assert record["stage4_status"] == "NOT_QUALIFIED"


def test_cross_symbol_pool_hydrates_and_deduplicates_durable_rows():
    source = MomentumSurvivalEngine(min_samples=10)
    for symbol in ("SOLUSDT", "ETHUSDT", "XRPUSDT"):
        feed(source, symbol=symbol, count=30)
    rows = []
    for symbol, samples in source._samples.items():
        for sample in samples:
            rows.append({
                "id": sample["sample_id"], "symbol": symbol,
                "observed_at_ms": sample["timestamp_ms"],
                "feature_vector": features(),
                "labels": {
                    **{str(k): v for k, v in sample["labels"].items()},
                    "forward_path": [
                        {"offset_ms": offset, "return_pct": ret}
                        for offset, ret in sample.get("forward_path", [])
                    ],
                },
                "label_status": "COMPLETE",
            })
    restored = MomentumSurvivalEngine(min_samples=10)
    loaded = restored.load_pooled_completed_samples(rows)
    assert loaded == len(rows)
    assert restored.load_completed_samples("SOLUSDT", [r for r in rows if r["symbol"] == "SOLUSDT"]) == 0
    result = restored.predict("ADAUSDT", "BUY", features())
    assert result["status"] == "RESEARCH_READY"
    assert result["sample_scope"] == "CROSS_SYMBOL_NEAREST_NEIGHBOURS"



def test_barrier_assessment_reports_tp_before_sl_and_withholds_net_without_costs():
    engine = MomentumSurvivalEngine(min_samples=10)
    feed(engine, count=220)
    result = engine.barrier_assessment(
        "SOLUSDT", "BUY", take_profit_pct=0.001, stop_loss_pct=0.001,
        features=features(),
    )
    assert result["status"] == "RESEARCH_ESTIMATE"
    assert result["mode"] == "SHADOW_ONLY"
    assert result["execution_authorized"] is False
    for prediction in result["barrier_predictions"].values():
        assert prediction["status"] == "RESEARCH_ESTIMATE"
        assert 0.0 <= prediction["tp_before_sl_probability"] <= 1.0
        assert 0.0 <= prediction["stop_loss_probability"] <= 1.0
        assert prediction["tp_before_sl_probability"] + prediction["stop_loss_probability"] + prediction["expiry_probability"] == pytest.approx(1.0)
        assert prediction["expected_net_price_return_pct"] is None
        assert prediction["cost_model_complete"] is False
        assert prediction["path_resolution_ms"] == 5000


def test_barrier_assessment_calculates_net_return_only_with_complete_cost_inputs():
    engine = MomentumSurvivalEngine(min_samples=10)
    feed(engine, count=220)
    gross = engine.barrier_assessment(
        "SOLUSDT", "BUY", 0.001, 0.001, features(),
    )["barrier_predictions"]["5"]["expected_gross_price_return_pct"]
    result = engine.barrier_assessment(
        "SOLUSDT", "BUY", 0.001, 0.001, features(),
        fee_round_trip_pct=0.01,
        slippage_round_trip_pct=0.02,
        funding_cost_pct=0.03,
    )
    prediction = result["barrier_predictions"]["5"]
    assert prediction["cost_model_complete"] is True
    assert prediction["expected_net_price_return_pct"] == pytest.approx(gross - 0.06)


def test_barrier_assessment_warms_up_when_durable_samples_have_no_forward_path():
    engine = MomentumSurvivalEngine(min_samples=10)
    feed(engine, count=220)
    for sample in engine._samples["SOLUSDT"]:
        sample["forward_path"] = []
    result = engine.barrier_assessment("SOLUSDT", "BUY", 0.2, 0.1, features())
    assert result["status"] == "WARMING_UP"
    assert all(item["status"] == "WARMING_UP"
               for item in result["barrier_predictions"].values())
