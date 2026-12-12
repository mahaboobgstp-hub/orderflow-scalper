import math
import pytest

from app.services.nine_layer_decision_engine import NineLayerDecisionEngine


def context_for_score(score, coverage=20, age=0):
    # Choose component inputs that all normalize to the requested composite score.
    return {
        "btc_change_pct": score / 50,
        "breadth_pct": 50 + score / 2,
        "average_change_pct": score / 100,
        "coverage_count": coverage,
        "age_seconds": age,
    }


def evaluate_context(context, config=None):
    return NineLayerDecisionEngine(config).evaluate(
        "BTCUSDT", {"broader_context": context},
        risk={"allowed": True, "blockers": []},
    )["layers"]["broader_market_context"]


@pytest.mark.parametrize(("score", "direction"), [
    (10, "BUY"), (100, "BUY"), (14.99, "BUY"), (9.99, "NEUTRAL"),
    (0, "NEUTRAL"), (-9.99, "NEUTRAL"), (-10, "SELL"), (-14.99, "SELL"), (-100, "SELL"),
])
def test_l8_composite_direction_threshold_and_clamping(score, direction):
    layer = evaluate_context(context_for_score(score))
    assert layer["available"] is True
    assert layer["score"] == max(-100, min(100, score))
    assert layer["direction"] == direction


@pytest.mark.parametrize("bad_value", [None, "invalid", float("nan"), float("inf"), float("-inf")])
def test_l8_missing_or_nonfinite_btc_component_is_unavailable(bad_value):
    context = context_for_score(30)
    context["btc_change_pct"] = bad_value
    layer = evaluate_context(context)
    assert layer["available"] is False
    assert layer["score"] is None
    assert layer["direction"] == "NEUTRAL"


@pytest.mark.parametrize("context", [None, {}, [], "bad-shape", {"btc_change_pct": 1}])
def test_l8_missing_or_malformed_context_is_unavailable(context):
    layer = evaluate_context(context)
    assert layer["available"] is False
    assert layer["score"] is None


@pytest.mark.parametrize("coverage,age", [(0, 0), (20, 0), (80, 5), (1000, 1000)])
def test_l8_confidence_is_evidence_based_and_bounded(coverage, age):
    context = context_for_score(20, coverage=coverage, age=age)
    layer = evaluate_context(context)
    assert 0 <= layer["confidence"] <= 100
    assert math.isfinite(layer["confidence"])
    if coverage == 0:
        assert layer["confidence"] < 100


def test_l8_incomplete_context_does_not_fall_back_to_legacy_ticker_score():
    layer = evaluate_context({"score": 90, "confidence": 95, "reasons": ["legacy proxy"]})
    assert layer["available"] is False
    assert layer["score"] is None


def test_l8_composite_evidence_components_are_exposed():
    layer = evaluate_context({
        "btc_change_pct": 1.0, "breadth_pct": 75.0,
        "average_change_pct": 0.5, "coverage_count": 80, "age_seconds": 0,
    })
    assert layer["available"] is True
    assert layer["score"] == 50.0
    assert layer["data"]["components"]["btc"] == 50.0
    assert layer["data"]["components"]["breadth"] == 50.0
    assert layer["data"]["components"]["average_return"] == 50.0
    assert 0 <= layer["confidence"] <= 100


def test_l8_context_only_is_not_enough_to_force_trade_decision():
    result = NineLayerDecisionEngine().evaluate(
        "BTCUSDT", {"broader_context": context_for_score(90)},
        risk={"allowed": True, "blockers": []},
    )
    layer = result["layers"]["broader_market_context"]
    assert layer["available"] is True
    assert result["decision"] == "REJECT"
    assert result["entry_eligible"] is False
    assert result["mode"] == "BINANCE_FUTURES_DEMO_ONLY"
    assert result["live_execution_enabled"] is False


@pytest.mark.parametrize("score", [90, -90])
def test_l8_broader_context_is_independent_of_symbol_without_other_layers(score):
    result = NineLayerDecisionEngine().evaluate(
        "ALTUSDT", {"broader_context": context_for_score(score)},
        risk={"allowed": True, "blockers": []},
    )
    assert result["layers"]["broader_market_context"]["score"] == score
    assert result["directional_layers_available"] == 1
    assert result["decision"] == "REJECT"


def test_l8_requires_positive_market_coverage():
    context = context_for_score(40, coverage=0)
    layer = evaluate_context(context)
    assert layer["available"] is False
    assert layer["score"] is None


def test_l8_configurable_direction_threshold_defaults_to_ten():
    assert evaluate_context(context_for_score(10))["direction"] == "BUY"
    assert evaluate_context(context_for_score(-10))["direction"] == "SELL"


def test_l8_custom_direction_threshold_is_respected():
    assert evaluate_context(context_for_score(14), {"broader_context_direction_threshold": 15})["direction"] == "NEUTRAL"
    assert evaluate_context(context_for_score(15), {"broader_context_direction_threshold": 15})["direction"] == "BUY"
