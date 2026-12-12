import pytest
from app.services.nine_layer_decision_engine import NineLayerDecisionEngine

def eval_market(market,config=None):
    return NineLayerDecisionEngine(config).evaluate("BTCUSDT",{"market":market,"imbalance":{"metrics":{"weighted_imbalance":0.2}},"trade_flow":{"metrics":{"delta_ratio":0.2,"price_move_pct":0.2},"trade_count":20}},risk={"allowed":True,"blockers":[]})

def l6(result):
    return result["layers"]["spread_liquidity"]

def test_layer6_good_spread_and_volume_pass_gate():
    r=eval_market({"spread_pct":0.08,"quote_volume_24h":5_000_000})
    assert l6(r)["available"]
    assert l6(r)["direction"]=="NEUTRAL"
    assert l6(r)["score"]==60
    assert l6(r)["data"]["passed"] is True
    assert l6(r)["data"]["gate_status"]=="PASS"
    assert l6(r)["data"]["directional_contribution"]==0
    assert r["decision"]!="REJECT"

def test_layer6_spread_above_limit_blocks():
    r=eval_market({"spread_pct":0.13,"quote_volume_24h":5_000_000})
    assert l6(r)["direction"]=="BLOCK"
    assert l6(r)["score"]==-100
    assert r["decision"]=="REJECT"
    assert l6(r)["data"]["gate_status"]=="BLOCK"

def test_layer6_volume_below_minimum_blocks():
    r=eval_market({"spread_pct":0.08,"quote_volume_24h":4_999_999})
    assert l6(r)["direction"]=="BLOCK"
    assert l6(r)["score"]==-60
    assert l6(r)["data"]["gate_status"]=="BLOCK"
    assert r["decision"]=="REJECT"

@pytest.mark.parametrize("market",[
    {}, {"spread_pct":0.08}, {"quote_volume_24h":5_000_000},
    {"spread_pct":None,"quote_volume_24h":5_000_000},
    {"spread_pct":0.08,"quote_volume_24h":None},
    {"spread_pct":"bad","quote_volume_24h":5_000_000},
    {"spread_pct":0.08,"quote_volume_24h":"bad"},
    {"spread_pct":float("nan"),"quote_volume_24h":5_000_000},
    {"spread_pct":0.08,"quote_volume_24h":float("inf")},
])
def test_layer6_missing_or_invalid_market_data_fails_closed(market):
    r=eval_market(market)
    assert l6(r)["direction"]=="BLOCK"
    assert r["decision"]=="REJECT"

@pytest.mark.parametrize("spread,volume",[
    (-0.01,5_000_000),(0.08,-1),(float("-inf"),5_000_000),
    (0.08,float("-inf"))
])
def test_layer6_negative_or_nonfinite_market_values_block(spread,volume):
    r=eval_market({"spread_pct":spread,"quote_volume_24h":volume})
    assert l6(r)["direction"]=="BLOCK"
    assert l6(r)["data"]["gate_status"]=="BLOCK"
    assert r["decision"]=="REJECT"

def test_layer6_exact_thresholds_are_accepted():
    r=eval_market({"spread_pct":0.12,"quote_volume_24h":5_000_000})
    assert l6(r)["direction"]=="NEUTRAL"
    assert l6(r)["score"]==60
    assert l6(r)["data"]["gate_status"]=="PASS"

def test_layer6_configurable_thresholds_apply():
    r=eval_market({"spread_pct":0.20,"quote_volume_24h":2_500_000},
        {"max_spread_pct":0.25,"min_24h_volume_usd":2_000_000})
    assert l6(r)["direction"]=="NEUTRAL"
    assert l6(r)["score"]==60
    assert l6(r)["data"]["gate_status"]=="PASS"
    assert l6(r)["data"]["spread_limit_pct"]==0.25
    assert l6(r)["data"]["volume_minimum"]==2_000_000

@pytest.mark.parametrize("config",[
    {"max_spread_pct":0}, {"max_spread_pct":-1},
    {"min_24h_volume_usd":-5},
    {"max_spread_pct":float("nan")}, {"min_24h_volume_usd":float("inf")}
])
def test_layer6_invalid_threshold_config_falls_back_to_safe_defaults(config):
    r=eval_market({"spread_pct":0.08,"quote_volume_24h":5_000_000},config)
    assert l6(r)["direction"]=="NEUTRAL"
    assert l6(r)["score"]==60
    assert l6(r)["data"]["gate_status"]=="PASS"
    assert l6(r)["data"]["spread_limit_pct"]==0.12
    assert l6(r)["data"]["volume_minimum"]==5_000_000

def test_layer6_minimum_orderbook_depth_is_enforced():
    config={"min_liquidity_usd":50_000}
    passed=eval_market({"spread_pct":0.08,"quote_volume_24h":5_000_000,"liquidity_usd":60_000},config)
    blocked=eval_market({"spread_pct":0.08,"quote_volume_24h":5_000_000,"liquidity_usd":49_999},config)
    missing=eval_market({"spread_pct":0.08,"quote_volume_24h":5_000_000},config)
    assert l6(passed)["direction"]=="NEUTRAL"
    assert l6(passed)["score"]==60
    assert l6(passed)["data"]["depth_valid"] is True
    assert l6(blocked)["direction"]=="BLOCK"
    assert l6(blocked)["data"]["depth_valid"] is False
    assert l6(blocked)["data"]["gate_status"]=="BLOCK"
    assert l6(blocked)["score"]==-80
    assert l6(missing)["direction"]=="BLOCK"
    assert l6(missing)["score"]==-80
    assert l6(missing)["data"]["gate_reason"]


def test_layer6_zero_volume_threshold_is_explicitly_allowed():
    result=eval_market({"spread_pct":0.08,"quote_volume_24h":1},{"min_24h_volume_usd":0})
    assert l6(result)["direction"]=="NEUTRAL"
    assert l6(result)["score"]==60
    assert l6(result)["data"]["gate_status"]=="PASS"
    assert l6(result)["data"]["volume_minimum"]==0


def test_market_regime_filter_toggle_removes_l7_directional_evidence():
    result=NineLayerDecisionEngine({"market_regime_filter_enabled":False}).evaluate(
        "BTCUSDT",{"market":{"range_24h_pct":5,"price_change_24h_pct":3}},
        risk={"allowed":True,"blockers":[]},
    )
    layer=result["layers"]["volatility_regime"]
    assert layer["available"] is False
    assert layer["score"]==0 and layer["direction"]=="NEUTRAL"


def test_layer6_every_failed_gate_has_finite_score_and_reason():
    cases = [
        ({"spread_pct": 0.13, "quote_volume_24h": 5_000_000}, -100),
        ({"spread_pct": 0.08, "quote_volume_24h": 4_999_999}, -60),
        ({"spread_pct": -0.01, "quote_volume_24h": 5_000_000}, -80),
        ({"spread_pct": 0.08, "quote_volume_24h": 5_000_000}, -80),
    ]
    for market, expected_score in cases:
        config = {"min_liquidity_usd": 50_000} if market["spread_pct"] == 0.08 and market["quote_volume_24h"] == 5_000_000 else None
        layer = l6(eval_market(market, config))
        assert layer["direction"] == "BLOCK"
        assert layer["score"] == expected_score
        assert layer["data"]["gate_status"] == "BLOCK"
        assert layer["data"]["gate_reason"]
        assert layer["data"]["directional_contribution"] == 0
