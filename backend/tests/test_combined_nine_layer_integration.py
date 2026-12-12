import pytest
from app.services.nine_layer_decision_engine import NineLayerDecisionEngine, LAYER_NAMES

@pytest.fixture
def engine():
    return NineLayerDecisionEngine({"decision_score_threshold":55,"directional_conflict_ratio":0.65})

def strong_buy_inputs():
    return {
        "imbalance":{"metrics":{"weighted_imbalance":0.95},"quality":{"score":95}},
        "absorption":{"metrics":{"buy_absorption_score":0.0,"sell_absorption_score":0.8},"quality":{"score":90}},
        "zones":{"zones":[{"interaction_state":"BREAKOUT_UP","zone_price":100}]},
        "trade_flow":{"metrics":{"delta_ratio":0.95,"price_move_pct":0.5,"momentum_activity":"ACCELERATING"},"trade_count":40},
        "market":{"spread_pct":0.02,"quote_volume_24h":50_000_000,"range_24h_pct":4,"price_change_24h_pct":25},
        "broader_context":{"score":50,"confidence":80,"reasons":["Synthetic bullish context"]},
    }

def allow_risk():
    return {"allowed":True,"blockers":[],"equity":10000}

def test_all_nine_layers_present_and_safe_paper_only(engine):
    r=engine.evaluate("BTCUSDT",strong_buy_inputs(),allow_risk())
    assert len(r["layers"])==9
    assert r["mode"]=="BINANCE_FUTURES_DEMO_ONLY" and r["live_execution_enabled"] is False
    assert r["demo_only"] is True

def test_synthetic_aligned_bullish_layers_produce_buy(engine):
    r=engine.evaluate("BTCUSDT",strong_buy_inputs(),allow_risk())
    assert r["decision"]=="BUY" and r["entry_eligible"] is True

def test_conflicting_bearish_layers_do_not_allow_buy(engine):
    x=strong_buy_inputs()
    x["trade_flow"]["metrics"]["delta_ratio"]=-0.95
    x["trade_flow"]["metrics"]["price_move_pct"]=-0.5
    x["zones"]["zones"][0]["interaction_state"]="BREAKOUT_DOWN"
    r=engine.evaluate("BTCUSDT",x,allow_risk())
    assert r["decision"] in ("SELL","HOLD")
    assert r["decision"]!="BUY"

@pytest.mark.parametrize("critical",["imbalance","trade_flow"])
def test_missing_critical_layer_fails_closed(engine,critical):
    x=strong_buy_inputs()
    if critical=="imbalance": x.pop("imbalance")
    else:
        x["trade_flow"]["metrics"].pop("delta_ratio")
        x["trade_flow"]["metrics"].pop("price_move_pct")
    r=engine.evaluate("BTCUSDT",x,allow_risk())
    assert r["decision"]=="REJECT"
    expected="order_book_imbalance" if critical=="imbalance" else "aggressive_order_flow"
    assert expected in r["critical_unavailable_layers"]

@pytest.mark.parametrize("market",[
    {"spread_pct":0.30,"quote_volume_24h":50_000_000,"range_24h_pct":4,"price_change_24h_pct":25},
    {"spread_pct":0.02,"quote_volume_24h":1_000_000,"range_24h_pct":4,"price_change_24h_pct":25},
    {"spread_pct":None,"quote_volume_24h":50_000_000,"range_24h_pct":4,"price_change_24h_pct":25},
])
def test_l6_conditions_block_entry(engine,market):
    x=strong_buy_inputs(); x["market"]=market
    r=engine.evaluate("BTCUSDT",x,allow_risk())
    assert r["decision"]=="REJECT" and r["entry_eligible"] is False

def test_risk_blocker_rejects_strong_signal(engine):
    r=engine.evaluate("BTCUSDT",strong_buy_inputs(),{"allowed":False,"blockers":["DAILY_LOSS_LIMIT_REACHED"]})
    assert r["decision"]=="REJECT"
    gate=r["layers"]["risk_execution"]
    assert gate["direction"]=="BLOCK"
    assert gate["score"]==0 and gate["confidence"]>0
    assert gate["data"]["gate_status"]=="BLOCK"
    assert gate["data"]["directional_contribution"]==0

def test_momentum_direction_independent_of_trade_delta(engine):
    x=strong_buy_inputs()
    x["trade_flow"]["metrics"]["delta_ratio"]=-1.0
    x["trade_flow"]["metrics"]["price_move_pct"]=0.4
    r=engine.evaluate("BTCUSDT",x,allow_risk())
    assert r["layers"]["momentum"]["direction"]=="BUY"
    assert r["layers"]["aggressive_order_flow"]["direction"]=="SELL"

def test_neutral_evidence_produces_hold(engine):
    x=strong_buy_inputs()
    x["imbalance"]["metrics"]["weighted_imbalance"]=0.0
    x["absorption"]["metrics"]={"buy_absorption_score":0.0,"sell_absorption_score":0.0}
    x["zones"]["zones"][0]["interaction_state"]="POSSIBLE_REJECTION"
    x["trade_flow"]["metrics"]["delta_ratio"]=0.0
    x["trade_flow"]["metrics"]["price_move_pct"]=0.0
    x["market"]["price_change_24h_pct"]=0.0
    x["broader_context"]["score"]=0
    assert engine.evaluate("BTCUSDT",x,allow_risk())["decision"]=="HOLD"

def test_nonfinite_critical_inputs_are_unavailable(engine):
    x=strong_buy_inputs()
    x["imbalance"]["metrics"]["weighted_imbalance"]=float("nan")
    x["trade_flow"]["metrics"]["delta_ratio"]=float("inf")
    r=engine.evaluate("BTCUSDT",x,allow_risk())
    assert not r["layers"]["order_book_imbalance"]["available"]
    assert not r["layers"]["aggressive_order_flow"]["available"]
    assert r["decision"]=="REJECT"

def test_missing_risk_permission_fails_closed(engine):
    assert engine.evaluate("BTCUSDT",strong_buy_inputs(),{})["decision"]=="REJECT"

def test_invalid_weight_overrides_are_ignored(engine):
    e=NineLayerDecisionEngine({"layer_weights":{"momentum":999,"order_book_imbalance":0}})
    assert e.weights["momentum"]==14 and e.weights["order_book_imbalance"]==20


def test_nine_layer_trace_schema_is_complete_and_bounded(engine):
    result = engine.evaluate("BTCUSDT", strong_buy_inputs(), allow_risk())
    assert set(result["layers"]) == set(LAYER_NAMES)
    required_fields = {"layer", "score", "direction", "confidence", "available", "reasons", "data"}
    for name in LAYER_NAMES:
        record = result["layers"][name]
        assert set(record) == required_fields
        assert record["layer"] == name
        assert record["direction"] in ("BUY", "SELL", "NEUTRAL", "BLOCK")
        assert isinstance(record["available"], bool)
        assert isinstance(record["reasons"], list)
        # Layer evidence is intentionally heterogeneous: structured objects or zone lists.
        assert isinstance(record["data"], (dict, list))
        assert type(record["confidence"]) in (int, float)
        assert 0 <= record["confidence"] <= 100
        if record["score"] is not None:
            assert type(record["score"]) in (int, float)
            assert -100 <= record["score"] <= 100


def test_absorption_insufficient_evidence_is_unavailable_not_zero(engine):
    x=strong_buy_inputs()
    x["absorption"]["score_available"]=False
    x["absorption"]["score_reason"]="INSUFFICIENT_VALID_TRADES"
    r=engine.evaluate("BTCUSDT",x,allow_risk())
    layer=r["layers"]["absorption"]
    assert layer["available"] is False
    assert layer["score"] is None
    assert any("INSUFFICIENT_VALID_TRADES" in reason for reason in layer["reasons"])


def test_absorption_current_tape_score_is_exposed_to_layer(engine):
    x=strong_buy_inputs()
    x["absorption"]["score_available"]=True
    x["absorption"]["progress_source"]="CURRENT_WINDOW_TRADE_TAPE"
    r=engine.evaluate("BTCUSDT",x,allow_risk())
    layer=r["layers"]["absorption"]
    assert layer["available"] is True
    assert layer["score"]==80.0
    assert any("CURRENT_WINDOW_TRADE_TAPE" in reason for reason in layer["reasons"])


def test_l9_never_changes_directional_score_or_consensus(engine):
    inputs=strong_buy_inputs()
    allowed=engine.evaluate("BTCUSDT",inputs,allow_risk())
    blocked=engine.evaluate("BTCUSDT",inputs,{"allowed":False,"blockers":["DAILY_LOSS_LIMIT_REACHED"]})
    assert allowed["score"]==blocked["score"]
    assert allowed["consensus_ratio"]==blocked["consensus_ratio"]
    assert allowed["decision"]=="BUY"
    assert blocked["decision"]=="REJECT"
    for result,status in ((allowed,"PASS"),(blocked,"BLOCK")):
        gate=result["layers"]["risk_execution"]
        assert gate["score"]==0
        assert gate["direction"]==("NEUTRAL" if status=="PASS" else "BLOCK")
        assert gate["data"]["gate_status"]==status
        assert gate["data"]["directional_contribution"]==0


def test_l9_weight_is_forced_to_zero_even_for_legacy_config():
    e=NineLayerDecisionEngine({"layer_weights":{"risk_execution":8}})
    assert e.weights["risk_execution"]==0


def test_directional_weights_match_agreed_100_point_model(engine):
    assert engine.weights == {
        "order_book_imbalance":20,"absorption":16,"liquidity_breakout":14,
        "aggressive_order_flow":20,"momentum":14,"spread_liquidity":0,
        "volatility_regime":0,"broader_market_context":16,"risk_execution":0,
    }


def test_l6_l7_l9_never_contribute_to_directional_score(engine):
    x=strong_buy_inputs()
    x["market"]["candles_1m"]=[]
    result=engine.evaluate("BTCUSDT",x,allow_risk())
    for name in ("spread_liquidity","volatility_regime","risk_execution"):
        layer=result["layers"][name]
        assert layer["direction"]=="NEUTRAL"
        assert layer["data"].get("directional_contribution",0)==0
    assert result["layers"]["spread_liquidity"]["score"]==60
    assert result["layers"]["spread_liquidity"]["data"]["gate_status"]=="PASS"
    assert result["layers"]["risk_execution"]["score"]==0


def test_l3_breakout_score_grades_extension_persistence_and_volume(engine):
    x=strong_buy_inputs()
    x["zones"]={
        "current_price_reference":{"mid":101.0},
        "trade_count":20,"analysis_timestamp_ms":__import__("time").time()*1000,
        "zones":[{"interaction_state":"BREAKOUT_UP","breakout_buffer_high":100.8,"breakout_buffer_low":99.0,
                  "touch_count":4,"trade_volume_in_cluster":50,"distance_to_zone_pct":0.1}],
    }
    x["market"]["volume_acceleration_ratio_5m"]=1.5
    layer=engine.evaluate("BTCUSDT",x,allow_risk())["layers"]["liquidity_breakout"]
    assert layer["available"] is True
    assert layer["score"]>0
    assert layer["data"]["score_components"]["extension"]>0
    assert 0<=layer["confidence"]<=100


def test_l3_does_not_assign_arbitrary_directional_score_without_buffer_evidence(engine):
    x=strong_buy_inputs()
    layer=engine.evaluate("BTCUSDT",x,allow_risk())["layers"]["liquidity_breakout"]
    assert layer["available"] is False
    assert layer["score"] is None
    assert any("incomplete" in reason.lower() for reason in layer["reasons"])


def test_l8_rejects_legacy_btc_only_score_without_full_market_context(engine):
    x=strong_buy_inputs()
    x["broader_context"]={"score":85,"confidence":95,"reasons":["Legacy ticker proxy"]}
    layer=engine.evaluate("BTCUSDT",x,allow_risk())["layers"]["broader_market_context"]
    assert layer["available"] is False
    assert layer["score"] is None


def test_l3_and_l5_use_shared_evidence_confidence_framework(engine):
    x=strong_buy_inputs()
    x["zones"]={
        "current_price_reference":{"mid":101.0},
        "trade_count":20,
        "analysis_timestamp_ms":__import__("time").time()*1000,
        "zones":[{"interaction_state":"BREAKOUT_UP","breakout_buffer_high":100.8,
                  "breakout_buffer_low":99.0,"touch_count":4,
                  "trade_volume_in_cluster":50,"distance_to_zone_pct":0.1}],
    }
    x["market"]["volume_acceleration_ratio_5m"]=1.5
    result=engine.evaluate("BTCUSDT",x,allow_risk())
    assert result["layers"]["liquidity_breakout"]["confidence"] > 0
    assert result["layers"]["momentum"]["confidence"] > 0
    assert result["layers"]["liquidity_breakout"]["confidence"] <= 100
    assert result["layers"]["momentum"]["confidence"] <= 100


def test_l6_exposes_pass_or_block_and_its_gate_score(engine):
    good=engine.evaluate("BTCUSDT",strong_buy_inputs(),allow_risk())["layers"]["spread_liquidity"]
    assert good["data"]["gate_status"]=="PASS"
    assert good["direction"]=="NEUTRAL"
    assert good["score"]==60
    x=strong_buy_inputs()
    x["market"]["spread_pct"]=0.30
    bad=engine.evaluate("BTCUSDT",x,allow_risk())["layers"]["spread_liquidity"]
    assert bad["data"]["gate_status"]=="BLOCK"
    assert bad["direction"]=="BLOCK"
    assert bad["score"]==-100


def test_l8_broader_market_context_is_directional_at_context_threshold(engine):
    x=strong_buy_inputs()
    x["broader_context"]={
        "btc_change_pct":0.5,"breadth_pct":55.0,"average_change_pct":0.2,
        "coverage_count":526,"age_seconds":2.0
    }
    layer=engine.evaluate("BTCUSDT",x,allow_risk())["layers"]["broader_market_context"]
    assert layer["available"] is True
    assert layer["score"]>10
    assert layer["direction"]=="BUY"
    assert layer["data"]["directional_role"]=="DIRECTIONAL_MARKET_CONTEXT"


def test_l8_context_score_near_fourteen_is_not_flattened_to_neutral(engine):
    x=strong_buy_inputs()
    x["broader_context"]={
        "btc_change_pct":0.4,"breadth_pct":54.0,"average_change_pct":0.1,
        "coverage_count":526,"age_seconds":2.0
    }
    layer=engine.evaluate("BTCUSDT",x,allow_risk())["layers"]["broader_market_context"]
    assert 10 <= layer["score"] < 15
    assert layer["direction"]=="BUY"


def test_l7_reports_trend_direction_separately_from_volatility_regime(engine):
    import time
    candles=[]
    start=int(time.time()*1000)-60*60*1000
    for i in range(60):
        close=100.0+i*0.2
        candles.append({"open":close-0.05,"high":close+0.1,"low":close-0.1,
                        "close":close,"timestamp_ms":start+i*60_000})
    x=strong_buy_inputs()
    x["market"]["candles_1m"]=candles
    layer=engine.evaluate("BTCUSDT",x,allow_risk())["layers"]["volatility_regime"]
    assert layer["available"] is True
    assert layer["direction"]=="NEUTRAL"
    assert layer["data"]["trend_direction"]=="BUY"
    assert layer["data"]["regime_role"]=="NON_DIRECTIONAL_VOLATILITY_CONTEXT"
