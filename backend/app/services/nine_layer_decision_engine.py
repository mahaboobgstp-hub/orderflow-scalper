"""Unified nine-layer decision engine for autonomous PAPER-only research.

Detector outputs remain evidence, not trade instructions. Missing/invalid layers are
reported as unavailable and are not silently treated as neutral evidence.
"""
from __future__ import annotations
import math
from typing import Any

LAYER_NAMES = (
    "order_book_imbalance", "absorption", "liquidity_breakout",
    "aggressive_order_flow", "momentum", "spread_liquidity",
    "volatility_regime", "broader_market_context", "risk_execution",
)

def _finite(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (TypeError, ValueError):
        return None

def _layer(name, score=None, direction="NEUTRAL", confidence=0.0, available=False, reasons=None, data=None):
    score = _finite(score)
    return {"layer":name,"score":round(max(-100,min(100,score)),2) if score is not None else None,
            "direction":direction if direction in ("BUY","SELL","NEUTRAL","BLOCK") else "NEUTRAL",
            "confidence":round(max(0,min(100,_finite(confidence) or 0)),2),
            "available":bool(available),"reasons":list(reasons or []),"data":data or {}}

class NineLayerDecisionEngine:
    """Produces a scored BUY/SELL/HOLD/REJECT decision without executing orders."""
    DEFAULT_WEIGHTS = {
        "order_book_imbalance": 20, "absorption": 16, "liquidity_breakout": 14,
        "aggressive_order_flow": 20, "momentum": 14, "spread_liquidity": 0,
        "volatility_regime": 0, "broader_market_context": 16, "risk_execution": 0,
    }
    DIRECTIONAL_LAYERS = (
        "order_book_imbalance", "absorption", "liquidity_breakout",
        "aggressive_order_flow", "momentum", "broader_market_context",
    )
    def __init__(self, config:dict[str,Any]|None=None):
        self.config=dict(config or {})
        weights=dict(self.DEFAULT_WEIGHTS)
        # Directional weights are fixed by the agreed 100-point model.
        # Legacy persisted overrides must not silently change the model.
        weights = dict(self.DEFAULT_WEIGHTS)
        self.weights=weights

    @staticmethod
    def _direction(score, threshold=15):
        return "BUY" if score>=threshold else "SELL" if score<=-threshold else "NEUTRAL"

    def evaluate(self, symbol:str, inputs:dict[str,Any], risk:dict[str,Any]|None=None):
        inputs=inputs if isinstance(inputs,dict) else {}
        layers={}
        def evidence_confidence(sample_count=None, minimum=1, freshness_seconds=None, corroboration=0, base=0):
            sample=_finite(sample_count)
            sample_score=min(50,max(0,(sample/minimum)*50)) if sample is not None and minimum>0 else 0
            fresh=_finite(freshness_seconds)
            fresh_score=max(0,30-min(30,max(0,fresh)*3)) if fresh is not None else 10
            return round(max(0,min(100,base+sample_score+fresh_score+max(0,min(20,corroboration)))),2)
        market=inputs.get("market",{}) if isinstance(inputs.get("market"),dict) else {}
        def put(name, score, confidence, reasons, data=None, available=True, direction=None):
            layers[name]=_layer(name,score,direction or self._direction(score or 0),confidence,available,reasons,data)
        # L1: imbalance output is normalized from the detector's weighted imbalance.
        im=inputs.get("imbalance")
        im_metrics=(im or {}).get("metrics",{}) if isinstance(im,dict) else {}
        s=_finite(im_metrics.get("weighted_imbalance"))
        put("order_book_imbalance",s*100 if s is not None else None,
            evidence_confidence((im_metrics.get("valid_bid_levels",0) or 0)+(im_metrics.get("valid_ask_levels",0) or 0),20,
                _finite(im_metrics.get("book_age_seconds")),corroboration=20 if s is not None else 0,base=10),
            ["Weighted bid/ask depth imbalance"],im_metrics,available=s is not None)
        # L2: only score absorption when the detector has enough valid tape and a
        # price-progress reference. Zero caused by missing evidence is not a neutral score.
        ab=inputs.get("absorption"); am=(ab or {}).get("metrics",{}) if isinstance(ab,dict) else {}
        b=_finite(am.get("buy_absorption_score")); se=_finite(am.get("sell_absorption_score"))
        absorption_available=isinstance(ab,dict) and ab.get("score_available",True) is True and (b is not None or se is not None)
        a_score=((se or 0)-(b or 0))*100 if absorption_available else None
        absorption_reasons=["Absorption hypothesis; interpreted as opposing-side caution"]
        if isinstance(ab,dict) and not absorption_available:
            absorption_reasons.append("Evidence unavailable: "+str(ab.get("score_reason","insufficient detector evidence")))
        elif absorption_available:
            absorption_reasons.append("Progress reference: "+str(ab.get("progress_source","unknown")))
        put("absorption",a_score,
            evidence_confidence((ab or {}).get("trade_count",0),8,_finite((ab or {}).get("data_age_seconds")),
                corroboration=20 if absorption_available and (ab or {}).get("progress_source") else 0,base=10),
            absorption_reasons,am,available=absorption_available)
        # L3: breakout strength combines extension beyond the detector buffer,
        # relative cluster activity, repeat interactions, and scanner volume acceleration.
        zo=inputs.get("zones"); zones=(zo or {}).get("zones",[]) if isinstance(zo,dict) else []
        valid_zones=[z for z in zones if isinstance(z,dict)]
        breakout_zones=[z for z in valid_zones if str(z.get("interaction_state","")) in ("BREAKOUT_UP","BREAKOUT_DOWN")]
        breakout_zones.sort(key=lambda z:_finite(z.get("distance_to_zone_pct")) if _finite(z.get("distance_to_zone_pct")) is not None else float("inf"))
        zone_mid=_finite(((zo or {}).get("current_price_reference") or {}).get("mid")) if isinstance(zo,dict) else None
        cluster_volumes=[max(0,_finite(z.get("trade_volume_in_cluster")) or 0) for z in valid_zones]
        max_cluster_volume=max(cluster_volumes) if cluster_volumes else 0
        selected_breakout=None; z_score=None; z_reasons=[]
        if breakout_zones and zone_mid and zone_mid>0:
            candidates=[]
            for z in breakout_zones:
                state=str(z.get("interaction_state"))
                upper=_finite(z.get("breakout_buffer_high")); lower=_finite(z.get("breakout_buffer_low"))
                if state=="BREAKOUT_UP" and upper is not None:
                    extension=(zone_mid-upper)/zone_mid*100
                elif state=="BREAKOUT_DOWN" and lower is not None:
                    extension=(lower-zone_mid)/zone_mid*100
                else:
                    continue
                # A detector label alone is insufficient: require a positive,
                # measurable extension beyond the actual breakout buffer.
                if extension<=0:
                    continue
                extension_strength=max(0,min(100,extension/0.15*100))
                touches=max(0,_finite(z.get("touch_count")) or 0)
                persistence_strength=max(0,min(100,touches/5*100))
                volume=max(0,_finite(z.get("trade_volume_in_cluster")) or 0)
                volume_strength=(volume/max_cluster_volume*100) if max_cluster_volume>0 else 0
                candidates.append((state,extension_strength,persistence_strength,volume_strength,z))
            if candidates:
                state,extension_strength,persistence_strength,volume_strength,selected_breakout=max(
                    candidates,key=lambda x: (0.45*x[1]+0.25*x[2]+0.20*x[3])
                )
                acceleration=_finite(market.get("volume_acceleration_ratio_5m"))
                activity_strength=max(0,min(100,(acceleration-0.8)/0.8*100)) if acceleration is not None else 0
                magnitude=max(0,min(100,0.45*extension_strength+0.25*persistence_strength+0.20*volume_strength+0.10*activity_strength))
                z_score=magnitude if state=="BREAKOUT_UP" else -magnitude
                z_reasons=["Breakout score grades extension, repeat interactions, relative cluster volume and activity acceleration"]
            else:
                z_reasons=["Breakout state reported, but no positive measurable extension beyond its buffer"]
        elif breakout_zones:
            # Never substitute an arbitrary high score when the buffer extension
            # cannot be measured. Keep the layer unavailable until evidence exists.
            z_reasons=["Breakout state reported, but price reference/buffer extension evidence is incomplete"]
        elif valid_zones:
            z_score=0
            z_reasons=["Liquidity zones detected; no confirmed breakout beyond the buffer"]
        breakout_age=None
        if selected_breakout:
            age_ms=_finite((zo or {}).get("analysis_timestamp_ms"))
            breakout_age=max(0,(__import__("time").time()*1000-age_ms)/1000) if age_ms is not None else None
        breakout_conf=evidence_confidence(
            (zo or {}).get("trade_count",0),20,breakout_age,
            corroboration=20 if selected_breakout and
                _finite(selected_breakout.get("touch_count")) is not None and
                _finite(selected_breakout.get("trade_volume_in_cluster")) is not None else 0,
            base=10 if selected_breakout else 0
        )
        zone_layer_data={
            "zone_count":len(valid_zones),"nearest_zone_state":str(valid_zones[0].get("interaction_state","UNKNOWN")) if valid_zones else None,
            "breakout_candidate_count":len(breakout_zones),"selected_breakout":selected_breakout,
            "score_components":{"extension":round(extension_strength,2) if breakout_zones and zone_mid else 0,
                "persistence":round(persistence_strength,2) if breakout_zones and zone_mid else 0,
                "relative_cluster_volume":round(volume_strength,2) if breakout_zones and zone_mid else 0},
            "zones":valid_zones[:5],
        }
        breakout_available=bool(valid_zones) and (not breakout_zones or selected_breakout is not None)
        put("liquidity_breakout",z_score,breakout_conf,z_reasons,zone_layer_data,available=breakout_available)
        # L4: directional delta from the aggressive-flow detector.
        tf=inputs.get("trade_flow"); tm=(tf or {}).get("metrics",{}) if isinstance(tf,dict) else {}
        delta_ratio=_finite(tm.get("delta_ratio"))
        put("aggressive_order_flow",delta_ratio*100 if delta_ratio is not None else None,
            evidence_confidence((tf or {}).get("trade_count",0),20,_finite(tm.get("data_age_seconds")),
                corroboration=20 if delta_ratio is not None and _finite(tm.get("total_quantity")) is not None else 0,base=10),
            ["Aggressive trade delta"],tm,available=delta_ratio is not None)
        # L5: momentum is price progress, deliberately independent of L4's trade delta.
        # Delta/flow activity may support confidence, but cannot set L5 direction.
        momentum_metrics=tm if isinstance(tm,dict) else {}
        price_move=_finite(momentum_metrics.get("price_move_pct"))
        trade_count=_finite((tf or {}).get("trade_count")) if isinstance(tf,dict) else None
        configured_min=_finite(self.config.get("momentum_min_trades",8))
        min_momentum_trades=max(3,min(500,int(configured_min))) if configured_min is not None else 8
        scale=_finite(self.config.get("momentum_price_move_scale_pct"))
        scale=scale if scale is not None and scale>0 else 0.5
        momentum_available=price_move is not None and trade_count is not None and trade_count>=min_momentum_trades
        # L5 grades normalized short-window price progress, price-path efficiency
        # when supplied, and persistence/activity quality without borrowing L4 direction.
        path_efficiency=_finite(momentum_metrics.get("price_path_efficiency"))
        path_efficiency=max(0,min(1,path_efficiency)) if path_efficiency is not None else None
        base_momentum=max(-100,min(100,(price_move/scale)*100)) if momentum_available else None
        momentum_score=(base_momentum*(0.75+0.25*path_efficiency) if base_momentum is not None and path_efficiency is not None else base_momentum)
        bucket_change=_finite(momentum_metrics.get("last_bucket_volume_change_pct"))
        momentum_activity=str((tf or {}).get("momentum_activity",momentum_metrics.get("momentum_activity","Momentum activity unavailable")))
        momentum_conf=evidence_confidence(
            trade_count,min_momentum_trades,_finite(momentum_metrics.get("data_age_seconds")),
            corroboration=(10 if bucket_change is not None else 0)+(10 if path_efficiency is not None else 0),
            base=10 if momentum_available else 0
        )
        momentum_reasons=["Momentum uses short-window price progress; L4 trade delta does not set its direction"]
        if path_efficiency is not None: momentum_reasons.append("Price-path efficiency adjusts the score for directional consistency")
        put("momentum",momentum_score,momentum_conf,momentum_reasons,
            {"price_move_pct":price_move,"score_scale_pct":scale,"trade_count":trade_count,
             "minimum_trades":min_momentum_trades,"path_efficiency":path_efficiency,
             "activity":momentum_activity,"direction_source":"price_move_pct"},available=momentum_available)
        # Evidence confidence helper: a common 0-100 reliability scale based on
        # valid sample volume, independent evidence and freshness. Scores remain separate.
        # L6: strict spread/liquidity gate and a bounded score.
        spread=_finite(market.get("spread_pct")); qv=_finite(market.get("quote_volume_24h"))
        configured_spread_max=_finite(self.config.get("max_spread_pct"))
        spread_max=configured_spread_max if configured_spread_max is not None and configured_spread_max>0 else 0.12
        configured_min_qv=_finite(self.config.get("min_24h_volume_usd"))
        min_qv=configured_min_qv if configured_min_qv is not None and configured_min_qv>=0 else 5_000_000
        spread_valid=spread is not None and spread>=0
        volume_valid=qv is not None and qv>=0
        configured_min_liquidity=_finite(self.config.get("min_liquidity_usd",0))
        min_liquidity=max(0.0,configured_min_liquidity or 0.0)
        depth_liquidity=_finite(market.get("liquidity_usd"))
        depth_valid=(min_liquidity<=0) or (depth_liquidity is not None and depth_liquidity>=min_liquidity)
        liquidity_ok=spread_valid and volume_valid and spread<=spread_max and qv>=min_qv and depth_valid
        # Fail closed: every failed prerequisite has a finite, auditable score.
        # Priority makes the primary blocker explicit; depth failure is not allowed
        # to fall through to None when spread and volume happen to be valid.
        if liquidity_ok:
            l6score=60
            gate_reason="Spread, 24-hour volume and required order-book depth passed"
        elif not spread_valid:
            l6score=-80
            gate_reason="Spread is missing, negative or non-finite"
        elif spread>spread_max:
            l6score=-100
            gate_reason="Spread exceeds configured maximum"
        elif not volume_valid:
            l6score=-80
            gate_reason="24-hour quote volume is missing, negative or non-finite"
        elif qv<min_qv:
            l6score=-60
            gate_reason="24-hour quote volume is below configured minimum"
        elif not depth_valid:
            l6score=-80
            gate_reason="Required order-book liquidity is missing or below configured minimum"
        else:
            l6score=-80
            gate_reason="Liquidity gate prerequisite failed closed"
        # L6 is a non-directional eligibility gate. PASS remains NEUTRAL in the
        # direction field; the explicit gate_status is the authoritative result.
        l6direction="NEUTRAL" if liquidity_ok else "BLOCK"
        l6_conf=evidence_confidence(2 if spread_valid and volume_valid else 0,2,corroboration=20 if depth_valid else 0,base=20 if liquidity_ok else 0)
        put("spread_liquidity",l6score,l6_conf,
            [gate_reason],
            {"spread_pct":spread,"quote_volume_24h":qv,"spread_limit_pct":spread_max,"volume_minimum":min_qv,
             "liquidity_usd":depth_liquidity,"liquidity_minimum_usd":min_liquidity,"depth_valid":depth_valid,
             "passed":liquidity_ok,"spread_valid":spread_valid,"volume_valid":volume_valid,
             "gate_status":"PASS" if liquidity_ok else "BLOCK","gate_reason":gate_reason,
             "gate_role":"NON_DIRECTIONAL_ENTRY_GATE","directional_contribution":0},
            available=True,direction=l6direction)
        # L7: true candle-derived volatility regime. No directional score/weight.
        candles=market.get("candles_1m") or inputs.get("candles")
        regime=None; regime_conf=0; regime_data={"regime":"UNAVAILABLE","volatility_state":None,"trend":None,"candle_count":0}
        regime_reasons=["Live 1-minute OHLCV candles required; 24-hour ticker proxy is not used"]
        if isinstance(candles,list) and len(candles)>=40:
            valid=[]
            for candle in candles[-500:]:
                if not isinstance(candle,dict): continue
                o,h,l,cl=(_finite(candle.get(k)) for k in ("open","high","low","close"))
                if all(v is not None and v>0 for v in (o,h,l,cl)) and h>=max(o,cl) and l<=min(o,cl):
                    valid.append({"open":o,"high":h,"low":l,"close":cl,
                                  "timestamp_ms":_finite(candle.get("timestamp_ms"))})
            if len(valid)>=40:
                closes=[x["close"] for x in valid]
                ranges=[]
                for i,candle_row in enumerate(valid):
                    previous_close=closes[i-1] if i>0 else candle_row["close"]
                    true_range=max(candle_row["high"]-candle_row["low"],
                                   abs(candle_row["high"]-previous_close),
                                   abs(candle_row["low"]-previous_close))
                    ranges.append(true_range/previous_close*100 if previous_close>0 else 0)
                returns=[(closes[i]-closes[i-1])/closes[i-1]*100 for i in range(1,len(closes))]
                recent=returns[-12:]
                # Compare the latest 12 one-minute returns with the preceding
                # non-overlapping baseline window (up to 36 returns).
                baseline=returns[-48:-12]
                recent_ranges=ranges[-12:]
                baseline_ranges=ranges[-48:-12]
                rv=math.sqrt(sum(x*x for x in recent)/len(recent)) if recent else 0
                bv=math.sqrt(sum(x*x for x in baseline)/len(baseline)) if baseline else 0
                rr=sum(recent_ranges)/len(recent_ranges) if recent_ranges else 0
                br=sum(baseline_ranges)/len(baseline_ranges) if baseline_ranges else 0
                vr=rv/bv if bv>0 else None; range_ratio=rr/br if br>0 else None
                spike=bool(range_ratio is not None and br>0 and ranges[-1]>br*2.5)
                high_vol=spike or (vr is not None and vr>=1.5) or (range_ratio is not None and range_ratio>=1.5)
                low_vol=(range_ratio is not None and range_ratio<=0.8 and (vr is None or vr<=0.7))
                vol_state="HIGH" if high_vol else "LOW" if low_vol else "NORMAL"
                drift=(closes[-1]/closes[-13]-1)*100 if len(closes)>=13 and closes[-13]>0 else 0
                trend="UPTREND" if drift>=0.12 else "DOWNTREND" if drift<=-0.12 else "RANGING"
                regime=vol_state
                candle_ts=valid[-1].get("timestamp_ms")
                age=max(0,(__import__("time").time()*1000-candle_ts)/1000) if candle_ts else None
                agreement=20 if vr is not None and range_ratio is not None and ((vr>=1.5 and range_ratio>=1.5) or (vr<=0.7 and range_ratio<=0.8) or vol_state=="NORMAL") else 5
                regime_conf=evidence_confidence(len(valid),40,age,agreement,base=10)
                trend_direction="BUY" if trend=="UPTREND" else "SELL" if trend=="DOWNTREND" else "NEUTRAL"
                regime_data={"regime":regime,"volatility_state":vol_state,"trend":trend,
                    "trend_direction":trend_direction,"regime_role":"NON_DIRECTIONAL_VOLATILITY_CONTEXT",
                    "volatility_ratio":round(vr,4) if vr is not None else None,
                    "range_ratio":round(range_ratio,4) if range_ratio is not None else None,"recent_return_volatility_pct":round(rv,6),
                    "baseline_return_volatility_pct":round(bv,6),"latest_candle_range_pct":round(ranges[-1],6),
                    "candle_count":len(valid),"interval":"1m","data_age_seconds":round(age,2) if age is not None else None,
                    "directional_contribution":0,"source":"binance_futures_demo_klines"}
                regime_reasons=["Volatility regime derived from 1-minute candle realized volatility and true range expansion/compression"]
                regime_reasons.append("HIGH volatility" if vol_state=="HIGH" else "LOW volatility" if vol_state=="LOW" else "NORMAL volatility")
        # Add a separate high-frequency safety gate using timestamped Binance
        # aggregate trades. It blocks rapid two-way whipsaws; it never adds a
        # directional score and insufficient tick evidence does not fabricate a block.
        trade_flow_for_vol = inputs.get("trade_flow") if isinstance(inputs.get("trade_flow"), dict) else {}
        trade_metrics_for_vol = trade_flow_for_vol.get("metrics") if isinstance(trade_flow_for_vol.get("metrics"), dict) else {}
        micro_vol = trade_metrics_for_vol.get("microstructure_volatility") if isinstance(trade_metrics_for_vol.get("microstructure_volatility"), dict) else {}
        rapid_reversal_block = micro_vol.get("rapid_reversal") is True
        regime_data = {**regime_data, "microstructure_volatility": micro_vol,
                       "rapid_reversal_no_entry": rapid_reversal_block,
                       "entry_gate_status": "BLOCK" if rapid_reversal_block else "PASS" if micro_vol.get("state") == "PASS" else "INSUFFICIENT"}
        if rapid_reversal_block:
            regime_reasons.append("NO ENTRY: rapid two-way price reversals detected in the last 2 seconds")
        put("volatility_regime",0,regime_conf,regime_reasons,regime_data,
            available=regime is not None or bool(micro_vol),direction="BLOCK" if rapid_reversal_block else "NEUTRAL")
        # L8: broader-market composite of BTC direction, market breadth and average market return.
        context=inputs.get("broader_context")
        c_score=None; c_conf=0; c_reasons=["Broader market components unavailable"]; context_data=context if isinstance(context,dict) else {}
        if isinstance(context,dict):
            btc_change=_finite(context.get("btc_change_pct")); breadth=_finite(context.get("breadth_pct"))
            avg_change=_finite(context.get("average_change_pct")); coverage=_finite(context.get("coverage_count"))
            if btc_change is not None and breadth is not None and avg_change is not None and coverage is not None and coverage>0:
                btc_component=max(-100,min(100,btc_change/2.0*100))
                breadth_component=max(-100,min(100,(breadth-50)*2))
                average_component=max(-100,min(100,avg_change/1.0*100))
                c_score=max(-100,min(100,0.45*btc_component+0.35*breadth_component+0.20*average_component))
                c_conf=evidence_confidence(coverage,20,context.get("age_seconds"),20 if abs(btc_component-breadth_component)<60 else 5,base=10)
                c_reasons=["Composite broader-market score: BTC 45%, market breadth 35%, average market return 20%"]
                context_data={**context,"components":{"btc":round(btc_component,2),"breadth":round(breadth_component,2),"average_return":round(average_component,2)}}
            else:
                # Do not fall back to the legacy BTC-only ticker proxy. The
                # redesigned L8 requires all three broader-market components.
                c_reasons=["Broader-market evidence incomplete: BTC direction, breadth and average return are all required"]
        # L8 is directional. Use a dedicated, explicit context threshold so a
        # valid composite just below the generic detector threshold is not
        # silently flattened to NEUTRAL. The overall engine qualification
        # threshold remains unchanged.
        context_direction_threshold=_finite(self.config.get("broader_context_direction_threshold",10))
        context_direction_threshold=max(1.0,context_direction_threshold or 10.0)
        context_direction=self._direction(c_score,context_direction_threshold) if c_score is not None else "NEUTRAL"
        context_data={**context_data,"direction_threshold":context_direction_threshold,
                      "directional_role":"DIRECTIONAL_MARKET_CONTEXT"}
        put("broader_market_context",c_score,c_conf,c_reasons,context_data,
            available=c_score is not None,direction=context_direction)
        # L9: hard execution/risk gate, not a directional signal.
        risk=risk if isinstance(risk,dict) else {}
        raw_blockers=risk.get("blockers",[])
        blockers=list(raw_blockers) if isinstance(raw_blockers,(list,tuple)) else ["INVALID_RISK_BLOCKERS_FORMAT"]
        risk_pass=(risk.get("allowed") is True) and not blockers
        if risk.get("allowed") is not True and not blockers:
            blockers=["RISK_PERMISSION_NOT_EXPLICITLY_ALLOWED"]
        gate_status="PASS" if risk_pass else "BLOCK"
        gate_data={**risk,"gate_status":gate_status,"directional_contribution":0,
                   "directional_role":"NON_DIRECTIONAL_GATE"}
        put("risk_execution",0,evidence_confidence(len(blockers)+1,6,corroboration=20 if isinstance(risk.get("allowed"),bool) else 0,base=20),
            ["Risk and execution gate "+("passed" if risk_pass else "blocked"),
             "Non-directional permission gate; contributes zero to BUY/SELL scoring"],
            gate_data,available=True,direction="NEUTRAL" if risk_pass else "BLOCK")
        eligible=[layers[k] for k in self.DIRECTIONAL_LAYERS if layers[k]["available"] and layers[k]["direction"] in ("BUY","SELL")]
        total_weight=sum(self.weights[l["layer"]] for l in eligible)
        score=sum(l["score"]*self.weights[l["layer"]] for l in eligible)/total_weight if total_weight else 0
        buy_weight=sum(self.weights[l["layer"]] for l in eligible if l["direction"]=="BUY")
        sell_weight=sum(self.weights[l["layer"]] for l in eligible if l["direction"]=="SELL")
        active_count=len(eligible)
        minimum_layers=int(self.config.get("minimum_available_directional_layers",4))
        consensus=max(buy_weight,sell_weight)/total_weight if total_weight else 0
        threshold=float(self.config.get("decision_score_threshold",55))
        conflict_threshold=float(self.config.get("directional_conflict_ratio",0.65))
        critical_unavailable=[k for k in ("order_book_imbalance","aggressive_order_flow") if not layers[k]["available"]]
        decision="REJECT" if (
            not risk_pass
            or layers["spread_liquidity"]["data"].get("gate_status")=="BLOCK"
            or layers["volatility_regime"]["data"].get("rapid_reversal_no_entry") is True
            or critical_unavailable
        ) else "HOLD"
        side="BUY" if buy_weight>sell_weight else "SELL" if sell_weight>buy_weight else "NEUTRAL"
        if decision!="REJECT" and active_count>=minimum_layers and consensus>=conflict_threshold and abs(score)>=threshold:
            decision=side
        return {"engine":"nine_layer_decision_engine","version":2,"mode":"BINANCE_FUTURES_DEMO_ONLY","live_execution_enabled":False,
            "symbol":symbol.upper(),"decision":decision,"side":side if decision in ("BUY","SELL") else "NEUTRAL",
            "score":round(score,2),"consensus_ratio":round(consensus,4),"directional_layers_available":active_count,
            "minimum_layers_required":minimum_layers,"layers":layers,"weights":self.weights.copy(),
            "reasons":["Decision uses weighted layer consensus, not a raw score sum."] + (["NO_ENTRY_RAPID_TWO_WAY_VOLATILITY"] if layers["volatility_regime"]["data"].get("rapid_reversal_no_entry") is True else []),
            "missing_critical_layers":[k for k in ("order_book_imbalance","aggressive_order_flow","spread_liquidity","risk_execution") if not layers[k]["available"]],
            "critical_unavailable_layers":critical_unavailable,
            "entry_eligible":decision in ("BUY","SELL"),"demo_only":True}
