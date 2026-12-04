"""Phase 7: trade-derived liquidity zones and price interaction state.

Zones are inferred from captured public trades (price clustering), not exchange
heatmaps. Descriptive classifications only; no entry/exit signals.
"""
from __future__ import annotations
import math, time
from collections import defaultdict
from typing import Any

class LiquidityZoneDetector:
    def __init__(self, max_book_age_seconds: float = 3.0, zone_band_pct: float = 0.08,
                 breakout_buffer_pct: float = 0.05, max_zones: int = 12):
        for name, value in (("max_book_age_seconds", max_book_age_seconds),
                            ("zone_band_pct", zone_band_pct),
                            ("breakout_buffer_pct", breakout_buffer_pct)):
            try:
                numeric = float(value)
            except (TypeError, ValueError, OverflowError):
                raise ValueError(f"Invalid {name}.") from None
            if not math.isfinite(numeric):
                raise ValueError(f"{name} must be finite.")
        self.max_book_age_seconds=max(0.1,float(max_book_age_seconds))
        self.zone_band_pct=max(0.01,min(float(zone_band_pct),0.5))
        self.breakout_buffer_pct=max(0.01,min(float(breakout_buffer_pct),0.5))
        self.max_zones=max(2,min(int(max_zones),30))
        self._previous_state: dict[str,dict[str,str]]={}
        self._previous_books: dict[str,dict[str,dict[float,float]]]={}

    @staticmethod
    def _valid_levels(raw):
        out=[]
        if not isinstance(raw,list): return out
        for r in raw:
            if not isinstance(r,(list,tuple)) or len(r)<2: continue
            try: p,q=float(r[0]),float(r[1])
            except (TypeError,ValueError,OverflowError): continue
            if math.isfinite(p) and math.isfinite(q) and p>0 and q>0: out.append((p,q))
        return out

    def _cluster_trades(self,trades,mid,lookback_seconds):
        now=int(time.time()*1000); cutoff=now-max(1,min(float(lookback_seconds),3600))*1000
        points=[]
        for t in trades or []:
            if not isinstance(t,dict): continue
            try: p=float(t.get("price",0)); q=float(t.get("quantity",0)); ts=int(t.get("received_timestamp_ms") or t.get("exchange_timestamp_ms") or 0)
            except (ValueError,TypeError,OverflowError): continue
            if p>0 and q>0 and math.isfinite(p) and math.isfinite(q) and cutoff<=ts<=now+5000:
                points.append((p,q,ts))
        points.sort(key=lambda x:x[0])
        if not points: return []
        tolerance=mid*self.zone_band_pct/100
        clusters=[]
        for p,q,ts in points:
            if not clusters or p-clusters[-1]["high"]>tolerance:
                clusters.append({"low":p,"high":p,"volume":q,"touches":1,"last_ts":ts,"prices":[p]})
            else:
                c=clusters[-1]; c["high"]=p; c["volume"]+=q; c["touches"]+=1; c["last_ts"]=max(c["last_ts"],ts); c["prices"].append(p)
        # Retain clusters with repeat interaction and/or material volume.
        eligible=[c for c in clusters if c["touches"]>=2]
        if not eligible: eligible=clusters
        eligible.sort(key=lambda c:(c["touches"],c["volume"]),reverse=True)
        return eligible[:self.max_zones]

    def analyze(self,book:dict[str,Any],trades:list[dict[str,Any]],lookback_seconds:float=300.0)->dict[str,Any]:
        try: lookback_value=float(lookback_seconds)
        except (TypeError,ValueError): raise ValueError("Invalid lookback duration.") from None
        if not math.isfinite(lookback_value) or lookback_value<=0: raise ValueError("Lookback duration must be finite and positive.")
        lookback_value=min(lookback_value,3600.0)
        if not isinstance(book,dict): raise ValueError("Normalized order book is required.")
        exchange=str(book.get("exchange","")).lower(); symbol=str(book.get("symbol","")).upper()
        if not exchange or not symbol: raise ValueError("Exchange and symbol are required.")
        if not book.get("synchronized",False): raise ValueError("Order book is unsynchronized; zone analysis refused.")
        if book.get("stale",True): raise ValueError("Order book is stale; zone analysis refused.")
        age=book.get("age_seconds")
        try: age_value=float(age)
        except (TypeError,ValueError,OverflowError): raise ValueError("Invalid order-book age.") from None
        if not math.isfinite(age_value) or age_value<0 or age_value>self.max_book_age_seconds:
            raise ValueError("Order book exceeds maximum age or has invalid age.")
        if book.get("integrity_error"): raise ValueError(f"Book integrity error: {book['integrity_error']}")
        bids=self._valid_levels(book.get("bids")); asks=self._valid_levels(book.get("asks"))
        if not bids or not asks: raise ValueError("Both book sides must have valid levels.")
        bid=max(p for p,q in bids); ask=min(p for p,q in asks)
        if bid>=ask: raise ValueError("Crossed or locked book is invalid.")
        mid=(bid+ask)/2
        clusters=self._cluster_trades(trades,mid,lookback_value)
        now_ms=int(time.time()*1000); cutoff=now_ms-lookback_value*1000
        tape=[]
        for t in trades or []:
            if not isinstance(t,dict): continue
            try: p=float(t.get("price",0)); ts=int(t.get("received_timestamp_ms") or t.get("exchange_timestamp_ms") or 0)
            except (ValueError,TypeError,OverflowError): continue
            if p>0 and math.isfinite(p) and cutoff<=ts<=now_ms+5000: tape.append((ts,p))
        tape.sort()
        key=f"{exchange}:{symbol}"; prior=self._previous_state.get(key,{})
        zones=[]
        active_state={}
        for c in clusters:
            low,high=c["low"],c["high"]
            center=sum(c["prices"])/len(c["prices"])
            zone_id=f"{round(center,8)}"
            lower_break=low*(1-self.breakout_buffer_pct/100)
            upper_break=high*(1+self.breakout_buffer_pct/100)
            if mid>upper_break: position="ABOVE_ZONE"
            elif mid<lower_break: position="BELOW_ZONE"
            else: position="INSIDE_ZONE"
            proximity_pct=min(abs(mid-low),abs(mid-high))/mid*100
            approaching=position!="INSIDE_ZONE" and proximity_pct<=self.zone_band_pct
            # Match exact IDs first, then a uniquely nearest prior center within
            # one clustering tolerance. This keeps re-entry state through small
            # cluster drift without ambiguously merging neighboring zones.
            prev=prior.get(zone_id)
            if prev is None:
                tolerance=mid*self.zone_band_pct/100
                candidates=[]
                for old_id, old_state in prior.items():
                    try: old_center=float(old_id)
                    except (TypeError, ValueError): continue
                    distance=abs(center-old_center)
                    if distance<=tolerance:
                        candidates.append((distance,old_state))
                candidates.sort(key=lambda item:item[0])
                if candidates and (len(candidates)==1 or candidates[0][0]<candidates[1][0]):
                    prev=candidates[0][1]
            # State transitions: current interaction state plus change from prior observation.
            if position=="INSIDE_ZONE":
                state="ZONE_RETEST_OR_REENTRY" if prev in ("BREAKOUT_UP","BREAKOUT_DOWN","REJECTION_UP","REJECTION_DOWN") else "IN_ZONE"
            elif position=="ABOVE_ZONE":
                state="BREAKOUT_UP" if mid>upper_break else "ABOVE_ZONE"
            else:
                state="BREAKOUT_DOWN" if mid<lower_break else "BELOW_ZONE"
            # Heuristic only: captured tape interacted with this zone and the
            # latest captured trade is outside its buffered boundary. This is not
            # candle-close or exchange-confirmed rejection.
            tape_touched = any(low <= price <= high for _, price in tape)
            last_tape_price = tape[-1][1] if tape else None
            possible_rejection = bool(tape_touched and last_tape_price is not None and
                (last_tape_price < lower_break or last_tape_price > upper_break))
            # Do not let the tape-only rejection heuristic mask a mid-price breakout.
            if possible_rejection and state not in ("BREAKOUT_UP", "BREAKOUT_DOWN"):
                state="POSSIBLE_REJECTION"
            elif approaching: state="APPROACHING"
            zone_type="SUPPORT" if center<mid else "RESISTANCE"
            zones.append({"zone_id":zone_id,"type":zone_type,"low":round(low,8),"high":round(high,8),
                "center":round(center,8),"trade_volume_in_cluster":round(c["volume"],8),"touch_count":c["touches"],
                "last_interaction_timestamp_ms":c["last_ts"],"price_position":position,"distance_to_zone_pct":round(proximity_pct,5),
                "approaching":approaching,"possible_rejection":possible_rejection,"interaction_state":state,
                "breakout_buffer_low":round(lower_break,8),"breakout_buffer_high":round(upper_break,8)})
            active_state[zone_id]=state
        # Keep only zones present in this observation to avoid stale-state growth
        # and false re-entry when old zones disappear and later reappear.
        self._previous_state[key]=active_state
        # Displayed depth clusters: top 5 levels as separate reference zones, not historical liquidity.
        bidwalls=sorted(bids,key=lambda x:x[1],reverse=True)[:5]
        askwalls=sorted(asks,key=lambda x:x[1],reverse=True)[:5]
        depth_refs={"bid_liquidity_levels":[{"price":p,"quantity":q} for p,q in sorted(bidwalls,reverse=True)],
                    "ask_liquidity_levels":[{"price":p,"quantity":q} for p,q in sorted(askwalls)]}
        # Wall-behaviour evidence: compare the same displayed price levels across
        # synchronized samples and correlate depletion with actual aggressor trades.
        # This is conservative sampled evidence, not a tick-perfect exchange event ledger.
        previous_book = self._previous_books.get(key)
        current_book = {
            "bids": {p: q for p, q in bids},
            "asks": {p: q for p, q in asks},
        }
        wall_events = []
        if previous_book:
            for side_name, aggressor, direction, breakout_test in (
                ("asks", "buy", "BULLISH", lambda price: mid > price * (1 + self.breakout_buffer_pct / 100)),
                ("bids", "sell", "BEARISH", lambda price: mid < price * (1 - self.breakout_buffer_pct / 100)),
            ):
                old_side = previous_book.get(side_name, {})
                new_side = current_book[side_name]
                old_quantities = sorted(old_side.values())
                median_qty = old_quantities[len(old_quantities) // 2] if old_quantities else 0.0
                if median_qty <= 0:
                    continue
                for wall_price, old_qty in old_side.items():
                    if old_qty < median_qty * 3.0:
                        continue
                    new_qty = new_side.get(wall_price, 0.0)
                    depletion = max(0.0, old_qty - new_qty)
                    if depletion <= 0:
                        continue
                    executed_at_wall = 0.0
                    beyond_wall_trades = []
                    for trade in trades or []:
                        if not isinstance(trade, dict) or str(trade.get("side", "")).lower() != aggressor:
                            continue
                        try:
                            trade_price = float(trade.get("price", 0))
                            trade_qty = float(trade.get("quantity", 0))
                        except (TypeError, ValueError, OverflowError):
                            continue
                        if not (math.isfinite(trade_price) and math.isfinite(trade_qty)) or trade_qty <= 0:
                            continue
                        try:
                            trade_ts = int(trade.get("received_timestamp_ms") or trade.get("exchange_timestamp_ms") or 0)
                        except (TypeError, ValueError, OverflowError):
                            continue
                        if trade_ts < cutoff or trade_ts > now_ms + 5000:
                            continue
                        if abs(trade_price - wall_price) <= max(wall_price * 1e-8, 1e-12):
                            executed_at_wall += trade_qty
                        if (direction == "BULLISH" and trade_price > wall_price * (1 + self.breakout_buffer_pct / 100)) or (direction == "BEARISH" and trade_price < wall_price * (1 - self.breakout_buffer_pct / 100)):
                            beyond_wall_trades.append(trade_price)
                    depletion_pct = depletion / old_qty * 100 if old_qty else 0.0
                    if depletion_pct < 25.0:
                        continue
                    matched_ratio = min(1.0, executed_at_wall / depletion) if depletion else 0.0
                    if breakout_test(wall_price) and matched_ratio >= 0.5 and beyond_wall_trades:
                        state = "CONFIRMED_BULLISH_BREAKOUT" if direction == "BULLISH" else "CONFIRMED_BEARISH_BREAKDOWN"
                    else:
                        state = "EARLY_BULLISH_WARNING" if direction == "BULLISH" else "EARLY_BEARISH_WARNING"
                    wall_events.append({
                        "side": side_name, "price": wall_price, "previous_quantity": old_qty,
                        "current_quantity": new_qty, "depletion_pct": round(depletion_pct, 4),
                        "executed_quantity_at_wall": round(executed_at_wall, 8),
                        "execution_match_ratio": round(matched_ratio, 4), "state": state,
                        "direction": direction, "confirmed": state.startswith("CONFIRMED_"),
                    })
        self._previous_books[key] = current_book
        wall_events.sort(key=lambda event: (event["confirmed"], event["depletion_pct"]), reverse=True)
        confirmed_states = [event["state"] for event in wall_events if event["confirmed"]]
        if "CONFIRMED_BULLISH_BREAKOUT" in confirmed_states:
            breakout_signal = "CONFIRMED_BULLISH_BREAKOUT"
        elif "CONFIRMED_BEARISH_BREAKDOWN" in confirmed_states:
            breakout_signal = "CONFIRMED_BEARISH_BREAKDOWN"
        elif any(event["state"] == "EARLY_BULLISH_WARNING" for event in wall_events):
            breakout_signal = "EARLY_BULLISH_WARNING"
        elif any(event["state"] == "EARLY_BEARISH_WARNING" for event in wall_events):
            breakout_signal = "EARLY_BEARISH_WARNING"
        else:
            breakout_signal = "NO_CONFIRMED_WALL_EVENT" if previous_book else "INSUFFICIENT_DATA"
        zones.sort(key=lambda z:z["distance_to_zone_pct"])
        return {"detector":"phase7_liquidity_zone_breakout","exchange":exchange,"symbol":symbol,
            "analysis_timestamp_ms":int(time.time()*1000),"lookback_seconds":lookback_value,
            "current_price_reference":{"mid":round(mid,8),"best_bid":round(bid,8),"best_ask":round(ask,8)},
            "zone_count":len(zones),"zones":zones,"wall_events":wall_events,"breakout_signal":breakout_signal,"current_displayed_depth_references":depth_refs,
            "interaction_legend":{"APPROACHING":"Price is near the zone, but not inside it.","IN_ZONE":"Price is trading within the inferred zone.",
            "BREAKOUT_UP":"Mid price is above the zone plus breakout buffer.","BREAKOUT_DOWN":"Mid price is below the zone minus breakout buffer.",
            "ZONE_RETEST_OR_REENTRY":"Price returned inside after a previously observed break/rejection state.",
            "POSSIBLE_REJECTION":"Captured tape touched the cluster then moved away; a heuristic, not confirmation."},
            "diagnostics":["Zones are price clusters inferred from captured trades, not exchange-provided liquidity heatmaps.",
            "Touch count is trade observations in a cluster, not verified independent tests.",
            "Breakout labels are based on current mid price relative to a configurable buffer; candle-close confirmation is not available in this engine.",
            "Possible rejection uses captured trade sequence and is heuristic; no candle-close confirmation is available.",
            "Displayed depth references are current top-level book quantities and can cancel or move.",
            "Wall events compare sampled depth snapshots with aggressor trades and are conservative hypotheses, not exact exchange event reconciliation.",
            "A weakening wall is an early warning; confirmed breakout additionally requires execution correlation and price beyond the buffered wall.",
            "No entry, exit, reversal, or profitability signal is generated."]}
    def status(self):
        return {"phase":7,"engine":"liquidity_zone_breakout_detector","tracked_symbols":len(self._previous_state),
            "zone_band_pct":self.zone_band_pct,"breakout_buffer_pct":self.breakout_buffer_pct,
            "max_zones_per_symbol":self.max_zones,"mode":"read_only_research"}
