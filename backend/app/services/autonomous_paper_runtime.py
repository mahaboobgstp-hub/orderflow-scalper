"""Operator-controlled nine-layer runtime with isolated paper and guarded Binance Demo execution modes."""
from __future__ import annotations
import asyncio, time
from datetime import datetime, timezone
from typing import Any
from app.services.signal_to_trade import SignalToTradeEngine

class AutonomousPaperRuntime:
    def __init__(self, scanner, paper_engine, config:dict[str,Any], watchlist:list[str],
                 market_data=None, imbalance=None, absorption=None, zones=None, trade_flow=None,
                 feeder=None, risk_engine=None, decision_engine=None, repository=None, validation_session=None, broader_symbol="BTCUSDT", signal_to_trade_engine=None, demo_execution_callback=None):
        self.scanner=scanner; self.paper_engine=paper_engine
        self.market_data=market_data; self.feeder=feeder; self.imbalance=imbalance; self.absorption=absorption
        self.zones=zones; self.trade_flow=trade_flow; self.risk_engine=risk_engine
        self.decision_engine=decision_engine; self.repository=repository; self.validation_session=validation_session
        self.signal_to_trade_engine=signal_to_trade_engine or SignalToTradeEngine(config)
        self.demo_execution_callback=demo_execution_callback
        self._last_demo_attempt_by_symbol={}
        self.config=dict(config); self.watchlist=list(watchlist); self.broader_symbol=broader_symbol
        self._task=None; self._running=False; self._paused=False
        self._run_duration_seconds=int(self.config.get("run_duration_seconds",3600))
        self._run_deadline_monotonic=None; self._run_remaining_seconds=float(self._run_duration_seconds)
        self._run_expires_at=None; self._stop_reason=None
        self._last_scan=None; self._last_error=None; self._scan_count=0; self._started_at=None; self._last_scan_time=None
        self._decisions=[]; self._last_decisions_by_symbol={}; self._logged_signatures={}; self._decision_record_ids={}; self._signal_record_ids={}; self._session_closed_trade_cursor=0

    def status(self):
        return {"connected":True,"state":"RUNNING" if self._running and not self._paused else "PAUSED" if self._running else "STOPPED",
            "mode":"BINANCE_FUTURES_DEMO_ONLY" if self.config.get("entry_mode")=="AUTONOMOUS_DEMO" else "PAPER_ONLY","automatic_exchange_order_execution":False,"demo_auto_execution_requested":bool(self.config.get("demo_auto_execution_enabled",False) and self.config.get("entry_mode")=="AUTONOMOUS_DEMO"),"automatic_paper_execution":self.config.get("entry_mode")=="AUTONOMOUS_PAPER","demo_execution_callback_configured":self.demo_execution_callback is not None,"scan_count":self._scan_count,
            "last_scan_time":self._last_scan_time,"last_error":self._last_error,
            "last_scan_summary":self._last_scan,"watchlist_count":len(self.watchlist),
            "decision_engine":"nine_layer_decision_engine" if self.decision_engine else "NOT_CONFIGURED","signal_to_trade_engine":self.signal_to_trade_engine.status(),"risk_engine":"risk_management_engine" if self.risk_engine else "NOT_CONFIGURED",
            "decision_count":len(self._decisions),"recent_decisions":self._decisions[-10:],
            "run_duration_seconds":self._run_duration_seconds,
            "run_remaining_seconds":max(0,int(self._run_deadline_monotonic-time.monotonic())) if self._running and not self._paused and self._run_deadline_monotonic is not None else max(0,int(self._run_remaining_seconds)) if self._running else 0,
            "run_expires_at":self._run_expires_at if self._running else None,"stop_reason":self._stop_reason,"multi_symbol_feeder":self.feeder.status() if self.feeder else {"state":"NOT_CONFIGURED"},"controlled_validation_session":self.validation_session.status() if self.validation_session else None,
            "risk_kill_switch":self.risk_engine.kill_switch_status() if self.risk_engine else {"active":False,"reason":None},"guardrails":["Binance Futures Demo only; no live endpoint path","Server-side Demo flag and persistent PostgreSQL kill switch required","Durable risk reservation and confirmed SL/TP required","Critical unavailable layers block entry","Duplicate symbol entries refused","Centralized risk gate blocks unsafe entries"]}

    def apply_config(self,config):
        self.config=dict(config)
        if self.decision_engine: self.decision_engine.config=dict(config)
        self.signal_to_trade_engine=SignalToTradeEngine(config)
    def set_watchlist(self,watchlist): self.watchlist=list(watchlist)
    def _remaining_run_seconds(self):
        if self._running and not self._paused and self._run_deadline_monotonic is not None:
            return max(0.0,self._run_deadline_monotonic-time.monotonic())
        return max(0.0,float(self._run_remaining_seconds))

    def _finish_if_expired(self):
        if self._running and not self._paused and self._remaining_run_seconds() <= 0:
            self._running=False; self._paused=False
            self._run_remaining_seconds=0.0; self._run_deadline_monotonic=None
            self._run_expires_at=None; self._stop_reason="DURATION_COMPLETE"
            return True
        return False

    async def start(self):
        if self._running:
            if self._paused: self.resume()
            return
        duration=int(self.config.get("run_duration_seconds",3600))
        if duration not in {3600,7200,86400,604800}:
            raise RuntimeError("Run duration must be 1 hour, 2 hours, 24 hours, or 7 days.")
        self._run_duration_seconds=duration
        self._run_remaining_seconds=float(duration)
        self._run_deadline_monotonic=time.monotonic()+duration
        self._run_expires_at=datetime.fromtimestamp(time.time()+duration,timezone.utc).isoformat()
        self._stop_reason=None
        self._running=True; self._paused=False; self._started_at=time.time()
        self._task=asyncio.create_task(self._loop())
    def pause(self):
        if not self._running: raise RuntimeError("Engine is stopped; START it before PAUSE.")
        self._run_remaining_seconds=self._remaining_run_seconds()
        self._run_deadline_monotonic=None; self._run_expires_at=None
        self._paused=True
    def resume(self):
        if not self._running: raise RuntimeError("Engine is stopped; START it before RESUME.")
        self._run_deadline_monotonic=time.monotonic()+self._run_remaining_seconds
        self._run_expires_at=datetime.fromtimestamp(time.time()+self._run_remaining_seconds,timezone.utc).isoformat()
        self._paused=False
    async def stop(self):
        self._running=False; self._paused=False
        self._run_deadline_monotonic=None; self._run_expires_at=None
        self._run_remaining_seconds=0.0; self._stop_reason="OPERATOR_STOP"
        task=self._task; self._task=None
        if task and task is not asyncio.current_task():
            task.cancel()
            try: await task
            except asyncio.CancelledError: pass

    def _detect(self, detector, book, trades, *args):
        if detector is None: return None
        try: return detector.analyze(book,trades,*args)
        except (ValueError,TypeError,KeyError,OverflowError): return None

    def _order_book_ready(self, symbol):
        """Return true only when the normalized Binance Demo book is usable."""
        if not self.market_data:
            return False
        book = self.market_data.get_book("binance", symbol)
        if not isinstance(book, dict):
            return False
        if not book.get("synchronized") or book.get("stale") or book.get("integrity_error"):
            return False
        try:
            age = float(book.get("age_seconds"))
        except (TypeError, ValueError):
            return False
        bids, asks = book.get("bids"), book.get("asks")
        return (
            0 <= age <= 3.0
            and isinstance(bids, list) and bool(bids)
            and isinstance(asks, list) and bool(asks)
        )

    async def _wait_for_order_books(self, symbols, timeout_seconds=6.0, poll_seconds=0.2):
        """Allow newly subscribed streams a bounded time to sync their REST snapshot."""
        pending = set(symbols)
        deadline = time.monotonic() + max(0.0, float(timeout_seconds))
        while pending and time.monotonic() < deadline:
            pending = {symbol for symbol in pending if not self._order_book_ready(symbol)}
            if pending:
                await asyncio.sleep(max(0.05, float(poll_seconds)))
        return sorted(set(symbols) - pending), sorted(pending)

    def _select_order_book_feed_symbols(self, qualified_markets):
        """Select scanner-qualified futures candidates without watchlist interference."""
        configured = self.config.get("multi_symbol_feed_limit", 20)
        try:
            configured_limit = int(configured)
        except (TypeError, ValueError):
            configured_limit = 20
        feeder_limit = int(getattr(self.feeder, "max_symbols", 20)) if self.feeder else 20
        capacity = max(1, min(20, configured_limit, feeder_limit))
        symbols = []
        seen = set()
        for market in qualified_markets:
            symbol = str(market.get("symbol", "")).upper().strip()
            if symbol and symbol.isalnum() and symbol.endswith("USDT") and symbol not in seen:
                seen.add(symbol)
                symbols.append(symbol)
                if len(symbols) >= capacity:
                    break
        return symbols

    def _evaluate_symbol(self, market, broader_context):
        symbol=str(market.get("symbol","")).upper()
        if not symbol or not self.market_data or not self.decision_engine or not self.risk_engine: return None
        cfg=self.config
        exchange_order=["binance"] if cfg.get("entry_mode") == "AUTONOMOUS_DEMO" else [x for x in ("binance","bybit","delta") if self.config.get("exchange_enabled",{}).get(x,True)]
        book=None; trades=[]; exchange=None
        for ex in exchange_order:
            candidate=self.market_data.get_book(ex,symbol)
            if candidate and candidate.get("synchronized") and not candidate.get("stale") and not candidate.get("integrity_error"):
                book=candidate; exchange=ex; trades=self.market_data.get_recent_trades(ex,symbol,500); break
        depth_usd=None
        if isinstance(book,dict):
            try:
                depth_usd=sum(float(level[0])*float(level[1]) for level in (book.get("bids",[])[:10]+book.get("asks",[])[:10]))
            except (TypeError,ValueError,IndexError,OverflowError):
                depth_usd=None
        market_data={"spread_pct":market.get("spread_pct"),"quote_volume_24h":market.get("quote_volume_24h"),
            "liquidity_usd":depth_usd,"range_24h_pct":market.get("range_24h_pct"),"price_change_24h_pct":market.get("price_change_24h_pct")}
        inputs={"market":market_data,"broader_context":broader_context}
        enabled=cfg.get("strategy_enabled",{})
        if book:
            if enabled.get("order_book_imbalance",True):
                inputs["imbalance"]=self._detect(self.imbalance,book,trades,10)
            if enabled.get("absorption",True):
                inputs["absorption"]=self._detect(self.absorption,book,trades,15)
            if enabled.get("liquidity_zones",True):
                inputs["zones"]=self._detect(self.zones,book,trades,300)
            if enabled.get("trade_flow_momentum",True):
                inputs["trade_flow"]=self._detect(self.trade_flow,book,trades,15)
        account=self.paper_engine.account()
        equity=float(account.get("equity",0)); risk_basis=float(account.get("initial_equity",equity)); positions=len(self.paper_engine.positions); cfg=self.config
        risk=self.risk_engine.evaluate_runtime_gate(account_equity=equity,closed_trades=self.paper_engine.closed_trades,
            orders=self.paper_engine.orders,positions=self.paper_engine.positions,symbol=symbol,config=cfg,synchronized_book=bool(book),risk_limit_basis_equity=risk_basis,fee_rate=self.paper_engine.fee_rate)
        risk_blockers=risk["blockers"]
        risk["exchange"]=exchange
        result=self.decision_engine.evaluate(symbol,inputs,risk)
        result["exchange"]=exchange; result["price"]=market.get("last_price")
        allowed_direction=str(cfg.get("trading_direction","BOTH")).upper()
        if (result.get("decision")=="BUY" and allowed_direction=="SHORT") or (result.get("decision")=="SELL" and allowed_direction=="LONG"):
            result["decision"]="HOLD"; result["side"]="NEUTRAL"; result["entry_eligible"]=False
            result.setdefault("reasons",[]).append("Operator trading-direction control blocked this side")
        # Stage 6.2 converts only fully-qualified nine-layer signals into short-lived
        # Demo candidates. This boundary is read-only and cannot submit paper or
        # exchange orders; Stage 6.3 onward consumes the candidate separately.
        candidate_market={**market,"book_update_id":book.get("last_update_id") if isinstance(book,dict) else None}
        result["signal_to_trade"]=self.signal_to_trade_engine.build_candidate(
            result,candidate_market,exchange=exchange,
            book_synchronized=bool(book and book.get("synchronized") is True and not book.get("integrity_error")),
            book_stale=bool(not book or book.get("stale") is True),
        )
        # Convert decision into a guarded PAPER-only simulated order. No exchange
        # API or demo/live order endpoint is called from this runtime.
        session_allowed=True; session_blockers=[]
        if self.validation_session:
            session_allowed,session_blockers=self.validation_session.entry_gate(result.get("side","NEUTRAL"),bool(book),equity,positions)
        result["controlled_session_gate"]={"allowed":session_allowed,"blockers":session_blockers,"session_state":self.validation_session.state if self.validation_session else "NOT_CONFIGURED"}
        if result.get("entry_eligible") and not risk_blockers and session_allowed and cfg.get("entry_mode", "AUTONOMOUS_PAPER") == "AUTONOMOUS_PAPER":
            side="long" if result.get("side")=="BUY" else "short"
            price=float(market.get("last_price") or 0)
            stop_pct=float(cfg.get("initial_stop_loss_pct",cfg.get("trailing_stop_pct",1.0)))
            stop_price=price*(1-stop_pct/100) if side=="long" else price*(1+stop_pct/100)
            sizing=self.risk_engine.calculate({"symbol":symbol,"account_equity":equity,"entry_price":price,
                "stop_loss_price":stop_price,"side":side,"risk_per_trade_pct":min(float(cfg.get("risk_per_trade_pct",0.5)),float(self.validation_session.config_values.get("max_single_trade_risk_pct",0.5)) if self.validation_session else 0.5),
                "leverage":min(float(cfg.get("max_leverage",1)),5,float(self.validation_session.config_values.get("max_leverage",5)) if self.validation_session else 5),"max_position_notional_pct":cfg.get("max_position_notional_pct",25),"fee_rate":self.paper_engine.fee_rate})
            if sizing.get("position_quantity",0)>0:
                qty=float(sizing["position_quantity"])
                post_sizing_gate=self.risk_engine.evaluate_runtime_gate(account_equity=equity,closed_trades=self.paper_engine.closed_trades,
                    orders=self.paper_engine.orders,positions=self.paper_engine.positions,symbol=symbol,config=cfg,synchronized_book=bool(book),
                    proposed_trade_risk_cash=abs(price-stop_price)*qty+qty*(price+stop_price)*self.paper_engine.fee_rate,proposed_notional=price*qty,proposed_leverage=float(sizing.get("leverage",1)),risk_limit_basis_equity=risk_basis,fee_rate=self.paper_engine.fee_rate)
                result["post_sizing_risk_gate"]=post_sizing_gate
                if not post_sizing_gate["allowed"]:
                    result["paper_execution"]={"status":"REJECTED","reason":"Post-sizing risk gate rejected the entry","blockers":post_sizing_gate["blockers"],"sizing":sizing}
                else:
                    try:
                        self.paper_engine.submit({"symbol":symbol,"side":side,"quantity":qty,"price":price,
                            "leverage":sizing["leverage"],"stop_loss_price":stop_price,
                            "tsl_enabled":bool(cfg.get("trailing_stop_enabled",True)),
                            "tsl_distance_pct":float(cfg.get("trailing_stop_pct",1.0)),
                            "ttp_enabled":bool(cfg.get("trailing_take_profit_enabled",True)),
                            "ttp_activation_pct":float(cfg.get("trailing_take_profit_activation_pct",1.0)),
                            "ttp_trail_pct":float(cfg.get("trailing_take_profit_pct",0.5))})
                        result["paper_execution"]={"status":"SIMULATED_OPEN","sizing":sizing,"final_risk_gate":"PASSED"}
                        if self.validation_session: self.validation_session.record_entry(symbol,side,{"decision_score":result.get("score")})
                    except (ValueError,TypeError) as exc:
                        result["paper_execution"]={"status":"REJECTED","reason":str(exc)}
            else:
                result["paper_execution"]={"status":"REJECTED","reason":"Risk sizing returned zero quantity","sizing":sizing}
        else:
            result["paper_execution"]={"status":"NOT_EXECUTED","reason":"Decision, risk gate, or controlled-session gate did not permit entry","session_blockers":session_blockers}
        result["evaluated_at"] = time.time()
        return result

    async def _persist_decision(self, result):
        symbol=result.get("symbol","")
        signature=(result.get("decision"),result.get("side"),result.get("paper_execution",{}).get("status"),result.get("demo_execution",{}).get("status"))
        if not self.repository:
            result["decision_persistence"]={"status":"NOT_CONFIGURED","record_id":None}
            result["signal_persistence"]={"status":"NOT_CONFIGURED","record_id":None}
            return
        if self._logged_signatures.get(symbol)==signature:
            decision_id=self._decision_record_ids.get(symbol)
            signal_id=self._signal_record_ids.get(symbol)
            result["decision_persistence"]={"status":"UNCHANGED" if decision_id else "UNCONFIRMED","record_id":decision_id}
            result["signal_persistence"]={"status":"UNCHANGED" if signal_id else "UNCONFIRMED","record_id":signal_id} if result.get("decision") in ("BUY","SELL") else {"status":"NOT_APPLICABLE","record_id":None}
            return
        try:
            rows=await self.repository.decision(symbol,result.get("decision","HOLD"),score=result.get("score"),
                layers=result.get("layers",{}),rationale={"reasons":result.get("reasons",[]),"paper_execution":result.get("paper_execution",{})},
                market_context={"exchange":result.get("exchange"),"price":result.get("price"),"mode":"BINANCE_FUTURES_DEMO_ONLY" if self.config.get("entry_mode")=="AUTONOMOUS_DEMO" else "PAPER_ONLY"})
            decision_id=rows[0].get("id") if isinstance(rows,list) and rows and isinstance(rows[0],dict) else rows.get("id") if isinstance(rows,dict) else None
            self._logged_signatures[symbol]=signature
            if decision_id:
                self._decision_record_ids[symbol]=decision_id
            else:
                self._decision_record_ids.pop(symbol,None)
            result["decision_persistence"]={"status":"PERSISTED" if decision_id else "UNCONFIRMED","record_id":decision_id}
            if result.get("decision") in ("BUY","SELL"):
                try:
                    signal_rows=await self.repository.signal(symbol,result["side"],"NINE_LAYER_CONSENSUS",
                        confidence=result.get("consensus_ratio"),status="demo_executed" if result.get("demo_execution",{}).get("status")=="PROTECTED_DEMO_POSITION" else "paper_executed" if result.get("paper_execution",{}).get("status")=="SIMULATED_OPEN" else "candidate",
                        data={"score":result.get("score"),"layer_results":result.get("layers"),"mode":"BINANCE_FUTURES_DEMO_ONLY" if self.config.get("entry_mode")=="AUTONOMOUS_DEMO" else "PAPER_ONLY","paper_only":self.config.get("entry_mode")!="AUTONOMOUS_DEMO"},decision_log_id=decision_id)
                    signal_id=signal_rows[0].get("id") if isinstance(signal_rows,list) and signal_rows and isinstance(signal_rows[0],dict) else signal_rows.get("id") if isinstance(signal_rows,dict) else None
                    if signal_id:
                        self._signal_record_ids[symbol]=signal_id
                    else:
                        self._signal_record_ids.pop(symbol,None)
                    result["signal_persistence"]={"status":"PERSISTED" if signal_id else "UNCONFIRMED","record_id":signal_id}
                except Exception as signal_exc:
                    self._signal_record_ids.pop(symbol,None)
                    result["signal_persistence"]={"status":"ERROR","record_id":None,"error":type(signal_exc).__name__}
                    self._last_error=f"Signal persistence: {type(signal_exc).__name__}"
            else:
                self._signal_record_ids.pop(symbol,None)
                result["signal_persistence"]={"status":"NOT_APPLICABLE","record_id":None}
        except Exception as exc:
            self._logged_signatures.pop(symbol,None)
            self._decision_record_ids.pop(symbol,None)
            self._signal_record_ids.pop(symbol,None)
            result["decision_persistence"]={"status":"ERROR","record_id":None,"error":type(exc).__name__}
            result["signal_persistence"]={"status":"NOT_REPORTED","record_id":None}
            self._last_error=f"Decision persistence: {type(exc).__name__}"

    async def _loop(self):
        while self._running:
            if self._finish_if_expired():
                break
            if not self._paused:
                try:
                    if hasattr(self.scanner,"min_quote_volume_usdt"):
                        self.scanner.min_quote_volume_usdt=max(0.0,float(self.config.get("min_24h_volume_usd",1_000_000)))
                    scan=await self.scanner.scan(limit=min(100,int(self.config.get("max_watchlist_symbols",100))),include_rejected=False)
                    markets=scan.get("markets",[]); watch=set(self.watchlist)
                    watched=[m for m in markets if m.get("symbol") in watch]
                    min_score=float(self.config.get("min_opportunity_score",70))
                    filtered=[m for m in markets if float(m.get("suitability_score",0))>=min_score]
                    # Maintain bounded synchronized order-book streams for the top scan
                    # shortlist plus the operator watchlist. Streams need time to sync;
                    # entries are blocked until each selected book is synchronized and fresh.
                    # Automated futures scanning owns feeder slots; the independent
                    # watchlist must never crowd qualified scanner candidates out.
                    feed_symbols = self._select_order_book_feed_symbols(filtered)
                    if self.feeder:
                        await self.feeder.set_symbols(feed_symbols)
                    ready_book_symbols, pending_book_symbols = await self._wait_for_order_books(
                        feed_symbols,
                        timeout_seconds=float(self.config.get("order_book_sync_wait_seconds", 6.0)),
                    )
                    for market in markets:
                        symbol=market.get("symbol"); price=market.get("last_price")
                        if symbol and price:
                            try: self.paper_engine.mark(symbol,float(price))
                            except (ValueError,TypeError): pass
                    # Capture simulator exits into controlled-session metrics.
                    if self.validation_session:
                        closed=self.paper_engine.closed_trades
                        new_closed=closed[self._session_closed_trade_cursor:]
                        for trade in new_closed: self.validation_session.record_exit(trade)
                        self._session_closed_trade_cursor=len(closed)
                    # Broader context is sourced from a live scanner BTC ticker when present.
                    btc=next((m for m in markets if m.get("symbol")=="BTCUSDT"),None)
                    broader={"score":max(-50,min(50,float(btc.get("price_change_24h_pct",0))*2)),
                        "confidence":35,"reasons":["BTC 24h ticker context proxy"],"source":"scanner_ticker_proxy"} if btc else None
                    decision_rows=[]
                    # Evaluate only the exact candidate set subscribed by the feeder.
                    feed_symbol_set = set(feed_symbols)
                    evaluation_limit = min(20, max(1, int(self.config.get("decision_scan_limit", 20))))
                    evaluation_markets = [
                        market for market in filtered
                        if str(market.get("symbol", "")).upper() in feed_symbol_set
                    ][:evaluation_limit]
                    for market in evaluation_markets:
                        result=self._evaluate_symbol(market,broader)
                        if result:
                            candidate=(result.get("signal_to_trade") or {}).get("candidate")
                            if (self.demo_execution_callback and self.config.get("entry_mode") == "AUTONOMOUS_DEMO"
                                and self.config.get("demo_auto_execution_enabled") is True
                                and isinstance(candidate,dict) and candidate.get("status") == "ELIGIBLE_DEMO_CANDIDATE"):
                                symbol=str(candidate.get("symbol","")).upper()
                                now=time.time()
                                cooldown=max(0,int(self.config.get("cooldown_seconds",300)))
                                last=self._last_demo_attempt_by_symbol.get(symbol,0)
                                if now-last >= cooldown:
                                    try:
                                        demo_result=await self.demo_execution_callback(candidate,self.config)
                                        result["demo_execution"]=demo_result
                                        if not isinstance(demo_result,dict) or demo_result.get("status") != "BLOCKED":
                                            self._last_demo_attempt_by_symbol[symbol]=now
                                    except Exception as demo_exc:
                                        self._last_demo_attempt_by_symbol[symbol]=now
                                        result["demo_execution"]={"status":"ERROR","reason":type(demo_exc).__name__}
                                        self._last_error=f"Demo execution: {type(demo_exc).__name__}"
                                else:
                                    result["demo_execution"]={"status":"COOLDOWN","retry_after_seconds":max(0,int(cooldown-(now-last)))}
                            else:
                                result["demo_execution"]={"status":"NOT_ATTEMPTED","reason":"Demo auto-execution is not fully enabled or candidate is not eligible"}
                            decision_rows.append(result); self._last_decisions_by_symbol[result["symbol"]]=result
                    self._decisions=decision_rows[-100:]
                    for decision in decision_rows:
                        await self._persist_decision(decision)
                    self._last_scan={"scanned":scan.get("total_symbols_scanned",0),"candidate_count":scan.get("candidate_count",0),
                        "shortlist_count":len(filtered),"watchlist_candidates":[{"symbol":m.get("symbol"),"score":m.get("suitability_score"),"price":m.get("last_price")} for m in watched],
                        "top_candidates":[{"symbol":m.get("symbol"),"score":m.get("suitability_score"),"price":m.get("last_price")} for m in filtered[:10]],
                        "entry_status":"Nine-layer Demo candidates are routed only through the guarded Binance Futures Demo coordinator; server-side feature flag, PostgreSQL risk ledger and persistent kill switch remain mandatory",
                        "order_book_input":{"requested_symbols":len(feed_symbols),"ready_symbols":ready_book_symbols,"pending_symbols":pending_book_symbols,"ready_count":len(ready_book_symbols),"pending_count":len(pending_book_symbols),"sync_wait_seconds":float(self.config.get("order_book_sync_wait_seconds",6.0))},
                        "decision_summary":{"evaluated":len(decision_rows),"buy":sum(x["decision"]=="BUY" for x in decision_rows),"sell":sum(x["decision"]=="SELL" for x in decision_rows),"hold":sum(x["decision"]=="HOLD" for x in decision_rows),"reject":sum(x["decision"]=="REJECT" for x in decision_rows)}}
                    self._last_scan_time=time.time(); self._scan_count+=1; self._last_error=None
                    ds=self._last_scan["decision_summary"]
                    qualified=[d for d in decision_rows if ((d.get("signal_to_trade") or {}).get("candidate") or {}).get("status")=="ELIGIBLE_DEMO_CANDIDATE"]
                    statuses=[str((d.get("demo_execution") or {}).get("status","NOT_ATTEMPTED")).upper() for d in decision_rows]
                    risk_layers=[(d.get("layers") or {}).get("risk_execution") or {} for d in decision_rows]
                    blocked=sum(1 for layer in risk_layers if str(layer.get("direction","")).upper()=="BLOCK")
                    attempted=sum(1 for status in statuses if status not in {"NOT_ATTEMPTED","COOLDOWN"})
                    filled=sum(1 for status in statuses if status=="PROTECTED_DEMO_POSITION")
                    rejected=sum(1 for status in statuses if status in {"REJECTED","BLOCKED","HALTED","ERROR"})
                    scan_at=datetime.fromtimestamp(self._last_scan_time,timezone.utc).isoformat()
                    scanned=int(scan.get("total_symbols_scanned",len(markets)) or 0)
                    self._last_scan["funnel"]={
                        "market_scanner":{"symbols_scanned":scanned,"scan_candidates":int(scan.get("candidate_count",0) or 0)},
                        "scanner_filter":{"passed":int(scan.get("candidate_count",0) or 0),"shortlisted":int(scan.get("selected_count",len(markets)) or 0),"not_shortlisted":max(0,scanned-int(scan.get("candidate_count",0) or 0)),"suitability_passed":len(filtered)},
                        "nine_layer":{"evaluated":len(decision_rows),"buy":ds["buy"],"sell":ds["sell"],"hold":ds["hold"],"reject":ds["reject"]},
                        "opportunity":{"qualified":len(qualified),"not_qualified":max(0,len(decision_rows)-len(qualified))},
                        "risk_gate":{"blocked":blocked,"not_blocked":max(0,len(qualified)-blocked)},
                        "demo_execution":{"attempted":attempted,"filled":filled,"rejected_or_halted":rejected}}
                    self._last_scan["scan_count"]=self._scan_count
                    self._last_scan["last_scan_at"]=scan_at
                    self._last_scan["persistence_status"]="PERSISTED" if self.repository else "NOT_CONFIGURED"
                    if self.repository:
                        ok=await self.repository.save_monitoring_snapshot(self._last_scan,self._scan_count,scan_at)
                        if not ok:
                            self._last_scan["persistence_status"]="ERROR"
                except Exception as exc:
                    self._last_error=f"{type(exc).__name__}: {str(exc)[:250]}"
            if self._finish_if_expired():
                break
            interval=max(5,int(self.config.get("scanner_interval_seconds",60)))
            remaining=self._remaining_run_seconds()
            await asyncio.sleep(min(interval,remaining) if self._running and not self._paused else interval)
