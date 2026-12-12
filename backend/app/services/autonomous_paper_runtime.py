"""Operator-controlled nine-layer runtime for Binance Futures Demo execution."""
from __future__ import annotations
import asyncio, time, logging, math, uuid
from datetime import datetime, timezone
from typing import Any
from app.services.signal_to_trade import SignalToTradeEngine

logger = logging.getLogger(__name__)

class AutonomousPaperRuntime:
    def __init__(self, scanner, paper_engine, config:dict[str,Any], watchlist:list[str],
                 market_data=None, imbalance=None, absorption=None, zones=None, trade_flow=None,
                 feeder=None, risk_engine=None, decision_engine=None, repository=None, validation_session=None, broader_symbol="BTCUSDT", signal_to_trade_engine=None, demo_execution_callback=None, demo_account_provider=None, live_execution_callback=None, live_account_provider=None, live_risk_engine=None):
        self.scanner=scanner; self.paper_engine=paper_engine
        self.market_data=market_data; self.feeder=feeder; self.imbalance=imbalance; self.absorption=absorption
        self.zones=zones; self.trade_flow=trade_flow; self.risk_engine=risk_engine
        self.decision_engine=decision_engine; self.repository=repository; self.validation_session=validation_session
        self.signal_to_trade_engine=signal_to_trade_engine or SignalToTradeEngine(config)
        self.demo_execution_callback=demo_execution_callback
        self.demo_account_provider=demo_account_provider
        self.live_execution_callback=live_execution_callback
        self.live_account_provider=live_account_provider
        self.live_risk_engine=live_risk_engine
        # Certification gate: Live routing remains disabled until the complete
        # router, reconciliation and protective-order suite is independently proven.
        self.live_execution_router_ready=False
        self.environment_switch_guard=None
        self.live_execution_server_enabled=False
        self.live_risk_storage_ready=False
        self.live_risk_reconciliation={"attempted":False,"complete":False,"reason":"LIVE_ROUTER_NOT_CERTIFIED"}
        self.live_read_only_preflight=None
        self.live_user_stream_monitor=None
        self.live_startup_recovery_status={"attempted":False,"complete":False,"reason":"LIVE_STARTUP_RECOVERY_NOT_ATTEMPTED"}
        self._last_demo_attempt_by_symbol={}
        self.config=dict(config); self.watchlist=list(watchlist); self.broader_symbol=broader_symbol
        # Deployment facts are injected by main.py; defaults remain fail-closed.
        self.demo_execution_server_enabled=False
        self.demo_risk_storage_ready=False
        self._task=None; self._stage_task=None; self._running=False; self._paused=False
        self._runtime_task_restart_count=0
        self._supervisor_restart_delay_seconds=1.0
        self._run_duration_seconds=int(self.config.get("run_duration_seconds",604800))
        self._run_deadline_monotonic=None; self._run_remaining_seconds=float(self._run_duration_seconds)
        self._run_expires_at=None; self._stop_reason=None
        self._last_scan=None; self._last_error=None; self._scan_count=0; self._started_at=None; self._last_scan_time=None; self._scan_started_at=None
        self._decisions=[]; self._last_decisions_by_symbol={}; self._logged_signatures={}; self._decision_record_ids={}; self._signal_record_ids={}; self._session_closed_trade_cursor=0
        self._pending_persistence_by_symbol={}
        self._execution_queue=asyncio.Queue(maxsize=100)
        self._execution_worker_task=None
        self._stage3_event_task=None
        self._execution_symbols_inflight=set()
        self._persistence_task=None
        self._scan_progress=None
        self._scan_duration_seconds=None
        self._last_scan_duration_seconds=None
        # Stage 2 eligibility changes are applied immediately through dynamic
        # SUBSCRIBE/UNSUBSCRIBE; unchanged symbols keep their existing socket.
        self._feed_subscription_refresh_seconds=900.0
        self._last_feed_subscription_refresh_monotonic=None
        self._feed_subscription_symbols=()
        # Independent stage clocks: a slow Stage 3 cycle never shifts Stage 1/2 deadlines.
        self._stage1_interval_seconds = 3 * 60 * 60
        self._stage2_interval_seconds = 0  # event-driven: Stage 1 membership changes only
        self._stage1_universe = None
        self._stage2_snapshot = None
        self._stage1_last_success_at = None
        self._stage2_last_success_at = None
        self._stage1_next_due_monotonic = 0.0
        self._stage2_next_due_monotonic = 0.0
        self._stage1_last_duration_seconds = None
        self._stage2_last_duration_seconds = None
        self._stage1_error = None
        self._stage2_error = None
        self._stage3_symbol_locks = {}
        self._stage3_evaluated_event_count = 0
        self._stage3_last_event_at = None
        self._stage3_last_evaluated_update_by_symbol = {}
        self._stage3_last_evaluated_at_by_symbol = {}
        self._stage3_demo_risk_snapshot = None
        self._stage3_demo_risk_snapshot_at_monotonic = 0.0
        self._stage3_worker_count = 0
        self._stage3_worker_limit = max(1, min(32, int(self.config.get("stage3_max_concurrent_symbols", 8))))

    def _feed_subscription_refresh_due(self, symbols, now_monotonic=None):
        """Return true immediately when Stage 2 eligibility changes."""
        desired = tuple(sorted(set(symbols)))
        return desired != self._feed_subscription_symbols

    def _demo_risk_status(self):
        ledger = getattr(self, "demo_risk_ledger", None)
        if ledger is None:
            return {"active": False, "reason": None, "verified": False}
        try:
            kill = ledger.kill_switch_status()
            if (kill.get("active") is True
                    and kill.get("reason") == "CLOSED_TRADE_RISK_HALT:MAX_CONSECUTIVE_LOSSES_REACHED"
                    and isinstance(kill.get("cooldown_until_ms"), int)
                    and int(time.time() * 1000) >= kill["cooldown_until_ms"]):
                # Cooldown expiry depends on the durable reservation/protection
                # ledger and a connected private stream, never global reconciliation.
                stream_monitor = getattr(self, "demo_user_stream_monitor", None)
                stream_ready = stream_monitor is None or getattr(stream_monitor, "connected", False) is True
                if stream_ready:
                    readiness = ledger.cooldown_release_readiness()
                    if readiness.get("ready") is True:
                        try:
                            ledger.release_consecutive_loss_cooldown(automatic=True)
                            kill = ledger.kill_switch_status()
                            logger.info("Automatically released expired consecutive-loss cooldown after durable reservation/protection checks")
                        except Exception as release_exc:
                            # Expiry alone never overrides unresolved orders or missing protection.
                            logger.warning("Consecutive-loss cooldown expiry did not pass release guards: %s", type(release_exc).__name__)
            return {**kill, "verified": True}
        except Exception:
            return {"active": True, "reason": "PERSISTENT_RISK_LEDGER_UNAVAILABLE", "verified": False}

    def _automatic_demo_execution_readiness(self, ledger_status=None):
        """Report the same fail-closed gates used by the Demo entry callback.

        Callers that already fetched the durable ledger snapshot may pass it in,
        avoiding a second round of identical PostgREST reads in one status request.
        Entry-time callers omit it and always perform a fresh safety check.
        """
        blockers=[]
        if not self._running or self._paused:
            blockers.append("AUTONOMOUS_RUNTIME_NOT_RUNNING")
        if self.config.get("demo_auto_execution_enabled") is not True or self.config.get("entry_mode") != "AUTONOMOUS_DEMO":
            blockers.append("OPERATOR_DEMO_EXECUTION_SWITCH_OFF")
        if self.config.get("exchange_enabled", {}).get("binance", True) is not True:
            blockers.append("BINANCE_DEMO_FEED_DISABLED")
        if not self.demo_execution_server_enabled:
            blockers.append("SERVER_DEMO_EXECUTION_FEATURE_FLAG_OFF")
        if self.demo_execution_callback is None:
            blockers.append("DEMO_EXECUTION_COORDINATOR_NOT_CONFIGURED")
        if self.demo_risk_storage_ready is not True:
            blockers.append("VERIFIED_POSTGRES_RISK_LEDGER_REQUIRED")
        ledger=ledger_status if ledger_status is not None else self._demo_risk_status()
        if ledger.get("verified") is not True:
            blockers.append("PERSISTENT_RISK_LEDGER_UNAVAILABLE")
        if ledger.get("active") is not False:
            blockers.append("PERSISTENT_RISK_KILL_SWITCH_ACTIVE")
        stream_monitor=getattr(self,"demo_user_stream_monitor",None)
        if stream_monitor is not None and getattr(stream_monitor,"connected",False) is not True:
            blockers.append("BINANCE_DEMO_PRIVATE_STREAM_DISCONNECTED")
        try:
            paper_halt=self.risk_engine.kill_switch_status() if self.risk_engine else {"active":True}
            if paper_halt.get("active") is not False:
                blockers.append("RISK_ENGINE_HALT_ACTIVE")
        except Exception:
            blockers.append("RISK_ENGINE_STATUS_UNAVAILABLE")
        return {"enabled":not blockers,"blockers":blockers}

    def _automatic_live_execution_readiness(self):
        blockers=[]
        if not self._running or self._paused:
            blockers.append("AUTONOMOUS_RUNTIME_NOT_RUNNING")
        if self.config.get("live_auto_execution_enabled") is not True or self.config.get("entry_mode") != "AUTONOMOUS_LIVE":
            blockers.append("OPERATOR_LIVE_EXECUTION_SWITCH_OFF")
        if self.config.get("exchange_enabled", {}).get("binance", True) is not True:
            blockers.append("BINANCE_LIVE_MARKET_FEED_DISABLED")
        if getattr(self, "live_schema_isolation_certified", False) is not True:
            blockers.append("LIVE_SCHEMA_ISOLATION_NOT_CERTIFIED")
        if self.live_execution_server_enabled is not True:
            blockers.append("SERVER_LIVE_EXECUTION_FEATURE_FLAG_OFF")
        if self.live_execution_callback is None:
            blockers.append("LIVE_EXECUTION_COORDINATOR_NOT_CONFIGURED")
        if self.live_risk_engine is None:
            blockers.append("LIVE_RISK_ENGINE_NOT_CONFIGURED")
        if self.live_execution_router_ready is not True:
            blockers.append("LIVE_EXECUTION_ROUTER_NOT_CERTIFIED")
        if self.live_risk_storage_ready is not True:
            blockers.append("VERIFIED_LIVE_RISK_LEDGER_REQUIRED")
        try:
            ledger=getattr(self,"live_risk_ledger",None)
            kill=ledger.kill_switch_status() if ledger is not None else {"active":True}
            if kill.get("active") is not False:
                blockers.append("LIVE_PERSISTENT_KILL_SWITCH_ACTIVE")
        except Exception:
            blockers.append("LIVE_RISK_LEDGER_UNAVAILABLE")
        reconciliation=getattr(self,"live_risk_reconciliation",{}) or {}
        if reconciliation.get("complete") is not True:
            blockers.append("BINANCE_LIVE_RECONCILIATION_INCOMPLETE")
        preflight=getattr(self,"live_read_only_preflight",None) or {}
        if preflight.get("read_only_preflight_passed") is not True:
            blockers.append("BINANCE_LIVE_READ_ONLY_PREFLIGHT_NOT_PASSED")
        if preflight.get("position_mode") != "ONE_WAY":
            blockers.append("BINANCE_LIVE_ONE_WAY_POSITION_MODE_REQUIRED")
        stream=getattr(self,"live_user_stream_monitor",None)
        if stream is None or getattr(stream,"connected",False) is not True:
            blockers.append("BINANCE_LIVE_PRIVATE_STREAM_DISCONNECTED")
        return {"enabled":not blockers,"blockers":blockers}

    def _selected_execution_callback(self):
        if self.config.get("execution_environment") == "BINANCE_FUTURES_LIVE":
            return self.live_execution_callback
        return self.demo_execution_callback

    def _selected_account_provider(self):
        if self.config.get("execution_environment") == "BINANCE_FUTURES_LIVE":
            return self.live_account_provider
        return self.demo_account_provider

    def _selected_execution_is_live(self):
        return self.config.get("execution_environment") == "BINANCE_FUTURES_LIVE"

    def status(self):
        # Reuse one durable snapshot within this response. Never share this
        # snapshot across requests or entry attempts; risk gates stay fresh.
        ledger_status = self._demo_risk_status() if getattr(self, "demo_risk_ledger", None) else {
            "active": True, "reason": "DEMO_RISK_LEDGER_UNAVAILABLE", "verified": False
        }
        selected_live=self.config.get("execution_environment")=="BINANCE_FUTURES_LIVE"
        live_readiness=self._automatic_live_execution_readiness()
        execution_readiness=live_readiness if selected_live else self._automatic_demo_execution_readiness(ledger_status)
        closed_trades = []
        performance_query_status = "UNAVAILABLE"
        ledger = getattr(self, "demo_risk_ledger", None)
        if ledger is not None and hasattr(ledger, "closed_trades_today"):
            try:
                closed_trades = ledger.closed_trades_today()
                performance_query_status = "AVAILABLE"
            except Exception as exc:
                logger.warning("Demo closed-trade performance query unavailable: %s", type(exc).__name__)
        valid_pnls = []
        for trade in closed_trades if isinstance(closed_trades, list) else []:
            try:
                pnl = float(trade.get("net_pnl"))
                if math.isfinite(pnl):
                    valid_pnls.append(pnl)
            except (AttributeError, TypeError, ValueError, OverflowError):
                continue
        wins = sum(1 for pnl in valid_pnls if pnl > 0)
        losses = sum(1 for pnl in valid_pnls if pnl < 0)
        breakeven = sum(1 for pnl in valid_pnls if pnl == 0)
        trade_performance = {
            "source": "POSTGRES_CLOSED_TRADES_UTC_DAY" if performance_query_status == "AVAILABLE" else "UNAVAILABLE",
            "query_status": performance_query_status,
            "period": "UTC_DAY_TO_DATE",
            "closed_trades": len(valid_pnls),
            "winning_trades": wins,
            "losing_trades": losses,
            "breakeven_trades": breakeven,
            "win_rate_percent": round((wins / len(valid_pnls)) * 100, 2) if valid_pnls else None,
            "realized_net_pnl": round(sum(valid_pnls), 8),
            "gross_profit_and_loss": None,
            "gross_profit_and_loss_note": "Not available from net_pnl-only ledger projection",
        }
        return {"connected":True,"state":"RUNNING" if self._running and not self._paused else "PAUSED" if self._running else "STOPPED",
            "mode":"BINANCE_FUTURES_LIVE" if selected_live else "BINANCE_FUTURES_DEMO_ONLY","selected_execution_environment":self.config.get("execution_environment","BINANCE_FUTURES_DEMO"),"market_data_environment":getattr(self.feeder,"environment","DEMO"),"live_execution_router_ready":self.live_execution_router_ready,"live_execution_readiness":live_readiness,"automatic_exchange_order_execution":execution_readiness["enabled"],
            "automatic_demo_execution_blockers":self._automatic_demo_execution_readiness(ledger_status)["blockers"],"automatic_live_execution_blockers":live_readiness["blockers"],
            "demo_auto_execution_requested":bool(self.config.get("demo_auto_execution_enabled",False) and self.config.get("entry_mode")=="AUTONOMOUS_DEMO"),"demo_execution_callback_configured":self.demo_execution_callback is not None,"live_auto_execution_requested":bool(self.config.get("live_auto_execution_enabled",False) and self.config.get("entry_mode")=="AUTONOMOUS_LIVE"),"live_execution_callback_configured":self.live_execution_callback is not None,"scan_count":self._scan_count,
            "last_scan_time":self._last_scan_time,
            "last_scan_started_at":self._scan_started_at,
            "last_scan_age_seconds":max(0.0,time.time()-self._last_scan_time) if self._last_scan_time else None,
            "scan_progress":dict(self._scan_progress) if isinstance(self._scan_progress,dict) else None,
            "scan_duration_seconds":self._scan_duration_seconds,
            "last_scan_duration_seconds":self._last_scan_duration_seconds,
            "scanner_interval_seconds":30,
            "pipeline": {
                "stage1_universe": {"interval_seconds": self._stage1_interval_seconds,
                    "count": int((self._stage1_universe or {}).get("count", 0)),
                    "last_success_at": self._stage1_last_success_at,
                    "next_scan_at": (time.time() + max(0.0, self._stage1_next_due_monotonic - time.monotonic())) if self._stage1_last_success_at else None,
                    "duration_seconds": self._stage1_last_duration_seconds, "error": self._stage1_error},
                "stage2_eligibility": {"interval_seconds": self._stage2_interval_seconds,
                    "count": len((self._stage2_snapshot or {}).get("markets", [])),
                    "universe_count": int((self._stage2_snapshot or {}).get("universe_count", 0)),
                    "refresh_mode": "STAGE1_MEMBERSHIP_EVENTS_ONLY",
                    "last_success_at": self._stage2_last_success_at,
                    "next_scan_at": (time.time() + max(0.0, self._stage2_next_due_monotonic - time.monotonic())) if self._stage2_last_success_at and self._stage2_next_due_monotonic is not None else None,
                    "duration_seconds": self._stage2_last_duration_seconds, "error": self._stage2_error},
                "stage3_decision_interval_seconds": 30, "stage3_trigger_mode": "SYNCHRONIZED_PER_SYMBOL_WEBSOCKET_EVENTS_WITH_30S_FALLBACK", "stage3_events_evaluated": self._stage3_evaluated_event_count, "stage3_last_event_at": self._stage3_last_event_at,
                "stage4_execution": "IMMEDIATE_EVENT_HANDOFF",
            },
            "last_error":self._last_error,
            "last_scan_summary":self._last_scan,"watchlist_count":len(self.watchlist),
            "decision_engine":"nine_layer_decision_engine" if self.decision_engine else "NOT_CONFIGURED","signal_to_trade_engine":self.signal_to_trade_engine.status(),"risk_engine":"live_risk_management_engine" if self._selected_execution_is_live() and self.live_risk_engine else "risk_management_engine" if self.risk_engine else "NOT_CONFIGURED",
            "decision_count":len(self._decisions),"recent_decisions":self._decisions,
            "demo_account_risk_provider_configured":self.demo_account_provider is not None,"live_account_risk_provider_configured":self.live_account_provider is not None,
            "persistence_pending_count":len(self._pending_persistence_by_symbol),
            "stage4_queue_depth":self._execution_queue.qsize(),
            "stage4_symbols_inflight":sorted(self._execution_symbols_inflight),
            "persistence_worker_running":bool(self._persistence_task and not self._persistence_task.done()),
            "run_duration_seconds":self._run_duration_seconds,
            "configured_run_duration_seconds":int(self.config.get("run_duration_seconds",self._run_duration_seconds)),
            "runtime_task_alive":bool(self._task and not self._task.done()),
            "runtime_task_restart_count":self._runtime_task_restart_count,
            "restart_recovery":getattr(self,"restart_recovery_status",None),
            "run_remaining_seconds":max(0,int(self._run_deadline_monotonic-time.monotonic())) if self._running and not self._paused and self._run_deadline_monotonic is not None else max(0,int(self._run_remaining_seconds)) if self._running else 0,
            "run_expires_at":self._run_expires_at if self._running else None,"stop_reason":self._stop_reason,
            "multi_symbol_feeder":self.feeder.status() if self.feeder else {"state":"NOT_CONFIGURED"},
            "risk_kill_switch":ledger_status,
            "demo_trade_performance":trade_performance,
            "global_reconciliation":{"status":"RETIRED"},
            "guardrails":["Demo and Live use separate endpoints, credentials, ledgers and persistent kill switches","Live router certification, read-only account preflight, private stream and reconciliation required","Server Live execution and router-certification flags are independently required","Explicit Live arm confirmation required before any Live entry","Durable risk reservation and exchange-verified SL/TP required","Critical unavailable layers block entry","Duplicate symbol entries refused","Centralized risk gate blocks unsafe entries"]}

    async def restore_market_data_environment(self, environment: str):
        """Restore the persisted environment after restart without treating it as a user switch."""
        selected = str(environment or "").strip().upper()
        endpoints = {
            "BINANCE_FUTURES_DEMO": ("DEMO", "https://demo-fapi.binance.com"),
            "BINANCE_FUTURES_LIVE": ("LIVE", "https://fapi.binance.com"),
        }
        if selected not in endpoints:
            raise RuntimeError("UNSUPPORTED_BINANCE_EXECUTION_ENVIRONMENT")
        if self._running:
            raise RuntimeError("STOP_AUTONOMOUS_RUNTIME_BEFORE_ENVIRONMENT_SWITCH")
        if selected == "BINANCE_FUTURES_LIVE" and self.live_execution_router_ready is not True:
            raise RuntimeError("BINANCE_LIVE_EXECUTION_ROUTER_NOT_CERTIFIED")
        if selected == "BINANCE_FUTURES_LIVE" and getattr(self, "live_schema_isolation_certified", False) is not True:
            raise RuntimeError("BINANCE_LIVE_SCHEMA_ISOLATION_NOT_CERTIFIED")
        if self.feeder is None or self.scanner is None:
            raise RuntimeError("MARKET_DATA_ENVIRONMENT_SWITCH_UNAVAILABLE")
        feeder_environment, scanner_base_url = endpoints[selected]
        await self.feeder.set_environment(feeder_environment)
        self.scanner.base_url = scanner_base_url
        self.config["execution_environment"] = selected
        return {
            "environment": selected,
            "scanner_base_url": scanner_base_url,
            "order_book_feeder_environment": feeder_environment,
            "active_symbols": sorted(getattr(self.feeder, "streams", {})),
            "restored_after_restart": True,
        }

    async def switch_market_data_environment(self, environment: str):
        """Switch scanner and dynamic feeder together while the runtime is stopped."""
        selected = str(environment or "").strip().upper()
        endpoints = {
            "BINANCE_FUTURES_DEMO": ("DEMO", "https://demo-fapi.binance.com"),
            "BINANCE_FUTURES_LIVE": ("LIVE", "https://fapi.binance.com"),
        }
        if selected not in endpoints:
            raise RuntimeError("UNSUPPORTED_BINANCE_EXECUTION_ENVIRONMENT")
        if self._running:
            raise RuntimeError("STOP_AUTONOMOUS_RUNTIME_BEFORE_ENVIRONMENT_SWITCH")
        if selected == "BINANCE_FUTURES_LIVE" and self.live_execution_router_ready is not True:
            raise RuntimeError("BINANCE_LIVE_EXECUTION_ROUTER_NOT_CERTIFIED")
        if selected == "BINANCE_FUTURES_LIVE" and getattr(self, "live_schema_isolation_certified", False) is not True:
            raise RuntimeError("BINANCE_LIVE_SCHEMA_ISOLATION_NOT_CERTIFIED")
        if callable(self.environment_switch_guard):
            guard_result = await self.environment_switch_guard(selected)
            if guard_result is not True:
                raise RuntimeError("BINANCE_ENVIRONMENT_SWITCH_PREFLIGHT_FAILED")
        previous_environment = self.config.get("execution_environment", "BINANCE_FUTURES_DEMO")
        if previous_environment == "BINANCE_FUTURES_LIVE" and selected == "BINANCE_FUTURES_DEMO":
            ledger = getattr(self, "live_risk_ledger", None)
            if ledger is not None and getattr(self, "live_schema_isolation_certified", False) is True:
                ledger.set_kill_switch(True, "LIVE_ENVIRONMENT_DESELECTED")
            elif ledger is not None:
                logger.warning("Skipped Live kill-switch ledger write while schema isolation is uncertified; server-side Live execution remains disabled.")
        if self.feeder is None or self.scanner is None:
            raise RuntimeError("MARKET_DATA_ENVIRONMENT_SWITCH_UNAVAILABLE")
        feeder_environment, scanner_base_url = endpoints[selected]
        await self.feeder.set_environment(feeder_environment)
        self.scanner.base_url = scanner_base_url
        self.config["execution_environment"] = selected
        return {
            "environment": selected,
            "scanner_base_url": scanner_base_url,
            "order_book_feeder_environment": feeder_environment,
            "active_symbols": sorted(getattr(self.feeder, "streams", {})),
        }

    def apply_config(self,config):
        previous_duration=int(self.config.get("run_duration_seconds",self._run_duration_seconds))
        next_config=dict(config)
        next_duration=int(next_config.get("run_duration_seconds",previous_duration))
        self.config=next_config
        if self.decision_engine: self.decision_engine.config=dict(config)
        self.signal_to_trade_engine=SignalToTradeEngine(config)
        # A saved session-duration change applies to the current session too.
        # Preserve elapsed time; do not silently restart the session clock.
        if next_duration in {3600,7200,86400,604800} and next_duration != previous_duration:
            self._run_duration_seconds=next_duration
            if self._running and self._started_at is not None:
                elapsed=max(0.0,time.time()-self._started_at)
                self._run_remaining_seconds=max(0.0,float(next_duration)-elapsed)
                if self._paused:
                    self._run_deadline_monotonic=None
                    self._run_expires_at=None
                else:
                    self._run_deadline_monotonic=time.monotonic()+self._run_remaining_seconds
                    self._run_expires_at=datetime.fromtimestamp(time.time()+self._run_remaining_seconds,timezone.utc).isoformat()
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
        self._discard_pending_stage4("New operator session started; old in-memory signals are not replayed")
        self._running=True; self._paused=False; self._started_at=time.time()
        self._stage_task=asyncio.create_task(self._stage_refresh_loop())
        self._stage3_event_task=asyncio.create_task(self._stage3_event_loop())
        self._execution_worker_task=asyncio.create_task(self._execution_worker())
        self._task=asyncio.create_task(self._supervise_loop())
    def session_snapshot(self):
        """Return durable operator session intent; never persist monotonic clock values."""
        selected_live = self.config.get("execution_environment") == "BINANCE_FUTURES_LIVE"
        mode = "BINANCE_FUTURES_LIVE" if selected_live else "BINANCE_FUTURES_DEMO_ONLY"
        entry_mode = str(self.config.get("entry_mode") or ("AUTONOMOUS_LIVE" if selected_live else "AUTONOMOUS_DEMO"))
        auto_execution_enabled = (
            self.config.get("live_auto_execution_enabled") is True
            if selected_live else self.config.get("demo_auto_execution_enabled") is True
        )
        if not self._running or self._paused or not self._run_expires_at:
            return {
                "active": False,
                "state": "PAUSED" if self._running and self._paused else "STOPPED",
                "mode": mode,
                "entry_mode": entry_mode,
                "auto_execution_enabled": auto_execution_enabled,
            }
        return {
            "active": True,
            "state": "RUNNING",
            "started_at": datetime.fromtimestamp(self._started_at, timezone.utc).isoformat() if self._started_at else None,
            "expires_at": self._run_expires_at,
            "duration_seconds": int(self._run_duration_seconds),
            "mode": mode,
            "entry_mode": entry_mode,
            "auto_execution_enabled": auto_execution_enabled,
        }

    async def restore_session(self, session: dict[str, Any]) -> bool:
        """Restore an unexpired operator session only after its environment's recovery gates pass."""
        if not isinstance(session, dict) or session.get("active") is not True or session.get("state") != "RUNNING":
            return False
        mode = str(session.get("mode") or "").upper()
        selected_environment = str(self.config.get("execution_environment") or "BINANCE_FUTURES_DEMO").upper()
        if mode == "BINANCE_FUTURES_DEMO_ONLY":
            if selected_environment != "BINANCE_FUTURES_DEMO":
                return False
        elif mode == "BINANCE_FUTURES_LIVE":
            if selected_environment != "BINANCE_FUTURES_LIVE":
                return False
            if (
                session.get("entry_mode") != "AUTONOMOUS_LIVE"
                or session.get("auto_execution_enabled") is not True
                or self.config.get("entry_mode") != "AUTONOMOUS_LIVE"
                or self.config.get("live_auto_execution_enabled") is not True
            ):
                return False
            startup_recovery = getattr(self, "live_startup_recovery_status", {}) or {}
            if startup_recovery.get("complete") is not True:
                return False
            readiness = self._automatic_live_execution_readiness()
            blockers = [item for item in readiness.get("blockers", []) if item != "AUTONOMOUS_RUNTIME_NOT_RUNNING"]
            if blockers:
                logger.warning("Live runtime session restore blocked by safety gates: %s", ",".join(blockers))
                return False
        else:
            return False
        try:
            duration = int(session.get("duration_seconds"))
            expires_at = datetime.fromisoformat(str(session.get("expires_at")).replace("Z", "+00:00"))
            started_at = datetime.fromisoformat(str(session.get("started_at")).replace("Z", "+00:00"))
            if duration not in {3600, 7200, 86400, 604800}:
                return False
            expires_epoch = expires_at.timestamp()
            started_epoch = started_at.timestamp()
            now_epoch = time.time()
            remaining = expires_epoch - now_epoch
            if (
                started_epoch > now_epoch + 60
                or expires_epoch <= started_epoch
                or expires_epoch - started_epoch > duration + 60
                or remaining <= 0
                or remaining > duration
            ):
                return False
        except (TypeError, ValueError, OverflowError):
            return False
        self.config["run_duration_seconds"] = duration
        self._run_duration_seconds = duration
        self._running = True
        self._paused = False
        self._started_at = started_epoch
        self._run_remaining_seconds = remaining
        self._run_deadline_monotonic = time.monotonic() + remaining
        self._run_expires_at = expires_at.astimezone(timezone.utc).isoformat()
        self._stop_reason = None
        self._discard_pending_stage4("Runtime restored; pre-restart in-memory signals are not replayed")
        self._stage_task = asyncio.create_task(self._stage_refresh_loop())
        self._stage3_event_task = asyncio.create_task(self._stage3_event_loop())
        self._execution_worker_task = asyncio.create_task(self._execution_worker())
        self._task = asyncio.create_task(self._supervise_loop())
        restored_mode = "Live" if mode == "BINANCE_FUTURES_LIVE" else "Demo"
        logger.info("Restored operator-authorized %s scan session with %.0f seconds remaining", restored_mode, remaining)
        return True



    async def _execution_worker(self):
        """Stage 4 worker: consume qualified signals independently of Stage 3 evaluation."""
        while self._running:
            item = await self._execution_queue.get()
            symbol = item["symbol"]
            result = item["result"]
            try:
                if not self._running:
                    continue
                callback = self._selected_execution_callback()
                is_live = self._selected_execution_is_live()
                execution = await callback(item["candidate"], self.config) if callback is not None else {"status":"BLOCKED","reason":"EXECUTION_COORDINATOR_NOT_CONFIGURED"}
                result["live_execution" if is_live else "demo_execution"] = execution if isinstance(execution, dict) else {
                    "status": "ERROR", "reason": "Execution coordinator returned an invalid response"
                }
                if not isinstance(execution, dict) or str(execution.get("status", "")).upper() != "BLOCKED":
                    self._last_demo_attempt_by_symbol[symbol] = time.time()
            except asyncio.CancelledError:
                # The coordinator may have reached the exchange before cancellation.
                # Mark the outcome unknown and never blindly replay this candidate.
                result["demo_execution"] = {
                    "status": "INTERRUPTED_UNKNOWN",
                    "reason": "Worker cancelled during execution; reservation-scoped verification is required",
                }
                self._last_demo_attempt_by_symbol[symbol] = time.time()
                raise
            except Exception as exc:
                self._last_demo_attempt_by_symbol[symbol] = time.time()
                result["demo_execution"] = {"status": "ERROR", "reason": type(exc).__name__}
                self._last_error = f"Demo execution: {type(exc).__name__}"
                logger.exception("Stage 4 execution handoff failed for %s", symbol)
            finally:
                self._execution_symbols_inflight.discard(symbol)
                self._execution_queue.task_done()
                self._last_decisions_by_symbol[symbol] = result
                self._decisions = list(self._last_decisions_by_symbol.values())[-200:]
                self._queue_decision_persistence([result])

    def _discard_pending_stage4(self, reason):
        """Discard only queued signals that have not begun execution."""
        while True:
            try:
                item = self._execution_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            try:
                item["result"]["demo_execution"] = {
                    "status": "CANCELLED_NOT_SUBMITTED", "reason": reason,
                }
                self._execution_symbols_inflight.discard(item["symbol"])
                self._last_decisions_by_symbol[item["symbol"]] = item["result"]
                self._queue_decision_persistence([item["result"]])
            finally:
                self._execution_queue.task_done()
        self._decisions = list(self._last_decisions_by_symbol.values())[-200:]

    def _enqueue_stage4_execution(self, candidate, result):
        """Bounded, idempotent per-symbol handoff; never blocks Stage 3."""
        symbol = str(candidate.get("symbol", "")).upper()
        if not symbol:
            result["demo_execution"] = {"status": "BLOCKED", "reason": "Missing candidate symbol"}
            return False
        if symbol in self._execution_symbols_inflight:
            result["demo_execution"] = {"status": "ALREADY_QUEUED_OR_IN_PROGRESS", "reason": "Same-symbol execution is already queued or in progress; no duplicate was added"}
            return False
        cooldown = max(0, int(self.config.get("same_symbol_cooldown_seconds", 120)))
        last = self._last_demo_attempt_by_symbol.get(symbol, 0)
        now = time.time()
        if now - last < cooldown:
            result["demo_execution"] = {"status": "COOLDOWN", "retry_after_seconds": max(0, int(cooldown - (now - last)))}
            return False
        try:
            self._execution_queue.put_nowait({"symbol": symbol, "candidate": candidate, "result": result})
        except asyncio.QueueFull:
            result["demo_execution"] = {"status": "DEFERRED", "reason": "Stage 4 queue is full; no order was submitted"}
            return False
        self._execution_symbols_inflight.add(symbol)
        result["demo_execution"] = {"status": "PENDING", "reason": "Queued for guarded Stage 4 execution"}
        return True

    async def _stage_refresh_loop(self):
        """Stage 1 discovers eligible symbols; Stage 2 only acquires their live feed."""
        while self._running:
            if self._finish_if_expired():
                return
            now = time.monotonic()
            stage1_changed = False
            if self._stage1_universe is None or now >= self._stage1_next_due_monotonic:
                started = time.monotonic()
                try:
                    if hasattr(self.scanner, "min_quote_volume_usdt"):
                        self.scanner.min_quote_volume_usdt = max(
                            0.0, float(self.config.get("min_24h_volume_usd", 1_000_000))
                        )
                    discovered = await self.scanner.discover_universe()
                    if (not isinstance(discovered, dict)
                            or not isinstance(discovered.get("symbols"), list)
                            or not isinstance(discovered.get("markets"), list)
                            or int(discovered.get("universe_count", 0) or 0) <= 0):
                        raise RuntimeError("Stage 1 returned an invalid contract-universe snapshot")

                    # The operator's minimum score is part of Stage 1 eligibility,
                    # not a Stage 2 market-data operation.
                    min_score = float(self.config.get("min_suitability_score", 70))
                    eligible_markets = [
                        row for row in discovered["markets"]
                        if isinstance(row, dict)
                        and float(row.get("suitability_score", 0) or 0) >= min_score
                    ]
                    eligible_symbols = sorted({
                        str(row["symbol"]).upper() for row in eligible_markets
                        if isinstance(row.get("symbol"), str) and row.get("symbol")
                    })
                    universe = {
                        **discovered,
                        "symbols": eligible_symbols,
                        "count": len(eligible_symbols),
                        "candidate_count": len(eligible_symbols),
                        "selected_count": len(eligible_symbols),
                        "markets": eligible_markets,
                        "eligible_count": len(eligible_symbols),
                    }
                    self._stage1_universe = universe
                    self._stage1_last_success_at = time.time()
                    self._stage1_next_due_monotonic = time.monotonic() + self._stage1_interval_seconds
                    self._stage1_last_duration_seconds = round(time.monotonic() - started, 3)
                    self._stage1_error = None
                    stage1_changed = True
                    logger.info(
                        "Stage 1 eligible universe refreshed: %s/%s symbols in %.3fs",
                        len(eligible_symbols), universe.get("universe_count", 0),
                        self._stage1_last_duration_seconds,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._stage1_error = type(exc).__name__ + ": " + str(exc)[:180]
                    logger.exception("Stage 1 refresh failed; retaining last-known-good eligible universe")

            now = time.monotonic()
            desired_symbols = tuple(sorted(set((self._stage1_universe or {}).get("symbols", []))))
            if self._stage1_universe is not None and (
                stage1_changed
                or (self._stage2_next_due_monotonic is not None and now >= self._stage2_next_due_monotonic)
            ):
                started = time.monotonic()
                try:
                    feed_symbols = list(desired_symbols)
                    # Stage 2 performs no discovery or ticker filtering. It receives
                    # the final Stage 1 symbol list and manages only live market data.
                    if self.feeder and desired_symbols != self._feed_subscription_symbols:
                        await self.feeder.set_symbols(feed_symbols)
                        self._feed_subscription_symbols = desired_symbols
                        self._last_feed_subscription_refresh_monotonic = time.monotonic()

                    # Stage 3 consumes Stage 1's eligibility metadata alongside
                    # synchronized live books/trades supplied by the Stage 2 feeder.
                    self._stage2_snapshot = {
                        **self._stage1_universe,
                        "markets": list(self._stage1_universe.get("markets", [])),
                        "universe_count": self._stage1_universe.get("universe_count", 0),
                    }
                    self._stage2_last_success_at = time.time()
                    self._stage2_next_due_monotonic = None
                    self._stage2_last_duration_seconds = round(time.monotonic() - started, 3)
                    self._stage2_error = None
                    logger.info(
                        "Stage 2 feed membership accepted: %s eligible symbols handed to live market data",
                        len(feed_symbols),
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._stage2_error = type(exc).__name__ + ": " + str(exc)[:180]
                    self._stage2_next_due_monotonic = time.monotonic() + 15.0
                    logger.exception("Stage 2 feed handoff failed; retaining last-known-good snapshot")
            await asyncio.sleep(15.0 if self._stage1_error or self._stage2_error else 2.0)

    async def _stage3_event_loop(self):
        """Evaluate synchronized per-symbol book events with a fixed worker pool.

        Pending notifications are coalesced by symbol (latest wins). A symbol is
        either queued or in flight, never both, so a slow symbol cannot create an
        unbounded number of asyncio tasks or concurrent evaluations for itself.
        """
        worker_count = max(1, min(32, int(self.config.get("stage3_max_concurrent_symbols", 8))))
        queue_capacity = max(416, int(self.config.get("stage3_pending_symbol_capacity", 1024)))
        event_queue: asyncio.Queue[str] = asyncio.Queue(maxsize=queue_capacity)
        pending_by_symbol: dict[str, dict[str, Any]] = {}
        queued_symbols: set[str] = set()
        inflight_symbols: set[str] = set()
        semaphore = asyncio.Semaphore(worker_count)
        workers: list[asyncio.Task] = []

        async def evaluate_update(update, shared_demo_risk_snapshot=None):
            symbol = str(update.get("symbol", "")).upper()
            if not symbol or not self._running or self._paused:
                return
            async with semaphore:
                # The periodic fallback and WebSocket event path share this
                # per-symbol lock so one book sequence is never evaluated twice.
                symbol_lock = self._stage3_symbol_locks.setdefault(symbol, asyncio.Lock())
                async with symbol_lock:
                    await _evaluate_locked(update, symbol, shared_demo_risk_snapshot)

        async def _evaluate_locked(update, symbol, shared_demo_risk_snapshot):
            snapshot = self._stage2_snapshot
            if not isinstance(snapshot, dict):
                return
            market = next((row for row in snapshot.get("markets", [])
                           if str(row.get("symbol", "")).upper() == symbol), None)
            if not isinstance(market, dict):
                return
            book = self.market_data.get_book("binance", symbol) if self.market_data else None
            if (not isinstance(book, dict) or book.get("synchronized") is not True
                    or book.get("stale") is not False or book.get("integrity_error")):
                return
            # Notifications are wake-up hints; the normalized latest book is
            # authoritative. A delayed notification may safely wake a newer book.
            received_ms = book.get("received_timestamp_ms")
            if not isinstance(received_ms, (int, float)) or not math.isfinite(float(received_ms)):
                return
            scan_id = uuid.uuid4().hex
            trade_window_ms = max(1000, int(float(self.config.get("stage3_trade_window_seconds", 30)) * 1000))
            evidence = self._capture_cycle_evidence(
                [symbol], scan_id, max(0, int(time.time() * 1000) - trade_window_ms)
            )
            evidence_snapshot = evidence["snapshots"].get(symbol)
            if (not evidence_snapshot
                    or evidence_snapshot.get("provenance", {}).get("book_update_id") != book.get("sequence")):
                return
            if self._stage3_last_evaluated_update_by_symbol.get(symbol) == book.get("sequence"):
                return
            min_interval = max(0, int(self.config.get("stage3_symbol_min_interval_ms", 250))) / 1000.0
            last_evaluated_at = self._stage3_last_evaluated_at_by_symbol.get(symbol, 0.0)
            wait_seconds = min_interval - (time.monotonic() - last_evaluated_at)
            if wait_seconds > 0:
                await asyncio.sleep(wait_seconds)
                # Re-read after the cadence wait; never evaluate the old snapshot
                # if a newer synchronized sequence arrived while waiting.
                newest = self.market_data.get_book("binance", symbol) if self.market_data else None
                if (not isinstance(newest, dict) or newest.get("synchronized") is not True
                        or newest.get("stale") is not False or newest.get("integrity_error")):
                    return
                if newest.get("sequence") != book.get("sequence"):
                    return
            breadth = snapshot.get("market_breadth")
            broader = ({**breadth, "scan_id": scan_id, "source": "binance_demo_stage2_market_breadth"}
                       if isinstance(breadth, dict) and breadth.get("coverage_count", 0) > 0 else None)
            result = self._evaluate_symbol(
                market, broader, evidence_snapshot, demo_risk_snapshot=shared_demo_risk_snapshot
            )
            if not result:
                return
            # Consume the sequence only after a complete, valid decision result.
            self._stage3_last_evaluated_update_by_symbol[symbol] = book.get("sequence")
            self._stage3_last_evaluated_at_by_symbol[symbol] = time.monotonic()
            result["demo_execution"] = {
                "status": "PENDING", "reason": "Stage 3 WebSocket event qualified; Stage 4 handoff pending"
            }
            self._last_decisions_by_symbol[symbol] = result
            self._decisions = list(self._last_decisions_by_symbol.values())[-200:]
            candidate = (result.get("signal_to_trade") or {}).get("candidate")
            selected_live = self._selected_execution_is_live()
            selected_callback = self._selected_execution_callback()
            selected_enabled = self.config.get("live_auto_execution_enabled") is True if selected_live else self.config.get("demo_auto_execution_enabled") is True
            live_ready = (not selected_live) or self._automatic_live_execution_readiness().get("enabled") is True
            if (selected_callback and selected_enabled and live_ready
                    and isinstance(candidate, dict)
                    and candidate.get("status") == "ELIGIBLE_DEMO_CANDIDATE"):
                self._enqueue_stage4_execution(candidate, result)
            else:
                result["live_execution" if selected_live else "demo_execution"] = {
                    "status": "NOT_ATTEMPTED",
                    "reason": "Selected environment auto-execution is not enabled, certified or candidate is not eligible",
                }
            self._stage3_evaluated_event_count += 1
            self._stage3_last_event_at = time.time()
            self._queue_decision_persistence([result])

        def schedule_update(update):
            symbol = str(update.get("symbol", "")).upper()
            if not symbol:
                return
            # Overwrite an older pending event for this symbol. If the symbol is
            # already queued/in-flight, its worker will consume the newest value.
            pending_by_symbol[symbol] = update
            if symbol in queued_symbols or symbol in inflight_symbols:
                return
            try:
                event_queue.put_nowait(symbol)
                queued_symbols.add(symbol)
            except asyncio.QueueFull:
                # Capacity is deliberately at least the certified Stage 1 universe
                # size. Keep the newest event pending; a later wake-up can retry it.
                self._last_error = "STAGE3_PENDING_SYMBOL_QUEUE_CAPACITY_REACHED"

        async def run_worker():
            while self._running:
                if self._paused:
                    await asyncio.sleep(0.1)
                    continue
                symbol = await event_queue.get()
                queued_symbols.discard(symbol)
                update = pending_by_symbol.pop(symbol, None)
                if update is None:
                    event_queue.task_done()
                    continue
                inflight_symbols.add(symbol)
                try:
                    shared_risk_snapshot = None
                    account_provider = self._selected_account_provider()
                    if account_provider is not None:
                        try:
                            now_monotonic = time.monotonic()
                            if now_monotonic - self._stage3_demo_risk_snapshot_at_monotonic >= 1.0:
                                self._stage3_demo_risk_snapshot = await account_provider()
                                self._stage3_demo_risk_snapshot_at_monotonic = now_monotonic
                            shared_risk_snapshot = self._stage3_demo_risk_snapshot
                        except Exception as exc:
                            # Fail closed for this update. A later book event will
                            # retry with a fresh account/risk snapshot.
                            self._last_error = f"Binance selected account/risk snapshot: {type(exc).__name__}"
                            continue
                    await evaluate_update(update, shared_risk_snapshot)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._last_error = f"Stage 3 worker: {type(exc).__name__}: {str(exc)[:160]}"
                    logger.exception("Stage 3 bounded worker failed for %s", symbol)
                finally:
                    inflight_symbols.discard(symbol)
                    # Events arriving during evaluation were coalesced into the
                    # pending map. Re-queue exactly one latest update for this symbol.
                    if (self._running and not self._paused and symbol in pending_by_symbol
                            and symbol not in queued_symbols):
                        try:
                            event_queue.put_nowait(symbol)
                            queued_symbols.add(symbol)
                        except asyncio.QueueFull:
                            self._last_error = "STAGE3_PENDING_SYMBOL_QUEUE_CAPACITY_REACHED"
                    event_queue.task_done()

        workers = [asyncio.create_task(run_worker()) for _ in range(worker_count)]
        self._stage3_worker_limit = worker_count
        self._stage3_worker_count = len(workers)
        try:
            while self._running:
                if not self.feeder or not hasattr(self.feeder, "next_book_update"):
                    await asyncio.sleep(1.0)
                    continue
                try:
                    update = await asyncio.wait_for(self.feeder.next_book_update(), timeout=30.0)
                    self.feeder._book_update_queue.task_done()
                    latest = {str(update.get("symbol", "")).upper(): update}
                    while True:
                        try:
                            queued = self.feeder._book_update_queue.get_nowait()
                            latest[str(queued.get("symbol", "")).upper()] = queued
                            self.feeder._book_update_queue.task_done()
                        except asyncio.QueueEmpty:
                            break
                    for symbol, item in latest.items():
                        if symbol:
                            schedule_update(item)
                except asyncio.TimeoutError:
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._last_error = f"Stage 3 event evaluation: {type(exc).__name__}: {str(exc)[:160]}"
                    logger.exception("Stage 3 event dispatch failed")
        finally:
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            self._stage3_worker_count = 0

    async def _supervise_loop(self):
        """Keep the selected session alive if a scan-cycle task exits unexpectedly."""
        while self._running:
            try:
                await self._loop()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error=f"Runtime supervisor recovered {type(exc).__name__}: {str(exc)[:200]}"
                logger.exception("Autonomous scanner loop exited unexpectedly; attempting recovery")
            if not self._running or self._paused or self._remaining_run_seconds() <= 0:
                break
            self._runtime_task_restart_count += 1
            logger.error("Autonomous scanner loop ended while session remained active; restarting loop (restart=%s)", self._runtime_task_restart_count)
            await asyncio.sleep(min(self._supervisor_restart_delay_seconds, self._remaining_run_seconds()))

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
        tasks=[self._task,self._stage_task,self._stage3_event_task,self._execution_worker_task]
        self._task=None; self._stage_task=None; self._stage3_event_task=None; self._execution_worker_task=None
        for task in tasks:
            if task and task is not asyncio.current_task():
                task.cancel()
                try: await task
                except asyncio.CancelledError: pass
        self._discard_pending_stage4("Operator stopped the session before this signal began execution")

    def _detect(self, detector, book, trades, *args):
        if detector is None: return None
        try: return detector.analyze(book,trades,*args)
        except (ValueError,TypeError,KeyError,OverflowError): return None

    async def _wait_for_order_books(self, symbols, timeout_seconds=5.0, scan_started_at_ms=None):
        """Wait for synchronized books that have advanced during this scan cycle."""
        requested = list(dict.fromkeys(str(s).upper() for s in symbols if s))
        deadline = time.monotonic() + max(0.0, float(timeout_seconds))
        ready = set()
        while True:
            for symbol in requested:
                if symbol in ready:
                    continue
                try:
                    book = self.market_data.get_book("binance", symbol) if self.market_data else None
                except Exception:
                    book = None
                received_ms = book.get("received_timestamp_ms") if isinstance(book, dict) else None
                same_cycle = scan_started_at_ms is None or (
                    isinstance(received_ms, (int, float)) and math.isfinite(float(received_ms))
                    and float(received_ms) >= float(scan_started_at_ms)
                )
                if isinstance(book, dict) and book.get("synchronized") is True and book.get("stale") is False and not book.get("integrity_error") and same_cycle:
                    ready.add(symbol)
            if len(ready) == len(requested) or time.monotonic() >= deadline:
                break
            await asyncio.sleep(0.1)
        return {"ready": sorted(ready), "waiting": sorted(set(requested) - ready)}

    def _capture_cycle_evidence(self, symbols, scan_id, scan_started_at_ms):
        """Freeze book and trade evidence once for a scan; reject pre-scan book snapshots."""
        captured_at_ms = int(time.time() * 1000)
        snapshots, rejected = {}, {}
        for raw_symbol in symbols:
            symbol = str(raw_symbol).upper()
            book = self.market_data.get_book("binance", symbol) if self.market_data else None
            if not isinstance(book, dict):
                rejected[symbol] = "BOOK_MISSING"
                continue
            received_ms = book.get("received_timestamp_ms")
            if book.get("synchronized") is not True or book.get("stale") is not False or book.get("integrity_error"):
                rejected[symbol] = "BOOK_NOT_SYNCHRONIZED_FRESH"
                continue
            if not isinstance(received_ms, (int, float)) or not math.isfinite(float(received_ms)):
                rejected[symbol] = "BOOK_TIMESTAMP_MISSING"
                continue
            if float(received_ms) < float(scan_started_at_ms):
                rejected[symbol] = "BOOK_FROM_PREVIOUS_SCAN_CYCLE"
                continue
            if float(received_ms) > captured_at_ms + 1000:
                rejected[symbol] = "BOOK_TIMESTAMP_IN_FUTURE"
                continue
            recent = self.market_data.get_recent_trades("binance", symbol, 500) if self.market_data else []
            trades = [
                t for t in recent if isinstance(t, dict)
                and isinstance(t.get("received_timestamp_ms"), (int, float))
                and math.isfinite(float(t["received_timestamp_ms"]))
                and float(scan_started_at_ms) <= float(t["received_timestamp_ms"]) <= captured_at_ms
            ]
            snapshots[symbol] = {
                "book": book, "trades": trades,
                "provenance": {
                    "scan_id": scan_id, "scan_started_at_ms": int(scan_started_at_ms),
                    "book_received_at_ms": int(received_ms), "book_update_id": book.get("sequence"),
                    "trade_window_start_ms": int(scan_started_at_ms),
                    "trade_window_end_ms": captured_at_ms, "trade_count": len(trades),
                    "captured_at_ms": captured_at_ms,
                },
            }
        return {"snapshots": snapshots, "rejected": rejected, "captured_at_ms": captured_at_ms}

    def _evaluate_symbol(self, market, broader_context, evidence_snapshot=None, demo_risk_snapshot=None):
        symbol = str(market.get("symbol", "")).upper()
        active_risk_engine = self.live_risk_engine if self._selected_execution_is_live() else self.risk_engine
        if not symbol or not self.market_data or not self.decision_engine or not active_risk_engine:
            return None
        cfg = self.config
        book = None
        trades = []
        exchange = None
        provenance = {}
        if isinstance(evidence_snapshot, dict):
            book = evidence_snapshot.get("book")
            trades = evidence_snapshot.get("trades", [])
            provenance = evidence_snapshot.get("provenance", {})
            if (not isinstance(book, dict) or book.get("synchronized") is not True
                or book.get("stale") is not False or book.get("integrity_error")
                or not provenance.get("scan_id")):
                return None
            exchange = "binance"
        else:
            # Direct diagnostic/test invocation only. The autonomous scan loop always
            # supplies a frozen, scan-scoped evidence snapshot.
            candidate = self.market_data.get_book("binance", symbol)
            if candidate and candidate.get("synchronized") and not candidate.get("stale") and not candidate.get("integrity_error"):
                book = candidate
                exchange = "binance"
                trades = self.market_data.get_recent_trades("binance", symbol, 500)
        depth_usd=None
        if isinstance(book,dict):
            try:
                depth_usd=sum(float(level[0])*float(level[1]) for level in (book.get("bids",[])[:10]+book.get("asks",[])[:10]))
            except (TypeError,ValueError,IndexError,OverflowError):
                depth_usd=None
        market_data={"spread_pct":market.get("spread_pct"),"quote_volume_24h":market.get("quote_volume_24h"),
            "liquidity_usd":depth_usd,"range_24h_pct":market.get("range_24h_pct"),"price_change_24h_pct":market.get("price_change_24h_pct"),
            "candles_1m":market.get("candles_1m"),"volume_acceleration_ratio_5m":market.get("volume_acceleration_ratio_5m")}
        inputs={"market":market_data,"broader_context":broader_context}
        enabled=cfg.get("strategy_enabled",{})
        if book:
            if enabled.get("order_book_imbalance",True):
                try:
                    inputs["imbalance"] = self.imbalance.analyze(book, 20) if self.imbalance else None
                except (ValueError, TypeError, KeyError, OverflowError):
                    inputs["imbalance"] = None
            if enabled.get("absorption",True):
                inputs["absorption"]=self._detect(self.absorption,book,trades,15)
                # Keep one low-volume live diagnostic for the broader-market anchor.
                # This records aggregate evidence only (never raw account/order data)
                # so Demo feed scoring can be verified from service logs.
                if symbol == self.broader_symbol and isinstance(inputs["absorption"],dict):
                    absorption=inputs["absorption"]
                    metrics=absorption.get("metrics",{})
                    logger.info(
                        "L2_ABSORPTION_LIVE symbol=%s score_available=%s reason=%s progress_source=%s "
                        "classification=%s trades=%s buy_qty=%s sell_qty=%s buy_score=%s sell_score=%s",
                        symbol, absorption.get("score_available"), absorption.get("score_reason"),
                        absorption.get("progress_source"), absorption.get("classification"),
                        absorption.get("trade_count"), metrics.get("aggressive_buy_quantity"),
                        metrics.get("aggressive_sell_quantity"), metrics.get("buy_absorption_score"),
                        metrics.get("sell_absorption_score"),
                    )
                elif symbol == self.broader_symbol:
                    logger.warning("L2_ABSORPTION_LIVE symbol=%s result_unavailable detector_result=None trades_buffered=%s",
                                   symbol,len(trades))
            if enabled.get("liquidity_zones",True):
                zone_result=self._detect(self.zones,book,trades,300)
                inputs["zones"]=zone_result
                if symbol == self.broader_symbol:
                    zone_list=zone_result.get("zones",[]) if isinstance(zone_result,dict) else []
                    states=[str(z.get("interaction_state","UNKNOWN")) for z in zone_list if isinstance(z,dict)]
                    breakout_count=sum(1 for state in states if state in ("BREAKOUT_UP","BREAKOUT_DOWN"))
                    nearest_state=states[0] if states else "NO_ZONE"
                    logger.info(
                        "L3_LIQUIDITY_BREAKOUT_LIVE symbol=%s detector_available=%s zones=%s "
                        "nearest_state=%s breakout_candidates=%s states=%s buffered_trades=%s "
                        "book_age_seconds=%s synchronized=%s",
                        symbol,isinstance(zone_result,dict),len(zone_list),nearest_state,
                        breakout_count,",".join(states[:8]),len(trades),
                        book.get("age_seconds"),book.get("synchronized"),
                    )
            else:
                inputs["zones"]=None
            if enabled.get("trade_flow_momentum",True):
                inputs["trade_flow"]=self._detect(self.trade_flow,book,trades,15)
        cfg=self.config
        if isinstance(demo_risk_snapshot, dict):
            try:
                equity=float(demo_risk_snapshot["account_equity"])
                risk_basis=float(demo_risk_snapshot.get("risk_limit_basis_equity",equity))
                risk=active_risk_engine.evaluate_runtime_gate(
                    account_equity=equity,
                    closed_trades=demo_risk_snapshot.get("closed_trades",[]),
                    orders=demo_risk_snapshot.get("orders",[]),
                    positions=demo_risk_snapshot.get("positions",{}),
                    symbol=symbol,config=cfg,synchronized_book=bool(book),
                    # This is the scanner's portfolio-eligibility check, before
                    # a candidate has an execution quote, stop, or sized quantity.
                    # Do not substitute the full per-trade allowance here: the
                    # protected execution coordinator calculates the candidate's
                    # actual stop risk/notional and applies the aggregate limits
                    # again before reservation and submission.
                    proposed_trade_risk_cash=0.0,
                    proposed_notional=0.0,
                    proposed_leverage=1.0,
                    risk_limit_basis_equity=risk_basis,
                    fee_rate=float(demo_risk_snapshot.get("fee_rate",0.0004)),
                )
                risk["mode"]="BINANCE_FUTURES_LIVE" if self._selected_execution_is_live() else "BINANCE_FUTURES_DEMO_ONLY"
            except Exception as exc:
                risk={"allowed":False,"blockers":[("BINANCE_LIVE_RISK_SNAPSHOT_INVALID" if self._selected_execution_is_live() else "BINANCE_DEMO_RISK_SNAPSHOT_INVALID"),type(exc).__name__],
                    "gate_status":"BLOCK","mode":"BINANCE_FUTURES_LIVE" if self._selected_execution_is_live() else "BINANCE_FUTURES_DEMO_ONLY"}
        elif evidence_snapshot is not None:
            # The autonomous path must never substitute the paper simulator's
            # balance/positions when the authenticated Demo account is unavailable.
            risk={"allowed":False,"blockers":[("BINANCE_LIVE_ACCOUNT_RISK_SNAPSHOT_UNAVAILABLE" if self._selected_execution_is_live() else "BINANCE_DEMO_ACCOUNT_RISK_SNAPSHOT_UNAVAILABLE")],
                "gate_status":"BLOCK","mode":"BINANCE_FUTURES_LIVE" if self._selected_execution_is_live() else "BINANCE_FUTURES_DEMO_ONLY"}
        else:
            if self._selected_execution_is_live():
                risk={"allowed":False,"blockers":["BINANCE_LIVE_ACCOUNT_RISK_SNAPSHOT_UNAVAILABLE"],
                    "gate_status":"BLOCK","mode":"BINANCE_FUTURES_LIVE"}
            else:
                # Direct Demo unit/diagnostic invocation only; production scan cycles pass
                # an authenticated Demo account risk snapshot.
                account=self.paper_engine.account()
                equity=float(account.get("equity",0))
                risk_basis=float(account.get("initial_equity",equity))
                risk=self.risk_engine.evaluate_runtime_gate(
                    account_equity=equity,closed_trades=self.paper_engine.closed_trades,
                    orders=self.paper_engine.orders,positions=self.paper_engine.positions,
                    symbol=symbol,config=cfg,synchronized_book=bool(book),
                    proposed_trade_risk_cash=0.0,proposed_notional=0.0,proposed_leverage=1.0,
                    risk_limit_basis_equity=risk_basis,fee_rate=self.paper_engine.fee_rate)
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
        candidate_market={**market,"book_update_id":book.get("sequence") if isinstance(book,dict) else None}
        if provenance:
            candidate_market.update({
                "scan_id":provenance.get("scan_id"),
                "book_received_at_ms":provenance.get("book_received_at_ms"),
                "trade_window_start_ms":provenance.get("trade_window_start_ms"),
                "trade_window_end_ms":provenance.get("trade_window_end_ms"),
            })
            result["market_evidence"]=dict(provenance)
        result["signal_to_trade"]=self.signal_to_trade_engine.build_candidate(
            result,candidate_market,exchange=exchange,
            book_synchronized=bool(book and book.get("synchronized") is True and not book.get("integrity_error")),
            book_stale=bool(not book or book.get("stale") is True),
        )
        # Binance Futures Demo is the only autonomous execution mode.
        # Controlled paper-session gating and simulated paper order submission
        # are intentionally excluded from this runtime.
        result["demo_execution"]={"status":"NOT_ATTEMPTED","reason":"Awaiting Demo candidate qualification"}
        result["evaluated_at"] = time.time()
        return result

    async def _persist_decision(self, result):
        symbol=result.get("symbol","")
        evidence = result.get("market_evidence") if isinstance(result.get("market_evidence"), dict) else {}
        scan_id = evidence.get("scan_id")
        signature=(scan_id,result.get("decision"),result.get("side"),result.get("demo_execution",{}).get("status"))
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
                layers=result.get("layers",{}),rationale={"reasons":result.get("reasons",[]),"demo_execution":result.get("demo_execution",{})},
                market_context={"exchange":result.get("exchange"),"price":result.get("price"),
                    "mode":"BINANCE_FUTURES_DEMO_ONLY","scan_id":scan_id,
                    "market_evidence":evidence})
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
                        confidence=result.get("consensus_ratio"),status="demo_executed" if result.get("demo_execution",{}).get("status")=="PROTECTED_DEMO_POSITION" else "candidate",
                        data={"score":result.get("score"),"layer_results":result.get("layers"),
                            "market_evidence":evidence,"mode":"BINANCE_FUTURES_DEMO_ONLY","demo_only":True},decision_log_id=decision_id)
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

    async def _drain_persistence_queue(self):
        """Persist the newest per-symbol decision snapshots without blocking scans."""
        semaphore = asyncio.Semaphore(5)

        async def persist_one(result):
            async with semaphore:
                await self._persist_decision(result)

        while self._pending_persistence_by_symbol:
            batch = list(self._pending_persistence_by_symbol.values())
            self._pending_persistence_by_symbol.clear()
            await asyncio.gather(*(persist_one(result) for result in batch), return_exceptions=True)

    def _queue_decision_persistence(self, decisions):
        """Coalesce repeated updates by symbol and run bounded background writes."""
        if not self.repository:
            return
        for result in decisions:
            symbol = str(result.get("symbol", "")).upper()
            evidence = result.get("market_evidence") if isinstance(result.get("market_evidence"), dict) else {}
            scan_id = str(evidence.get("scan_id") or "unscoped")
            if symbol:
                # Preserve each scan's audit record instead of coalescing distinct
                # scan cycles into one latest-per-symbol write.
                self._pending_persistence_by_symbol[f"{symbol}:{scan_id}"] = result
        if self._pending_persistence_by_symbol and (
            self._persistence_task is None or self._persistence_task.done()
        ):
            self._persistence_task = asyncio.create_task(self._drain_persistence_queue())

    def _select_order_book_feed_symbols(self, qualified_markets):
        """Return every unique qualified USDT symbol without a top-N cap."""
        symbols = []
        seen = set()
        for market in qualified_markets:
            symbol = str(market.get("symbol", "")).upper().strip()
            if symbol and symbol.isalnum() and symbol.endswith("USDT") and symbol not in seen:
                seen.add(symbol)
                symbols.append(symbol)
        return symbols

    async def _loop(self):
        while self._running:
            cycle_started = time.monotonic()
            self._scan_started_at = time.time()
            if self._finish_if_expired():
                break
            if not self._paused:
                scan_wall_started_at = time.time()
                scan_started_monotonic = time.monotonic()
                self._scan_progress = {
                    "scan_id": None,
                    "status": "SCANNING",
                    "stage": "MARKET_SCAN",
                    "started_at": scan_wall_started_at,
                    "started_at_ms": int(scan_wall_started_at * 1000),
                    "completed_symbols": 0,
                    "total_symbols": 0,
                    "buy": 0,
                    "sell": 0,
                    "hold": 0,
                    "reject": 0,
                    "last_symbol": None,
                }
                self._decisions = []
                self._scan_duration_seconds = None
                try:
                    if hasattr(self.scanner,"min_quote_volume_usdt"):
                        self.scanner.min_quote_volume_usdt=max(0.0,float(self.config.get("min_24h_volume_usd",1_000_000)))
                    if self._stage2_snapshot is None:
                        await asyncio.sleep(0.25)
                        continue
                    scan = dict(self._stage2_snapshot)
                    scan["scanned_at_ms"] = int((self._stage2_last_success_at or time.time()) * 1000)
                    scan_id = uuid.uuid4().hex
                    scan_started_at_ms = int(self._scan_started_at * 1000)
                    market_snapshot_at_ms = int(time.time() * 1000)
                    markets=scan.get("markets",[]); watch=set(self.watchlist)
                    if isinstance(self._scan_progress, dict):
                        self._scan_progress.update({
                            "scan_id": scan_id,
                            "stage": "ORDER_BOOK_SYNC",
                            "total_symbols": len(markets),
                            "scanner_symbols": int(scan.get("total_symbols_scanned", len(markets)) or 0),
                        })
                    watched=[m for m in markets if m.get("symbol") in watch]
                    min_score=float(self.config.get("min_opportunity_score",70))
                    filtered=[m for m in markets if float(m.get("suitability_score",0))>=min_score]
                    # Subscribe every qualified scanner symbol. The feeder has no
                    # implicit symbol ceiling; order-entry gates still require a fresh,
                    # synchronized book for each candidate.
                    feed_symbols=self._select_order_book_feed_symbols(filtered)
                    if self.feeder:
                        now_monotonic=time.monotonic()
                        if self._feed_subscription_refresh_due(feed_symbols, now_monotonic):
                            await self.feeder.set_symbols(feed_symbols)
                            self._feed_subscription_symbols=tuple(sorted(set(feed_symbols)))
                            self._last_feed_subscription_refresh_monotonic=now_monotonic
                    # Subscribing a stream is not the same as having a usable book.
                    # Wait briefly for sequence synchronization before evaluating
                    # directional layers; never score a symbol from an unready book.
                    feed_readiness = await self._wait_for_order_books(feed_symbols, timeout_seconds=5.0, scan_started_at_ms=market_snapshot_at_ms)
                    cycle_evidence = self._capture_cycle_evidence(feed_readiness["ready"], scan_id, market_snapshot_at_ms)
                    ready_symbols = set(cycle_evidence["snapshots"])
                    demo_risk_snapshot = None
                    demo_risk_snapshot_status = "NOT_CONFIGURED"
                    account_provider = self._selected_account_provider()
                    if account_provider is not None:
                        try:
                            demo_risk_snapshot = await account_provider()
                            demo_risk_snapshot_status = "CONNECTED"
                        except Exception as demo_account_exc:
                            demo_risk_snapshot_status = f"UNAVAILABLE_FAIL_CLOSED:{type(demo_account_exc).__name__}"
                            safe_detail=str(demo_account_exc).replace("\n"," ")[:240]
                            self._last_error=f"Binance Demo account/risk snapshot: {type(demo_account_exc).__name__}: {safe_detail}"
                            logger.warning(
                                "Binance Demo risk snapshot unavailable; entry gate remains fail-closed: exception_type=%s detail=%s",
                                type(demo_account_exc).__name__, safe_detail,
                            )
                    # L8 context uses scanner breadth from the full eligible contract universe,
                    # not the post-filter shortlist (which would introduce selection bias).
                    breadth=scan.get("market_breadth") if isinstance(scan,dict) else None
                    scan_timestamp_ms=scan.get("scanned_at_ms") if isinstance(scan,dict) else None
                    breadth_age_seconds=max(0.0,(time.time()*1000-float(scan_timestamp_ms))/1000) if isinstance(scan_timestamp_ms,(int,float)) and math.isfinite(float(scan_timestamp_ms)) else None
                    broader={**breadth,"age_seconds":breadth_age_seconds,"scan_id":scan_id,
                        "source":"binance_demo_usdt_perpetual_market_breadth"} if isinstance(breadth,dict) and breadth.get("btc_change_pct") is not None and breadth.get("coverage_count",0)>0 else None
                    decision_rows=[]
                    if isinstance(self._scan_progress, dict):
                        self._scan_progress.update({
                            "stage": "NINE_LAYER_EVALUATION",
                            "ready_symbols": len(ready_symbols),
                            "total_symbols": len(filtered),
                        })
                    for market in filtered:
                        if str(market.get("symbol", "")).upper() not in ready_symbols:
                            continue
                        symbol = str(market.get("symbol", "")).upper()
                        evidence_snapshot = cycle_evidence["snapshots"].get(symbol)
                        lock = self._stage3_symbol_locks.setdefault(symbol, asyncio.Lock())
                        async with lock:
                            current_sequence = evidence_snapshot.get("provenance", {}).get("book_update_id") if isinstance(evidence_snapshot, dict) else None
                            if self._stage3_last_evaluated_update_by_symbol.get(symbol) == current_sequence:
                                continue
                            result=self._evaluate_symbol(
                                market,broader,evidence_snapshot,
                                demo_risk_snapshot=demo_risk_snapshot,
                            )
                            if result:
                                self._stage3_last_evaluated_update_by_symbol[symbol] = current_sequence
                        if result:
                            # Publish the decision as soon as nine-layer evaluation
                            # finishes; execution is a separate, potentially slower stage.
                            result["demo_execution"]={"status":"PENDING","reason":"Demo execution evaluation in progress"}
                            decision_rows.append(result)
                            self._last_decisions_by_symbol[result["symbol"]]=result
                            self._decisions=list(decision_rows)
                            if isinstance(self._scan_progress, dict):
                                self._scan_progress.update({
                                    "scan_id": scan_id,
                                    "completed_symbols": len(decision_rows),
                                    "last_symbol": result.get("symbol"),
                                    "buy": sum(1 for row in decision_rows if row.get("decision") == "BUY"),
                                    "sell": sum(1 for row in decision_rows if row.get("decision") == "SELL"),
                                    "hold": sum(1 for row in decision_rows if row.get("decision") == "HOLD"),
                                    "reject": sum(1 for row in decision_rows if row.get("decision") == "REJECT"),
                                    "elapsed_seconds": round(max(0.0, time.monotonic() - scan_started_monotonic), 3),
                                })
                            candidate=(result.get("signal_to_trade") or {}).get("candidate")
                            selected_live = self._selected_execution_is_live()
                            selected_callback = self._selected_execution_callback()
                            selected_enabled = self.config.get("live_auto_execution_enabled") is True if selected_live else self.config.get("demo_auto_execution_enabled") is True
                            live_ready = (not selected_live) or self._automatic_live_execution_readiness().get("enabled") is True
                            if (selected_callback and selected_enabled and live_ready
                                and isinstance(candidate,dict) and candidate.get("status") == "ELIGIBLE_DEMO_CANDIDATE"):
                                self._enqueue_stage4_execution(candidate, result)
                            else:
                                result["live_execution" if selected_live else "demo_execution"]={"status":"NOT_ATTEMPTED","reason":"Selected environment auto-execution is not fully enabled or candidate is not eligible"}
                            # Stage 3 publishes immediately; Stage 4 updates this row asynchronously.
                            self._decisions=list(decision_rows)
                    self._decisions=list(decision_rows)
                    # Publish scan freshness as soon as market evaluation completes;
                    # slow Supabase audit writes must not make the UI look frozen.
                    self._last_scan_time=time.time()
                    self._last_scan_duration_seconds=round(max(0.0, time.monotonic() - scan_started_monotonic), 3)
                    self._scan_duration_seconds=self._last_scan_duration_seconds
                    self._scan_count+=1
                    self._last_error=None
                    # Database audit writes are coalesced and bounded in a
                    # background worker. Slow persistence must not hold the
                    # market scanner's next 30-second cycle hostage.
                    self._queue_decision_persistence(decision_rows)
                    self._last_scan={"scan_id":scan_id,"scan_started_at_ms":scan_started_at_ms,"market_snapshot_at_ms":market_snapshot_at_ms,
                        "scan_duration_seconds":self._last_scan_duration_seconds,
                        "scan_completed_at_ms":int(self._last_scan_time * 1000),
                        "demo_risk_snapshot_status":demo_risk_snapshot_status,
                        "evidence_captured_at_ms":cycle_evidence["captured_at_ms"],"evidence_rejected":cycle_evidence["rejected"],
                        "scanned":scan.get("total_symbols_scanned",0),"universe_size":scan.get("total_symbols_scanned",len(markets)),
                         "scan_attempted":len(feed_readiness.get("ready",[])),"scan_completed":len(decision_rows),
                         "scan_failed":max(0,len(feed_readiness.get("ready",[]))-len(decision_rows)),
                         "scan_remaining":len(feed_readiness.get("waiting",[])),
                         "candidate_count":scan.get("candidate_count",0),
                        "shortlist_count":len(filtered),
                        "order_book_readiness":{"requested":len(feed_symbols),"ready":len(feed_readiness["ready"]),
                            "waiting":len(feed_readiness["waiting"]),"waiting_symbols":feed_readiness["waiting"][:30]},
                        "watchlist_candidates":[{"symbol":m.get("symbol"),"score":m.get("suitability_score"),"price":m.get("last_price")} for m in watched],
                        "top_candidates":[{"symbol":m.get("symbol"),"score":m.get("suitability_score"),"price":m.get("last_price")} for m in filtered[:10]],
                        "entry_status":"Nine-layer Demo candidates are routed only through the guarded Binance Futures Demo coordinator; server-side feature flag, PostgreSQL risk ledger and persistent kill switch remain mandatory",
                        "decision_summary":{"evaluated":len(decision_rows),"buy":sum(x["decision"]=="BUY" for x in decision_rows),"sell":sum(x["decision"]=="SELL" for x in decision_rows),"hold":sum(x["decision"]=="HOLD" for x in decision_rows),"reject":sum(x["decision"]=="REJECT" for x in decision_rows)}}
                    ds=self._last_scan["decision_summary"]
                    qualified=[d for d in decision_rows if ((d.get("signal_to_trade") or {}).get("candidate") or {}).get("status")=="ELIGIBLE_DEMO_CANDIDATE"]
                    statuses=[str((d.get("demo_execution") or {}).get("status","NOT_ATTEMPTED")).upper() for d in decision_rows]
                    risk_layers=[(d.get("layers") or {}).get("risk_execution") or {} for d in decision_rows]
                    blocked=sum(1 for layer in risk_layers if str((layer.get("data") or {}).get("gate_status","")).upper()=="BLOCK")
                    queued=sum(1 for status in statuses if status in {"PENDING","ALREADY_QUEUED_OR_IN_PROGRESS"})
                    not_submitted=sum(1 for status in statuses if status in {
                        "NOT_ATTEMPTED","COOLDOWN","DEFERRED","CANCELLED_NOT_SUBMITTED"
                    })
                    handoff_blocked=sum(1 for status in statuses if status in {
                        "BLOCKED","HALTED","REJECTED","ERROR","INTERRUPTED_UNKNOWN"
                    })
                    scan_at=datetime.fromtimestamp(self._last_scan_time,timezone.utc).isoformat()
                    scanned=int(scan.get("total_symbols_scanned",len(markets)) or 0)
                    self._last_scan["funnel"]={
                        "market_scanner":{"symbols_scanned":scanned,"scan_candidates":int(scan.get("candidate_count",0) or 0)},
                        "scanner_filter":{"passed":int(scan.get("candidate_count",0) or 0),"shortlisted":int(scan.get("selected_count",len(markets)) or 0),"not_shortlisted":max(0,scanned-int(scan.get("candidate_count",0) or 0)),"suitability_passed":len(filtered)},
                        "nine_layer":{"evaluated":len(decision_rows),"buy":ds["buy"],"sell":ds["sell"],"hold":ds["hold"],"reject":ds["reject"]},
                        "opportunity":{"qualified":len(qualified),"not_qualified":max(0,len(decision_rows)-len(qualified))},
                        "risk_gate":{"blocked":blocked,"not_blocked":max(0,len(qualified)-blocked)},
                        "demo_execution_handoff":{
                            "queued_or_in_progress":queued,
                            "not_submitted_or_deferred":not_submitted,
                            "blocked_or_failed_before_confirmed_fill":handoff_blocked,
                            "exchange_order_attempts":"REQUIRES_STAGE4_EXECUTION_AUDIT",
                            "confirmed_fills":"REQUIRES_EXCHANGE_FILL_RECONCILIATION",
                            "closed_trade_outcomes":"SEE_DEMO_TRADE_PERFORMANCE_FROM_POSTGRES_LEDGER"
                        }}
                    self._last_scan["scan_count"]=self._scan_count
                    self._last_scan["last_scan_at"]=scan_at
                    self._last_scan["persistence_status"]="PERSISTED" if self.repository else "NOT_CONFIGURED"
                    if self.repository:
                        ok=await self.repository.save_monitoring_snapshot(self._last_scan,self._scan_count,scan_at)
                        if not ok:
                            self._last_scan["persistence_status"]="ERROR"
                    if isinstance(self._scan_progress, dict):
                        self._scan_progress.update({
                            "status": "COMPLETED",
                            "stage": "COMPLETE",
                            "completed_at": self._last_scan_time,
                            "completed_at_ms": int(self._last_scan_time * 1000),
                            "duration_seconds": self._last_scan_duration_seconds,
                            "completed_symbols": len(decision_rows),
                            "total_symbols": len(filtered),
                            "elapsed_seconds": self._last_scan_duration_seconds,
                        })
                except Exception as exc:
                    self._last_error=f"{type(exc).__name__}: {str(exc)[:250]}"
                    if isinstance(self._scan_progress, dict):
                        self._scan_progress.update({
                            "status": "ERROR",
                            "stage": self._scan_progress.get("stage", "UNKNOWN"),
                            "error": self._last_error,
                            "elapsed_seconds": round(max(0.0, time.monotonic() - scan_started_monotonic), 3),
                        })
            if self._finish_if_expired():
                break
            interval=max(5,int(self.config.get("scanner_interval_seconds",30)))
            remaining=self._remaining_run_seconds()
            elapsed=max(0.0,time.monotonic()-cycle_started)
            delay=max(1.0,interval-elapsed)
            await asyncio.sleep(min(delay,remaining) if self._running and not self._paused else delay)