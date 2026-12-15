"""Operator-controlled nine-layer runtime for Binance Futures Demo execution."""
from __future__ import annotations
import asyncio, time, logging, math, uuid, copy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any
from app.services.signal_to_trade import SignalToTradeEngine
from app.services.momentum_survival import MomentumSurvivalEngine

logger = logging.getLogger(__name__)

class AutonomousPaperRuntime:
    def __init__(self, scanner, paper_engine, config:dict[str,Any], watchlist:list[str],
                 market_data=None, imbalance=None, absorption=None, zones=None, trade_flow=None,
                 feeder=None, risk_engine=None, decision_engine=None, repository=None, validation_session=None, broader_symbol="BTCUSDT", signal_to_trade_engine=None, demo_execution_callback=None, demo_account_provider=None):
        self.scanner=scanner; self.paper_engine=paper_engine
        self.market_data=market_data; self.feeder=feeder; self.imbalance=imbalance; self.absorption=absorption
        self.zones=zones; self.trade_flow=trade_flow; self.risk_engine=risk_engine
        self.decision_engine=decision_engine; self.repository=repository; self.validation_session=validation_session
        self.signal_to_trade_engine=signal_to_trade_engine or SignalToTradeEngine(config)
        # Independent read-only predictor. It runs beside Stage 3 and remains shadow-only.
        self.momentum_survival_engine=MomentumSurvivalEngine()
        self._momentum_queue=asyncio.Queue(maxsize=256)
        self._momentum_queue_dropped_by_kind={"observe":0,"predict":0,"candidate":0,"stage4_outcome":0,"unknown":0}
        # Research inference uses its own single-thread executor rather than
        # consuming the event loop's shared default executor.
        self._momentum_executor=ThreadPoolExecutor(max_workers=1, thread_name_prefix="momentum-survival")
        self._momentum_executor_closed=False
        self._momentum_worker_task=None
        self._momentum_outcome_queue=asyncio.Queue(maxsize=512)
        self._momentum_outcome_task=None
        self._momentum_outcome_dropped=0
        self._momentum_outcome_persisted=0
        self._momentum_outcome_failures=0
        self._momentum_queue_dropped=0
        self._momentum_loaded_symbols=set()
        self._momentum_pool_loaded=False
        self._momentum_persisted_origins=0
        self._momentum_persisted_labels=0
        self._momentum_persistence_failures=0
        self._momentum_loaded_samples=0
        self.demo_execution_callback=demo_execution_callback
        self.demo_account_provider=demo_account_provider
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
        self._stage4_worker_limit=10
        self._execution_worker_tasks=[]
        self._execution_worker_task=None
        self._stage4_worker_runtime={}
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
        self._stage2_interval_seconds = 3 * 60  # five market filters refresh every three minutes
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
        self._stage3_batch_interval_seconds = 5
        self._stage3_batch_count = 0
        self._stage3_epoch_id = uuid.uuid4().hex
        self._stage3_unique_evaluated_symbols = set()
        self._stage3_batch_evaluation_count = 0
        self._stage3_last_batch_cutoff_ms = None
        self._stage3_pending_symbols = set()
        self._stage3_stale_symbols = set()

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

    def _stage4_worker_snapshot(self):
        """Return durable, read-only worker-pool telemetry for the latest scan snapshot."""
        active_tasks = sum(1 for task in self._execution_worker_tasks if not task.done())
        busy_workers = sum(1 for state in self._stage4_worker_runtime.values() if state.get("state") == "BUSY")
        idle_workers = sum(1 for state in self._stage4_worker_runtime.values() if state.get("state") == "IDLE")
        return {
            "configured_workers": self._stage4_worker_limit,
            "active_worker_tasks": active_tasks,
            "busy_workers": busy_workers,
            "idle_workers": idle_workers,
            "queue_depth": self._execution_queue.qsize(),
            "queue_capacity": self._execution_queue.maxsize,
            "workers": {str(worker_id + 1): dict(state)
                        for worker_id, state in self._stage4_worker_runtime.items()},
            "observed_at_ms": int(time.time() * 1000),
        }

    def status(self):
        # Reuse one durable snapshot within this response. Never share this
        # snapshot across requests or entry attempts; risk gates stay fresh.
        ledger_status = self._demo_risk_status() if getattr(self, "demo_risk_ledger", None) else {
            "active": True, "reason": "DEMO_RISK_LEDGER_UNAVAILABLE", "verified": False
        }
        execution_readiness=self._automatic_demo_execution_readiness(ledger_status)
        closed_trades = []
        rolling_closed_trades = []
        performance_query_status = "UNAVAILABLE"
        rolling_performance_query_status = "UNAVAILABLE"
        ledger = getattr(self, "demo_risk_ledger", None)
        if ledger is not None and hasattr(ledger, "closed_trades_today"):
            try:
                closed_trades = ledger.closed_trades_today()
                performance_query_status = "AVAILABLE"
            except Exception as exc:
                logger.warning("Demo closed-trade performance query unavailable: %s", type(exc).__name__)
        if ledger is not None and hasattr(ledger, "closed_trades_last_24h"):
            try:
                rolling_closed_trades = ledger.closed_trades_last_24h()
                rolling_performance_query_status = "AVAILABLE"
            except Exception as exc:
                logger.warning("Demo rolling 24-hour performance query unavailable: %s", type(exc).__name__)
        rolling_pnls = []
        for trade in rolling_closed_trades if isinstance(rolling_closed_trades, list) else []:
            try:
                pnl = float(trade.get("net_pnl"))
                if math.isfinite(pnl):
                    rolling_pnls.append(pnl)
            except (AttributeError, TypeError, ValueError, OverflowError):
                continue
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
            "last_24h_query_status": rolling_performance_query_status,
            "last_24h_closed_trades": len(rolling_pnls),
            "last_24h_realized_net_pnl": round(sum(rolling_pnls), 8) if rolling_performance_query_status == "AVAILABLE" else None,
            "last_24h_period": "ROLLING_24_HOURS",
        }
        return {"connected":True,"state":"RUNNING" if self._running and not self._paused else "PAUSED" if self._running else "STOPPED",
            "mode":"BINANCE_FUTURES_DEMO_ONLY","automatic_exchange_order_execution":execution_readiness["enabled"],
            "automatic_demo_execution_blockers":execution_readiness["blockers"],
            "demo_auto_execution_requested":bool(self.config.get("demo_auto_execution_enabled",False) and self.config.get("entry_mode")=="AUTONOMOUS_DEMO"),"demo_execution_callback_configured":self.demo_execution_callback is not None,"scan_count":self._scan_count,
            "last_scan_time":self._last_scan_time,
            "last_scan_started_at":self._scan_started_at,
            "last_scan_age_seconds":max(0.0,time.time()-self._last_scan_time) if self._last_scan_time else None,
            "scan_progress":dict(self._scan_progress) if isinstance(self._scan_progress,dict) else None,
            "scan_duration_seconds":self._scan_duration_seconds,
            "last_scan_duration_seconds":self._last_scan_duration_seconds,
            "scanner_interval_seconds": self._stage3_batch_interval_seconds,
            "pipeline": {
                "stage1_universe": {"interval_seconds": self._stage1_interval_seconds,
                    "count": int((self._stage1_universe or {}).get("count", 0)),
                    "last_success_at": self._stage1_last_success_at,
                    "next_scan_at": (time.time() + max(0.0, self._stage1_next_due_monotonic - time.monotonic())) if self._stage1_last_success_at else None,
                    "duration_seconds": self._stage1_last_duration_seconds, "error": self._stage1_error},
                "stage2_eligibility": {"interval_seconds": self._stage2_interval_seconds,
                    "count": len((self._stage2_snapshot or {}).get("markets", [])),
                    "universe_count": int((self._stage2_snapshot or {}).get("universe_count", 0)),
                    "refresh_mode": "STAGE2_MARKET_FILTERS_EVERY_180_SECONDS",
                    "last_success_at": self._stage2_last_success_at,
                    "next_scan_at": (time.time() + max(0.0, self._stage2_next_due_monotonic - time.monotonic())) if self._stage2_last_success_at and self._stage2_next_due_monotonic is not None else None,
                    "duration_seconds": self._stage2_last_duration_seconds, "error": self._stage2_error},
                "stage3_decision_interval_seconds": self._stage3_batch_interval_seconds,
                "stage3_batch_interval_seconds": self._stage3_batch_interval_seconds,
                "stage3_trigger_mode": "TIMESTAMP_ALIGNED_5S_BATCHES_WITH_CONTINUOUS_WEBSOCKET_FEEDS",
                "stage3_batch_count": self._stage3_batch_count,
                "stage3_batch_evaluations": self._stage3_batch_evaluation_count,
                "stage3_unique_symbols_evaluated": len(self._stage3_unique_evaluated_symbols),
                "stage3_coverage_percent": round(100 * len(self._stage3_unique_evaluated_symbols) / max(1, len((self._stage2_snapshot or {}).get("markets", []))), 2),
                "stage3_pending_symbols": len(self._stage3_pending_symbols),
                "stage3_stale_symbols": len(self._stage3_stale_symbols),
                "stage3_events_observed": self._stage3_evaluated_event_count,
                "stage3_last_event_at": self._stage3_last_event_at,
                "stage4_execution": "IMMEDIATE_EVENT_HANDOFF",
            },
            "last_error":self._last_error,
            "last_scan_summary":self._last_scan,"watchlist_count":len(self.watchlist),
            "decision_engine":"nine_layer_decision_engine" if self.decision_engine else "NOT_CONFIGURED","signal_to_trade_engine":self.signal_to_trade_engine.status(),"momentum_survival_engine":{**self.momentum_survival_engine.status(),"queue_depth":self._momentum_queue.qsize(),"queue_capacity":self._momentum_queue.maxsize,"queue_dropped":self._momentum_queue_dropped,"queue_dropped_by_kind":dict(self._momentum_queue_dropped_by_kind),"load_shed":self._momentum_queue.qsize() >= int(self._momentum_queue.maxsize * 0.75),"compute_executor":"DEDICATED_SINGLE_THREAD","compute_workers":1,"persisted_origins":self._momentum_persisted_origins,"persisted_labels":self._momentum_persisted_labels,"persistence_failures":self._momentum_persistence_failures,"loaded_samples":self._momentum_loaded_samples,"loaded_symbols":len(self._momentum_loaded_symbols),"pooled_history_loaded":self._momentum_pool_loaded,"durable_store":"REPOSITORY_ATTACHED_SCHEMA_UNVERIFIED" if self.repository else "NOT_CONFIGURED","worker_running":bool(self._momentum_worker_task and not self._momentum_worker_task.done()),"outcome_queue_depth":self._momentum_outcome_queue.qsize(),"outcome_queue_capacity":self._momentum_outcome_queue.maxsize,"outcome_persisted":self._momentum_outcome_persisted,"outcome_failures":self._momentum_outcome_failures,"outcome_dropped":self._momentum_outcome_dropped,"outcome_worker_running":bool(self._momentum_outcome_task and not self._momentum_outcome_task.done())},"risk_engine":"risk_management_engine" if self.risk_engine else "NOT_CONFIGURED",
            "decision_count":len(self._decisions),"recent_decisions":self._decisions,
            "demo_account_risk_provider_configured":self.demo_account_provider is not None,
            "persistence_pending_count":len(self._pending_persistence_by_symbol),
            "stage4_queue_depth":self._execution_queue.qsize(),
            "stage4_queue_capacity":100,
            "stage4_worker_count":self._stage4_worker_limit,
            "stage4_active_worker_count":sum(1 for task in self._execution_worker_tasks if not task.done()),
            "stage4_busy_worker_count":sum(1 for state in self._stage4_worker_runtime.values() if state.get("state")=="BUSY"),
            "stage4_idle_worker_count":sum(1 for state in self._stage4_worker_runtime.values() if state.get("state")=="IDLE"),
            "stage4_workers":{str(worker_id + 1):dict(state) for worker_id,state in self._stage4_worker_runtime.items()},
            "stage4_worker_snapshot":self._stage4_worker_snapshot(),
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
            "guardrails":["Binance Futures Demo only; no live endpoint path","Server-side Demo flag and persistent PostgreSQL kill switch required","Durable risk reservation and confirmed SL/TP required","Critical unavailable layers block entry","Duplicate symbol entries refused","Centralized risk gate blocks unsafe entries"]}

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

    def _discard_pending_momentum(self):
        """Drop queued shadow work from a previous operator session."""
        while True:
            try:
                self._momentum_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                self._momentum_queue.task_done()

    async def start(self):
        if self._running:
            if self._paused: self.resume()
            return
        self._discard_pending_momentum()
        self._ensure_momentum_executor()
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
        self._momentum_worker_task=asyncio.create_task(self._momentum_worker(),name="momentum-survival-worker")
        self._momentum_outcome_task=asyncio.create_task(self._momentum_outcome_worker(),name="momentum-survival-outcome-audit")
        self._start_stage4_workers()
        self._task=asyncio.create_task(self._supervise_loop())
    def session_snapshot(self):
        """Return durable operator session intent; never persist monotonic clock values."""
        if not self._running or self._paused or not self._run_expires_at:
            return {"active": False, "state": "PAUSED" if self._running and self._paused else "STOPPED"}
        return {
            "active": True,
            "state": "RUNNING",
            "started_at": datetime.fromtimestamp(self._started_at, timezone.utc).isoformat() if self._started_at else None,
            "expires_at": self._run_expires_at,
            "duration_seconds": int(self._run_duration_seconds),
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
        }

    async def restore_session(self, session: dict[str, Any]) -> bool:
        """Restore an unexpired operator-started session after durable-ledger recovery."""
        if not isinstance(session, dict) or session.get("active") is not True or session.get("state") != "RUNNING":
            return False
        if session.get("mode") != "BINANCE_FUTURES_DEMO_ONLY":
            return False
        try:
            duration = int(session.get("duration_seconds"))
            expires_at = datetime.fromisoformat(str(session.get("expires_at")).replace("Z", "+00:00"))
            started_at = datetime.fromisoformat(str(session.get("started_at")).replace("Z", "+00:00"))
            if duration not in {3600, 7200, 86400, 604800}:
                return False
            expires_epoch = expires_at.timestamp()
            started_epoch = started_at.timestamp()
            remaining = expires_epoch - time.time()
            if remaining <= 0 or remaining > duration:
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
        self._discard_pending_momentum()
        self._ensure_momentum_executor()
        self._stage_task = asyncio.create_task(self._stage_refresh_loop())
        self._stage3_event_task = asyncio.create_task(self._stage3_event_loop())
        self._momentum_worker_task = asyncio.create_task(self._momentum_worker(), name="momentum-survival-worker")
        self._momentum_outcome_task = asyncio.create_task(self._momentum_outcome_worker(), name="momentum-survival-outcome-audit")
        self._start_stage4_workers()
        self._task = asyncio.create_task(self._supervise_loop())
        logger.info("Restored operator-authorized Demo scan session with %.0f seconds remaining", remaining)
        return True



    def _start_stage4_workers(self):
        """Start ten Stage 4 consumers against the bounded 100-item queue."""
        self._stage4_worker_runtime = {
            worker_id: {"state": "IDLE", "started_at_ms": int(time.time() * 1000),
                        "last_pickup_at_ms": None, "last_completed_at_ms": None,
                        "last_queue_wait_ms": None, "last_execution_ms": None}
            for worker_id in range(self._stage4_worker_limit)
        }
        self._execution_worker_tasks = [
            asyncio.create_task(self._execution_worker(worker_id), name=f"stage4-execution-{worker_id + 1}")
            for worker_id in range(self._stage4_worker_limit)
        ]
        self._execution_worker_task = self._execution_worker_tasks[0] if self._execution_worker_tasks else None
        logger.info("STAGE4_WORKER_POOL_STARTED configured_workers=%d active_tasks=%d queue_capacity=%d",
                    self._stage4_worker_limit,
                    sum(1 for task in self._execution_worker_tasks if not task.done()),
                    self._execution_queue.maxsize)

    def _ensure_momentum_executor(self):
        """Create a fresh bounded research executor after a prior stop."""
        if getattr(self, "_momentum_executor_closed", False):
            self._momentum_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="momentum-survival"
            )
            self._momentum_executor_closed = False
        return self._momentum_executor

    def _shutdown_momentum_executor(self):
        """Release the research thread only after its worker has been cancelled."""
        executor = getattr(self, "_momentum_executor", None)
        if executor is None or getattr(self, "_momentum_executor_closed", False):
            return
        # stop() is an operator lifecycle boundary, not a Stage 3/4 hot path.
        # Wait for an already-running pure research calculation to finish so a
        # subsequent START cannot mutate the same estimator concurrently.
        executor.shutdown(wait=True, cancel_futures=True)
        self._momentum_executor_closed = True

    def _enqueue_momentum_event(self, item):
        """Non-blocking, bounded shadow-event admission with reserved audit capacity.

        High-frequency observations/predictions are shed at 75% occupancy so
        candidate and Stage 4 outcome audit events retain the final queue slots.
        This method never awaits and never touches trading or risk state.
        """
        kind = str(item.get("kind") or "unknown") if isinstance(item, dict) else "unknown"
        low_priority = kind in {"observe", "predict"}
        if low_priority and self._momentum_queue.qsize() >= int(self._momentum_queue.maxsize * 0.75):
            self._momentum_queue_dropped += 1
            self._momentum_queue_dropped_by_kind[kind] = self._momentum_queue_dropped_by_kind.get(kind, 0) + 1
            return False
        try:
            self._momentum_queue.put_nowait(item)
            return True
        except asyncio.QueueFull:
            self._momentum_queue_dropped += 1
            self._momentum_queue_dropped_by_kind[kind] = self._momentum_queue_dropped_by_kind.get(kind, 0) + 1
            return False

    def _enqueue_momentum_outcome(self, item):
        """Admit Stage 4 audit without waiting on low-priority research admission."""
        try:
            self._momentum_outcome_queue.put_nowait(item)
            return True
        except asyncio.QueueFull:
            self._momentum_outcome_dropped += 1
            logger.critical("MOMENTUM_STAGE4_OUTCOME_AUDIT_QUEUE_FULL sample_id=%s status=%s",
                            item.get("sample_id"), item.get("status"))
            return False

    async def _momentum_outcome_worker(self):
        """Deliver durable Stage 4 outbox records; retry transient persistence failures."""
        if self.repository:
            try:
                pending = await self.repository.load_pending_momentum_survival_stage4_outcomes(limit=100)
                if pending:
                    for item in pending:
                        self._enqueue_momentum_outcome(item)
            except Exception as exc:
                logger.error("MOMENTUM_STAGE4_OUTBOX_RECOVERY_FAILED error=%s", type(exc).__name__)
        while self._running or not self._momentum_outcome_queue.empty():
            try:
                item = await asyncio.wait_for(self._momentum_outcome_queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                if not self._running:
                    break
                continue
            delivered = False
            retry_delay = 1.0
            try:
                while self._running or not delivered:
                    staged = await self.repository.enqueue_momentum_survival_stage4_outcome(item) if self.repository else False
                    if not staged:
                        self._momentum_outcome_failures += 1
                        logger.error("MOMENTUM_STAGE4_OUTBOX_STAGE_FAILED sample_id=%s", item.get("sample_id"))
                    else:
                        saved = await self.repository.update_momentum_survival_stage4_outcome(
                            item.get("sample_id"), item.get("status"), item.get("outcome")
                        )
                        if saved:
                            delivered = await self.repository.mark_momentum_survival_stage4_outcome_delivered(
                                item.get("sample_id")
                            )
                    if delivered:
                        self._momentum_outcome_persisted += 1
                        break
                    self._momentum_outcome_failures += 1
                    logger.error("MOMENTUM_STAGE4_OUTCOME_RETRY sample_id=%s retry_in_seconds=%.1f",
                                 item.get("sample_id"), retry_delay)
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(30.0, retry_delay * 2.0)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._momentum_outcome_failures += 1
                logger.error("MOMENTUM_STAGE4_OUTCOME_PERSIST_FAILED sample_id=%s error=%s",
                             item.get("sample_id"), type(exc).__name__)
            finally:
                self._momentum_outcome_queue.task_done()

    async def _momentum_worker(self):
        """Process bounded shadow observations and inference outside Stage 3/4 critical paths."""
        while self._running:
            item = await self._momentum_queue.get()
            try:
                kind = item.get("kind") if isinstance(item, dict) else None
                if kind == "observe":
                    observed = await asyncio.get_running_loop().run_in_executor(
                        self._momentum_executor,
                        self.momentum_survival_engine.observe,
                        item.get("symbol"), item.get("timestamp_ms"), item.get("price"), item.get("features")
                    )
                    for sample in observed.get("completed_samples", []) if isinstance(observed, dict) else []:
                        if not self.repository:
                            continue
                        saved = await self.repository.complete_momentum_survival_sample(sample)
                        if saved and sample.get("label_status") == "COMPLETE":
                            self._momentum_persisted_labels += 1
                        elif not saved:
                            self._momentum_persistence_failures += 1
                elif kind == "candidate":
                    symbol = str(item.get("symbol", "")).upper()
                    if self.repository and not self._momentum_pool_loaded:
                        pooled = await self.repository.load_recent_momentum_survival_samples(limit=500)
                        if pooled is None:
                            self._momentum_persistence_failures += 1
                        else:
                            loaded = await asyncio.get_running_loop().run_in_executor(
                                self._momentum_executor,
                                self.momentum_survival_engine.load_pooled_completed_samples, pooled
                            )
                            self._momentum_loaded_samples += loaded
                            self._momentum_pool_loaded = True
                    if self.repository and symbol and symbol not in self._momentum_loaded_symbols:
                        durable = await self.repository.load_momentum_survival_samples(symbol, limit=500)
                        if durable is None:
                            self._momentum_persistence_failures += 1
                        else:
                            loaded = await asyncio.get_running_loop().run_in_executor(
                                self._momentum_executor,
                                self.momentum_survival_engine.load_completed_samples, symbol, durable
                            )
                            self._momentum_loaded_samples += loaded
                            self._momentum_loaded_symbols.add(symbol)
                    sample = await asyncio.get_running_loop().run_in_executor(
                        self._momentum_executor,
                        self.momentum_survival_engine.mark_candidate,
                        symbol, item.get("side"), item.get("timestamp_ms"), item.get("sample_id"), item.get("metadata"),
                    )
                    if self.repository:
                        saved = await self.repository.save_momentum_survival_sample(sample)
                        if saved:
                            self._momentum_persisted_origins += 1
                        else:
                            self._momentum_persistence_failures += 1
                elif kind == "stage4_outcome":
                    if self.repository:
                        saved = await self.repository.update_momentum_survival_stage4_outcome(
                            item.get("sample_id"), item.get("status"), item.get("outcome")
                        )
                        if not saved:
                            self._momentum_persistence_failures += 1
                elif kind == "predict":
                    await asyncio.get_running_loop().run_in_executor(
                        self._momentum_executor,
                        self.momentum_survival_engine.predict_and_cache,
                        item.get("symbol"), item.get("side"), item.get("features"), item.get("timestamp_ms")
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Momentum survival shadow worker skipped an item: %s", type(exc).__name__)
            finally:
                self._momentum_queue.task_done()
                # Cap research dispatch cadence. This is deliberately independent
                # of Stage 3/4 workers and yields the event loop after each item.
                await asyncio.sleep(0.02)

    async def _execution_worker(self, worker_id=0):
        """One Stage 4 consumer; preserve the candidate's absolute five-second expiry."""
        state = self._stage4_worker_runtime.setdefault(worker_id, {"state": "IDLE"})
        while self._running:
            item = await self._execution_queue.get()
            symbol = item["symbol"]
            result = item["result"]
            candidate = item["candidate"]
            pickup_wall_ms = int(time.time() * 1000)
            pickup_mono_ns = time.perf_counter_ns()
            enqueued_mono_ns = item.get("enqueued_monotonic_ns", pickup_mono_ns)
            queue_wait_ms = max(0.0, (pickup_mono_ns - enqueued_mono_ns) / 1_000_000)
            candidate_created_ms = candidate.get("created_at_ms")
            candidate_age_ms = max(0, pickup_wall_ms - int(candidate_created_ms)) if isinstance(candidate_created_ms, (int, float)) else None
            state.update({"state": "BUSY", "last_pickup_at_ms": pickup_wall_ms,
                          "last_queue_wait_ms": round(queue_wait_ms, 3)})
            candidate["_stage4_dispatch"] = {
                "worker_id": worker_id + 1,
                "enqueued_at_ms": item.get("enqueued_at_ms"),
                "worker_pickup_at_ms": pickup_wall_ms,
                "queue_wait_ms": round(queue_wait_ms, 3),
                "candidate_age_at_pickup_ms": candidate_age_ms,
            }
            logger.info(
                "STAGE4_WORKER_PICKUP worker_id=%d symbol=%s queue_wait_ms=%.3f candidate_age_ms=%s queue_depth=%d",
                worker_id + 1, symbol, queue_wait_ms, candidate_age_ms, self._execution_queue.qsize()
            )
            execution_started_ns = time.perf_counter_ns()
            try:
                if not self._running:
                    continue
                expires_at_ms = candidate.get("expires_at_ms")
                if not isinstance(expires_at_ms, (int, float)) or pickup_wall_ms >= int(expires_at_ms):
                    result["demo_execution"] = {
                        "status": "EXPIRED_BEFORE_DISPATCH",
                        "reason": "Candidate validity elapsed before a Stage 4 worker could begin",
                    }
                    continue
                execution = await self.demo_execution_callback(candidate, self.config)
                result["demo_execution"] = execution if isinstance(execution, dict) else {
                    "status": "ERROR", "reason": "Execution coordinator returned an invalid response"
                }
                if not isinstance(execution, dict) or str(execution.get("status", "")).upper() != "BLOCKED":
                    self._last_demo_attempt_by_symbol[symbol] = time.time()
            except asyncio.CancelledError:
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
                execution_ms = max(0.0, (time.perf_counter_ns() - execution_started_ns) / 1_000_000)
                state.update({"state": "IDLE", "last_completed_at_ms": int(time.time() * 1000),
                              "last_execution_ms": round(execution_ms, 3)})
                logger.info(
                    "STAGE4_WORKER_COMPLETED worker_id=%d symbol=%s queue_wait_ms=%.3f execution_ms=%.3f outcome=%s",
                    worker_id + 1, symbol, queue_wait_ms, execution_ms,
                    (result.get("demo_execution") or {}).get("status", "UNKNOWN")
                )
                sample_id = candidate.get("momentum_sample_id")
                if sample_id:
                    execution_outcome = result.get("demo_execution") if isinstance(result.get("demo_execution"), dict) else {}
                    audit_item = {
                        "sample_id": sample_id,
                        "status": str(execution_outcome.get("status") or "UNKNOWN"),
                        "outcome": {
                            "reason": execution_outcome.get("reason"),
                            "worker_id": worker_id + 1,
                            "queue_wait_ms": round(queue_wait_ms, 3),
                            "execution_ms": round(execution_ms, 3),
                            "completed_at_ms": int(time.time() * 1000),
                        },
                    }
                    # Stage the outbox record before returning the worker to its queue.
                    # This write is best-effort and never changes the trade result.
                    staged = False
                    if self.repository:
                        try:
                            staged = await asyncio.wait_for(
                                self.repository.enqueue_momentum_survival_stage4_outcome(audit_item),
                                timeout=2.0,
                            )
                        except Exception as exc:
                            logger.critical("MOMENTUM_STAGE4_OUTBOX_WRITE_FAILED sample_id=%s error=%s",
                                            sample_id, type(exc).__name__)
                    if not staged:
                        logger.critical("MOMENTUM_STAGE4_AUDIT_NOT_DURABLY_STAGED sample_id=%s", sample_id)
                    self._enqueue_momentum_outcome(audit_item)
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
            enqueued_at_ms = int(time.time() * 1000)
            enqueued_monotonic_ns = time.perf_counter_ns()
            self._execution_queue.put_nowait({"symbol": symbol, "candidate": candidate, "result": result,
                "enqueued_at_ms": enqueued_at_ms, "enqueued_monotonic_ns": enqueued_monotonic_ns})
        except asyncio.QueueFull:
            result["demo_execution"] = {"status": "DEFERRED", "reason": "Stage 4 queue is full; no order was submitted"}
            return False
        self._execution_symbols_inflight.add(symbol)
        result["demo_execution"] = {"status": "PENDING", "reason": "Queued for guarded Stage 4 execution",
            "stage4_enqueued_at_ms": enqueued_at_ms}
        logger.info("STAGE4_HANDOFF_ENQUEUED symbol=%s candidate_id=%s queue_depth=%d",
                    symbol, candidate.get("candidate_id"), self._execution_queue.qsize())
        return True

    async def _stage_refresh_loop(self):
        """Stage 1 discovers contracts; Stage 2 filters them and manages the live feed."""
        while self._running:
            if self._finish_if_expired():
                return
            now = time.monotonic()
            stage1_changed = False
            if self._stage1_universe is None or now >= self._stage1_next_due_monotonic:
                started = time.monotonic()
                try:
                    discovered = await self.scanner.discover_universe()
                    if (not isinstance(discovered, dict)
                            or not isinstance(discovered.get("symbols"), list)
                            or not isinstance(discovered.get("markets"), list)
                            or int(discovered.get("universe_count", 0) or 0) <= 0):
                        raise RuntimeError("Stage 1 returned an invalid contract-universe snapshot")

                    # Stage 1 only discovers contracts; all five eligibility filters run in Stage 2.
                    self._stage1_universe = discovered
                    self._stage1_last_success_at = time.time()
                    self._stage1_next_due_monotonic = time.monotonic() + self._stage1_interval_seconds
                    self._stage1_last_duration_seconds = round(time.monotonic() - started, 3)
                    self._stage1_error = None
                    stage1_changed = True
                    logger.info(
                        "Stage 1 contract universe discovered: %s USDT perpetual symbols in %.3fs",
                        len(discovered.get("symbols", [])), self._stage1_last_duration_seconds,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._stage1_error = type(exc).__name__ + ": " + str(exc)[:180]
                    logger.exception("Stage 1 refresh failed; retaining last-known-good eligible universe")

            now = time.monotonic()
            stage2_due = self._stage1_universe is not None and (
                stage1_changed or self._stage2_next_due_monotonic is None
                or now >= self._stage2_next_due_monotonic
            )
            if stage2_due:
                started = time.monotonic()
                try:
                    # Stage 1 only discovers contracts. Configure all five market
                    # eligibility thresholds immediately before Stage 2 filtering.
                    if hasattr(self.scanner, "min_quote_volume_usdt"):
                        self.scanner.min_quote_volume_usdt = max(0.0, float(self.config.get("min_24h_volume_usd", 5_000_000)))
                    if hasattr(self.scanner, "max_spread_pct"):
                        self.scanner.max_spread_pct = max(0.0, float(self.config.get("max_spread_pct", 0.12)))
                    if hasattr(self.scanner, "min_24h_range_pct"):
                        self.scanner.min_24h_range_pct = max(0.0, float(self.config.get("min_24h_range_pct", 1.0)))
                    if hasattr(self.scanner, "max_24h_range_pct"):
                        self.scanner.max_24h_range_pct = max(0.0, float(self.config.get("max_24h_range_pct", 35.0)))
                    if hasattr(self.scanner, "min_suitability_score"):
                        self.scanner.min_suitability_score = max(0.0, float(self.config.get("min_suitability_score", 70)))
                    if self._stage1_universe.get("symbols"):
                        stage2_result = await self.scanner.filter_universe(self._stage1_universe)
                    else:
                        stage2_result = {"scanner": "stage2_market_eligibility", "universe_count": 0,
                            "total_symbols_scanned": 0, "candidate_count": 0, "selected_count": 0,
                            "symbols": [], "markets": [], "rejection_counts": {}}
                    if not isinstance(stage2_result, dict) or not isinstance(stage2_result.get("markets"), list) or not isinstance(stage2_result.get("symbols"), list):
                        raise RuntimeError("Stage 2 returned an invalid market-eligibility snapshot")
                    feed_symbols = sorted({str(x).upper() for x in stage2_result["symbols"] if isinstance(x, str) and x})
                    if self.feeder and tuple(feed_symbols) != self._feed_subscription_symbols:
                        await self.feeder.set_symbols(feed_symbols)
                        self._feed_subscription_symbols = tuple(feed_symbols)
                        self._last_feed_subscription_refresh_monotonic = time.monotonic()
                    self._stage2_snapshot = {**stage2_result,
                        "universe_count": int(stage2_result.get("universe_count", len(self._stage1_universe.get("symbols", []))) or 0),
                        "stage1_refreshed_at_ms": self._stage1_universe.get("refreshed_at_ms")}
                    self._stage3_epoch_id = uuid.uuid4().hex
                    self._stage3_unique_evaluated_symbols.clear()
                    self._stage3_pending_symbols = {str(row.get("symbol", "")).upper() for row in stage2_result.get("markets", []) if isinstance(row, dict) and row.get("symbol")}
                    self._stage3_stale_symbols.clear()
                    self._stage2_last_success_at = time.time()
                    self._stage2_next_due_monotonic = time.monotonic() + self._stage2_interval_seconds
                    self._stage2_last_duration_seconds = round(time.monotonic() - started, 3)
                    self._stage2_error = None
                    logger.info("Stage 2 market filters passed: %s/%s symbols; next refresh in %ss",
                        len(feed_symbols), self._stage1_universe.get("universe_count", 0), int(self._stage2_interval_seconds))
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._stage2_error = type(exc).__name__ + ": " + str(exc)[:180]
                    self._stage2_next_due_monotonic = time.monotonic() + 15.0
                    logger.exception("Stage 2 market filtering failed; retaining last-known-good snapshot and subscriptions")
            await asyncio.sleep(15.0 if self._stage1_error or self._stage2_error else 2.0)

    async def _stage3_event_loop(self):
        """Observe live feed events; all decisions are owned by timestamped batches."""
        if self.config.get("stage3_batch_mode_enabled", True):
            while self._running:
                if self._paused or not self.feeder:
                    await asyncio.sleep(0.1)
                    continue
                try:
                    update = await asyncio.wait_for(self.feeder.next_book_update(), timeout=30.0)
                except asyncio.TimeoutError:
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._last_error = f"Stage 3 feed observer: {type(exc).__name__}"
                    await asyncio.sleep(0.25)
                    continue
                if isinstance(update, dict):
                    self._stage3_evaluated_event_count += 1
                    self._stage3_last_event_at = time.time()
            return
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
            evidence = self._capture_cycle_evidence(
                [symbol], scan_id, int(time.time() * 1000)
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
            if (self.demo_execution_callback and self.config.get("demo_auto_execution_enabled") is True
                    and isinstance(candidate, dict)
                    and candidate.get("status") == "ELIGIBLE_DEMO_CANDIDATE"):
                self._enqueue_stage4_execution(candidate, result)
            else:
                result["demo_execution"] = {
                    "status": "NOT_ATTEMPTED",
                    "reason": "Demo auto-execution is not enabled or candidate is not eligible",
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
                    if self.demo_account_provider is not None:
                        try:
                            now_monotonic = time.monotonic()
                            if now_monotonic - self._stage3_demo_risk_snapshot_at_monotonic >= 1.0:
                                self._stage3_demo_risk_snapshot = await self.demo_account_provider()
                                self._stage3_demo_risk_snapshot_at_monotonic = now_monotonic
                            shared_risk_snapshot = self._stage3_demo_risk_snapshot
                        except Exception as exc:
                            # Fail closed for this update. A later book event will
                            # retry with a fresh account/risk snapshot.
                            self._last_error = f"Binance Demo account/risk snapshot: {type(exc).__name__}"
                            continue
                    await evaluate_update(update, shared_risk_snapshot)
                    # The WebSocket-driven Stage 3 worker can drain a ready
                    # event queue without suspending when each await completes
                    # immediately. Explicitly yield so expiry-bound Stage 4
                    # consumers get scheduled between symbol evaluations.
                    await asyncio.sleep(0)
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
        tasks=[self._task,self._stage_task,self._stage3_event_task,self._momentum_worker_task,self._momentum_outcome_task,*self._execution_worker_tasks]
        self._task=None; self._stage_task=None; self._stage3_event_task=None; self._momentum_worker_task=None; self._momentum_outcome_task=None
        self._execution_worker_task=None; self._execution_worker_tasks=[]
        for task in tasks:
            if task and task is not asyncio.current_task():
                task.cancel()
                try: await task
                except asyncio.CancelledError: pass
        self._discard_pending_stage4("Operator stopped the session before this signal began execution")
        self._discard_pending_momentum()
        self._shutdown_momentum_executor()

    def _detect(self, detector, book, trades, *args):
        if detector is None: return None
        try: return detector.analyze(book,trades,*args)
        except (ValueError,TypeError,KeyError,OverflowError): return None

    async def _wait_for_order_books(self, symbols, timeout_seconds=0.0, scan_started_at_ms=None):
        """Inspect current synchronized feed state; never restart subscriptions."""
        requested = list(dict.fromkeys(str(symbol).upper() for symbol in symbols if symbol))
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
                if isinstance(book, dict) and book.get("synchronized") is True and book.get("stale") is False and not book.get("integrity_error"):
                    ready.add(symbol)
            if len(ready) == len(requested) or time.monotonic() >= deadline:
                break
            await asyncio.sleep(0.05)
        return {"ready": sorted(ready), "waiting": sorted(set(requested) - ready)}

    def _capture_cycle_evidence(self, symbols, scan_id, batch_started_at_ms):
        """Freeze every symbol against one immutable, common batch cutoff.

        The latest normalized book and bounded trade buffer are read per symbol,
        but no per-symbol wall-clock is allowed to move the evidence boundary.
        A book or trade received after the shared cutoff is excluded/rejected;
        every accepted symbol and all nine decision layers therefore refer to
        the same five-second batch timeline.
        """
        batch_cutoff_ms = int(batch_started_at_ms)
        trade_window_ms = max(1000, int(float(getattr(self, "config", {}).get("stage3_trade_window_seconds", 30)) * 1000))
        max_book_age_ms = max(1000, int(float(getattr(self, "config", {}).get("stage3_max_book_age_seconds", 10)) * 1000))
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
            age_ms = batch_cutoff_ms - int(received_ms)
            if age_ms < 0:
                rejected[symbol] = "BOOK_TIMESTAMP_AFTER_BATCH_CUTOFF"
                continue
            if age_ms > max_book_age_ms:
                rejected[symbol] = "BOOK_EXCEEDS_BATCH_FRESHNESS_LIMIT"
                continue
            recent = self.market_data.get_recent_trades("binance", symbol, 500) if self.market_data else []
            window_start_ms = batch_cutoff_ms - trade_window_ms
            trades = [dict(t) for t in recent if isinstance(t, dict)
                and isinstance(t.get("received_timestamp_ms"), (int, float))
                and math.isfinite(float(t["received_timestamp_ms"]))
                and window_start_ms <= float(t["received_timestamp_ms"]) <= batch_cutoff_ms]
            snapshots[symbol] = {
                "book": copy.deepcopy(book), "trades": copy.deepcopy(trades),
                "provenance": {
                    "scan_id": scan_id, "batch_id": scan_id,
                    "batch_started_at_ms": batch_cutoff_ms,
                    "symbol_cutoff_at_ms": batch_cutoff_ms,
                    "book_received_at_ms": int(received_ms), "book_age_at_cutoff_ms": age_ms,
                    "book_update_id": book.get("sequence"),
                    "trade_window_start_ms": window_start_ms,
                    "trade_window_end_ms": batch_cutoff_ms,
                    "trade_count": len(trades), "captured_at_ms": batch_cutoff_ms,
                    "snapshot_policy": "COMMON_BATCH_CUTOFF_IMMUTABLE_SNAPSHOT",
                },
            }
        return {"snapshots": snapshots, "rejected": rejected, "captured_at_ms": batch_cutoff_ms}

    def _evaluate_symbol(self, market, broader_context, evidence_snapshot=None, demo_risk_snapshot=None):
        symbol = str(market.get("symbol", "")).upper()
        if not symbol or not self.market_data or not self.decision_engine or not self.risk_engine:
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
        momentum_features={}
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
            # Feed the independent predictor from the same immutable Stage 3 snapshot.
            flow=inputs.get("trade_flow") if isinstance(inputs.get("trade_flow"),dict) else {}
            flow_metrics=flow.get("metrics") if isinstance(flow.get("metrics"),dict) else {}
            imbalance=inputs.get("imbalance") if isinstance(inputs.get("imbalance"),dict) else {}
            imbalance_metrics=imbalance.get("metrics") if isinstance(imbalance.get("metrics"),dict) else {}
            bid=float(book.get("best_bid") or 0); ask=float(book.get("best_ask") or 0)
            mid=(bid+ask)/2 if bid>0 and ask>bid else float(market.get("last_price") or 0)
            momentum_features={
                "price_move_pct":flow_metrics.get("price_move_pct"),
                "delta_ratio":flow_metrics.get("delta_ratio"),
                "book_imbalance":imbalance_metrics.get("weighted_imbalance"),
                "path_efficiency":flow_metrics.get("price_path_efficiency"),
                "spread_pct":((ask-bid)/mid*100) if mid>0 and ask>bid else market.get("spread_pct"),
            }
            observed_at=book.get("received_timestamp_ms")
            momentum_queue=getattr(self,"_momentum_queue",None)
            if isinstance(observed_at,(int,float)) and mid>0 and momentum_queue is not None:
                self._enqueue_momentum_event({
                    "kind":"observe","symbol":symbol,"timestamp_ms":int(observed_at),
                    "price":mid,"features":momentum_features,
                })
        cfg=self.config
        if isinstance(demo_risk_snapshot, dict):
            try:
                equity=float(demo_risk_snapshot["account_equity"])
                risk_basis=float(demo_risk_snapshot.get("risk_limit_basis_equity",equity))
                risk=self.risk_engine.evaluate_runtime_gate(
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
                risk["mode"]="BINANCE_FUTURES_DEMO_ONLY"
            except Exception as exc:
                risk={"allowed":False,"blockers":["BINANCE_DEMO_RISK_SNAPSHOT_INVALID",type(exc).__name__],
                    "gate_status":"BLOCK","mode":"BINANCE_FUTURES_DEMO_ONLY"}
        elif evidence_snapshot is not None:
            # The autonomous path must never substitute the paper simulator's
            # balance/positions when the authenticated Demo account is unavailable.
            risk={"allowed":False,"blockers":["BINANCE_DEMO_ACCOUNT_RISK_SNAPSHOT_UNAVAILABLE"],
                "gate_status":"BLOCK","mode":"BINANCE_FUTURES_DEMO_ONLY"}
        else:
            # Direct unit/diagnostic invocation only; production scan cycles pass
            # an authenticated Binance Demo risk snapshot.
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
        if result.get("decision") in ("BUY","SELL"):
            prediction_at=int(book.get("received_timestamp_ms") or time.time()*1000) if isinstance(book,dict) else int(time.time()*1000)
            momentum_queue=getattr(self,"_momentum_queue",None)
            if momentum_queue is not None:
                self._enqueue_momentum_event({
                    "kind":"predict","symbol":symbol,"side":result["decision"],
                    "features":momentum_features,"timestamp_ms":prediction_at,
                })
            momentum_engine=getattr(self,"momentum_survival_engine",None)
            if momentum_engine is not None:
                result["momentum_survival"]=momentum_engine.latest_prediction(
                    symbol,result["decision"],now_ms=prediction_at,max_age_ms=10000,
                )
            else:
                result["momentum_survival"]={
                    "engine":"momentum_survival","status":"NOT_INITIALIZED",
                    "reason":"SHADOW_ENGINE_NOT_ATTACHED_TO_DIAGNOSTIC_RUNTIME",
                    "mode":"SHADOW_ONLY","execution_authorized":False,
                }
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
        candidate=(result.get("signal_to_trade") or {}).get("candidate")
        if result.get("decision") in ("BUY","SELL"):
            sample_id=str(uuid.uuid4())
            origin_at=int(book.get("received_timestamp_ms") or time.time()*1000) if isinstance(book,dict) else int(time.time()*1000)
            signal_to_trade=result.get("signal_to_trade") if isinstance(result.get("signal_to_trade"),dict) else {}
            metadata={
                "price":mid if mid>0 else market.get("last_price"),
                "feature_vector":dict(momentum_features),
                "decision_snapshot":{
                    "decision":result.get("decision"),"score":result.get("score"),
                    "layers":result.get("layers",{}),"reasons":result.get("reasons",[]),
                    "signal_to_trade_status":signal_to_trade.get("status"),
                    "signal_to_trade_reasons":signal_to_trade.get("reasons",[]),
                    "candidate_id":candidate.get("candidate_id") if isinstance(candidate,dict) else None,
                },
                "market_evidence":dict(provenance) if isinstance(provenance,dict) else {},
                "stage4_status":"CANDIDATE_QUALIFIED" if isinstance(candidate,dict) else "NOT_QUALIFIED",
            }
            momentum_queue=getattr(self,"_momentum_queue",None)
            if momentum_queue is not None:
                accepted = self._enqueue_momentum_event({
                    "kind":"candidate","symbol":symbol,"side":result["decision"],
                    "timestamp_ms":origin_at,"sample_id":sample_id,"metadata":metadata,
                })
                if accepted and isinstance(candidate,dict):
                    candidate["momentum_sample_id"]=sample_id
        if isinstance(candidate,dict) and isinstance(result.get("momentum_survival"),dict):
            # Audit metadata only: Stage 4 deliberately ignores it until prediction
            # calibration and out-of-sample certification are complete.
            candidate["momentum_survival"]=result["momentum_survival"]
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
                    if self._stage2_snapshot is None:
                        await asyncio.sleep(0.25)
                        continue
                    scan = dict(self._stage2_snapshot)
                    scan["scanned_at_ms"] = int((self._stage2_last_success_at or time.time()) * 1000)
                    scan_id = uuid.uuid4().hex
                    self._stage3_batch_count += 1
                    scan_started_at_ms = int(self._scan_started_at * 1000)
                    market_snapshot_at_ms = None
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
                    feed_readiness = await self._wait_for_order_books(feed_symbols, timeout_seconds=0.0, scan_started_at_ms=None)
                    # Freeze the common evidence boundary only after the current
                    # subscription/readiness inspection has completed.
                    market_snapshot_at_ms = int(time.time() * 1000)
                    self._stage3_last_batch_cutoff_ms = market_snapshot_at_ms
                    cycle_evidence = self._capture_cycle_evidence(feed_readiness["ready"], scan_id, market_snapshot_at_ms)
                    ready_symbols = set(cycle_evidence["snapshots"])
                    demo_risk_snapshot = None
                    demo_risk_snapshot_status = "NOT_CONFIGURED"
                    if self.demo_account_provider is not None:
                        try:
                            demo_risk_snapshot = await self.demo_account_provider()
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
                        # Stage 4 workers share this event loop with the Stage 3
                        # batch evaluator. Yield before each symbol so synchronous
                        # nine-layer evaluation across a large shortlist cannot
                        # starve queued execution workers past the five-second
                        # signal-validity window.
                        await asyncio.sleep(0)
                        if str(market.get("symbol", "")).upper() not in ready_symbols:
                            continue
                        symbol = str(market.get("symbol", "")).upper()
                        evidence_snapshot = cycle_evidence["snapshots"].get(symbol)
                        lock = self._stage3_symbol_locks.setdefault(symbol, asyncio.Lock())
                        async with lock:
                            current_sequence = evidence_snapshot.get("provenance", {}).get("book_update_id") if isinstance(evidence_snapshot, dict) else None
                            result=self._evaluate_symbol(
                                market,broader,evidence_snapshot,
                                demo_risk_snapshot=demo_risk_snapshot,
                            )
                            if result:
                                self._stage3_last_evaluated_update_by_symbol[symbol] = current_sequence
                                self._stage3_unique_evaluated_symbols.add(symbol)
                                self._stage3_pending_symbols.discard(symbol)
                                self._stage3_batch_evaluation_count += 1
                                candle_rows = market.get("candles_1m", []) if isinstance(market.get("candles_1m"), list) else []
                                candle_times = [int(row.get("timestamp_ms")) for row in candle_rows
                                    if isinstance(row, dict) and isinstance(row.get("timestamp_ms"), (int, float))]
                                batch_provenance = {
                                    **evidence_snapshot.get("provenance", {}),
                                    "eligibility_epoch_id": self._stage3_epoch_id,
                                    "batch_number": self._stage3_batch_count,
                                    "stage2_snapshot_at_ms": scan.get("scanned_at_ms"),
                                    "candle_source": market.get("candle_source"),
                                    "candle_count": len(candle_rows),
                                    "latest_candle_timestamp_ms": max(candle_times) if candle_times else None,
                                    "layer_snapshot_consistency": "SINGLE_IMMUTABLE_BATCH_SNAPSHOT",
                                }
                                result["stage3_evidence"] = batch_provenance
                                for layer_result in (result.get("layers") or {}).values():
                                    if isinstance(layer_result, dict):
                                        layer_result["evidence_batch_id"] = scan_id
                                        layer_result["evidence_cutoff_at_ms"] = evidence_snapshot.get("provenance", {}).get("symbol_cutoff_at_ms")
                                        layer_result["eligibility_epoch_id"] = self._stage3_epoch_id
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
                            if (self.demo_execution_callback
                                and self.config.get("demo_auto_execution_enabled") is True
                                and isinstance(candidate,dict) and candidate.get("status") == "ELIGIBLE_DEMO_CANDIDATE"):
                                self._enqueue_stage4_execution(candidate, result)
                            else:
                                result["demo_execution"]={"status":"NOT_ATTEMPTED","reason":"Demo auto-execution is not fully enabled or candidate is not eligible"}
                            # Stage 3 publishes immediately; Stage 4 updates this row asynchronously.
                            self._decisions=list(decision_rows)
                    self._stage3_pending_symbols = set(feed_symbols) - set(self._stage3_unique_evaluated_symbols)
                    self._stage3_stale_symbols = {symbol for symbol, reason in cycle_evidence.get("rejected", {}).items() if "FRESH" in str(reason) or "STALE" in str(reason)}
                    self._decisions=list(self._last_decisions_by_symbol.values())[-200:]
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
                        },
                        "stage4_workers":self._stage4_worker_snapshot()}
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
            interval=max(5,int(self.config.get("stage3_batch_interval_seconds",5)))
            remaining=self._remaining_run_seconds()
            elapsed=max(0.0,time.monotonic()-cycle_started)
            delay=max(1.0,interval-elapsed)
            await asyncio.sleep(min(delay,remaining) if self._running and not self._paused else delay)