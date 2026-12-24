import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Query, Header
from fastapi.responses import Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from typing import Any
from app.config import settings
from app.api.independent_exits import router as independent_exits_router
from app.database.supabase_client import database
from app.database.repository import repository
from app.database.in_memory_strategy_store import InMemoryStrategyStore
from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.binance_percentage_executor import BinancePercentageExecutor
from app.services.exchange_rules_manager import ExchangeRulesManager
from app.execution.independent_flow_engine import IndependentFlowExecutionEngine
from app.momentum_survival_executor import IndependentMomentumSurvivalExecutor
from app.services.flow_trade_reporting import collect_demo_report, build_trade_workbook, calculate_profit_loss_turnover
from app.flow_control_scheduler import FlowControlScheduler
from app.services.binance_connectivity_diagnostics import run_binance_diagnostics
from app.execution.order_service import DemoOrderService, OrderRejected
from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor
from app.execution.risk_ledger import SQLiteRiskLedger, RiskLimits
from app.services.live_runtime_recovery import reconcile_live_runtime
from app.services.live_storage import verify_live_persistent_storage
from app.execution.postgres_risk_ledger import PostgresRiskLedger, PostgresRiskLedgerError
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
from app.market_data.order_flow_monitor import OrderFlowMonitor
from app.market_data.unified_engine import UnifiedMarketDataEngine
from app.exchanges.manager import ExchangeConnectionManager, BinancePublicAdapter, BybitPublicAdapter, DeltaPublicAdapter
from app.services.coin_scanner import CoinMarketScanner
from app.services.opportunity_ranker import OpportunityRanker
from app.services.imbalance_detector import OrderBookImbalanceDetector
from app.services.absorption_detector import AbsorptionLiquidityDetector
from app.services.liquidity_zone_detector import LiquidityZoneDetector
from app.services.trade_flow_momentum import TradeFlowMomentumDetector
from app.services.market_context_dummy_api import DummyMarketContextAPI
from app.services.market_regime_context import MarketRegimeContextEngine
from app.services.risk_management import RiskManagementEngine
from app.services.paper_trading import PaperTradingEngine, set_persistence_enqueue
from app.services.paper_persistence import PaperPersistenceWorker
from app.services.backtesting import BacktestEngine
from app.services.monitoring import MonitoringService
from app.services.operator_control import router as operator_control_router, set_runtime, set_config_store, load_persisted_config, state as operator_control_state, _auth as control_auth
from app.services import operator_control as operator_control_module
from app.services.autonomous_paper_runtime import AutonomousPaperRuntime
from app.services.trade_management import TradeManagementEngine, TradeManagementConfig
from app.services.nine_layer_decision_engine import NineLayerDecisionEngine
from app.services.controlled_paper_session import ControlledPaperSession
from app.services.entry_simulator import EntrySimulator
from app.services.protective_exit import ProtectiveExitEngine
from app.services.position_manager import PositionManager
from app.services.phase6_risk import Phase6RiskEngine
from app.services.candidate_lifecycle import CandidateLifecycle, candidate_signal_expired, validate_candidate_freshness
from app.services.pressure_scalper import router as pressure_scalper_router, configure_pressure_execution, service as pressure_scalper_service
import logging
import httpx
from datetime import datetime, timezone
import hashlib
import math
import os
import time

logging.basicConfig(level=os.getenv('LOG_LEVEL','INFO').upper(),format='%(asctime)s %(levelname)s %(name)s %(message)s')
logger=logging.getLogger('orderflow-scalper')

# Read-only report cache: dashboard cards and Excel export share one Binance
# snapshot instead of independently hitting signed history endpoints.
_flow_report_cache: dict[tuple, tuple[float, dict]] = {}
_flow_report_lock = asyncio.Lock()
_FLOW_REPORT_CACHE_TTL_SECONDS = 45
_flow_report_rate_limited_until = 0.0
order_flow_monitor = OrderFlowMonitor()

async def execute_autonomous_demo_candidate(candidate: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
    """Route one qualified nine-layer candidate through the protected Demo coordinator."""
    if config.get("demo_auto_execution_enabled") is not True or config.get("entry_mode") != "AUTONOMOUS_DEMO":
        return {"status": "BLOCKED", "reason": "OPERATOR_DEMO_EXECUTION_SWITCH_OFF"}
    if not settings.execution_enabled:
        return {"status": "BLOCKED", "reason": "SERVER_DEMO_EXECUTION_FEATURE_FLAG_OFF"}
    if not getattr(app.state, "demo_risk_storage_ready", False) or getattr(app.state, "demo_risk_storage_provider", "") != "supabase_postgres":
        return {"status": "BLOCKED", "reason": "VERIFIED_POSTGRES_RISK_LEDGER_REQUIRED"}
    try:
        kill = app.state.demo_risk_ledger.kill_switch_status()
        if kill.get("active") is not False:
            return {"status": "BLOCKED", "reason": "PERSISTENT_RISK_KILL_SWITCH_ACTIVE"}
    except Exception:
        return {"status": "BLOCKED", "reason": "PERSISTENT_RISK_LEDGER_UNAVAILABLE"}

    if not isinstance(candidate, dict) or candidate.get("status") != "ELIGIBLE_DEMO_CANDIDATE":
        return {"status": "BLOCKED", "reason": "STAGE_6_2_CANDIDATE_NOT_ELIGIBLE"}
    symbol = str(candidate.get("symbol", "")).upper()
    side = str(candidate.get("side", "")).upper()
    if side not in {"BUY", "SELL"} or candidate.get("exchange") != "binance":
        return {"status": "BLOCKED", "reason": "BINANCE_FUTURES_DEMO_ONLY"}
    lifecycle = CandidateLifecycle(candidate)
    lifecycle.transition("QUEUED")
    reserved = None
    try:
        client = app.state.demo_order_service.client
        lifecycle.transition("PREFLIGHT")
        dispatch = candidate.get("_stage4_dispatch") if isinstance(candidate.get("_stage4_dispatch"), dict) else {}
        validation_started_at_ms = int(time.time() * 1000)
        validation_started_ns = time.perf_counter_ns()
        # Timestamp the quote when the quote request itself completes. Do not
        # let slower, independent account/filter reads falsely age the signal.
        async def fetch_quote_with_observed_at():
            quote = await client.get_book_ticker(symbol)
            return quote, int(time.time() * 1000)

        configured_timeout_seconds = max(1.0, min(15.0, float(config.get("demo_preflight_timeout_seconds", 8.0))))
        # The original five-second signal TTL includes every required Stage 4
        # validation read. Never let a generous network timeout outlive it.
        signal_expires_at_ms = candidate.get("expires_at_ms")
        try:
            signal_remaining_seconds = (int(signal_expires_at_ms) - int(time.time() * 1000)) / 1000.0
        except (TypeError, ValueError, OverflowError):
            return lifecycle.reject("CANDIDATE_EXPIRY_TIMESTAMP_INVALID")
        if signal_remaining_seconds <= 0:
            return lifecycle.reject("SIGNAL_EXPIRED_BEFORE_PREFLIGHT")
        timeout_seconds = min(configured_timeout_seconds, 2.5, signal_remaining_seconds)
        (book, quote_observed_at_ms), filters, account = await asyncio.wait_for(
            asyncio.gather(
                fetch_quote_with_observed_at(),
                app.state.demo_order_service.get_symbol_filters(symbol),
                client.get_account(preflight=True),
            ),
            timeout=timeout_seconds,
        )
        logger.info(
            "STAGE4_QUOTE_OBSERVED symbol=%s worker_id=%s queue_wait_ms=%s preflight_start_to_completion_ms=%.3f quote_observed_at_ms=%d expires_at_ms=%s",
            symbol, dispatch.get("worker_id"), dispatch.get("queue_wait_ms"),
            max(0.0, (time.perf_counter_ns() - validation_started_ns) / 1_000_000),
            quote_observed_at_ms, candidate.get("expires_at_ms"),
        )
        equity = float(account.get("totalWalletBalance", 0))
        available_balance = float(account.get("availableBalance", 0))
        if not math.isfinite(equity) or equity <= 0:
            return lifecycle.reject("BINANCE_DEMO_WALLET_EQUITY_UNAVAILABLE")
        if not math.isfinite(available_balance) or available_balance <= 0:
            return lifecycle.reject("BINANCE_DEMO_AVAILABLE_BALANCE_UNAVAILABLE")

        lifecycle.transition("REVALIDATING")
        validation_started_at_ms = int(time.time() * 1000)
        market_book = app.state.unified_market_data.get_book("binance", symbol)
        max_drift = max(0.1, min(5.0, float(config.get("candidate_max_price_drift_pct", 1.0))))
        freshness = validate_candidate_freshness(
            candidate,
            {**book, "observed_at_ms": quote_observed_at_ms},
            market_book,
            now_ms=validation_started_at_ms,
            max_price_drift_pct=max_drift,
        )
        if freshness.get("valid") is not True:
            return lifecycle.reject(freshness.get("reason", "CANDIDATE_FRESHNESS_REVALIDATION_FAILED"))
        # The five-second candidate deadline covers the complete guarded
        # validation, including account and exchange-filter reads. A fast quote
        # must not allow a candidate to pass after other required preflight
        # checks have consumed the remaining validity window.
        validation_completed_at_ms = int(time.time() * 1000)
        signal_expires_at_ms = candidate.get("expires_at_ms")
        if candidate_signal_expired(candidate, validation_completed_at_ms):
            logger.warning(
                "STAGE4_SIGNAL_EXPIRED symbol=%s candidate_id=%s worker_id=%s queue_wait_ms=%s candidate_age_at_pickup_ms=%s validation_start_at_ms=%d quote_observed_at_ms=%d validation_completed_at_ms=%d expires_at_ms=%s",
                symbol, candidate.get("candidate_id"), dispatch.get("worker_id"),
                dispatch.get("queue_wait_ms"), dispatch.get("candidate_age_at_pickup_ms"),
                validation_started_at_ms, quote_observed_at_ms, validation_completed_at_ms, signal_expires_at_ms,
            )
            return lifecycle.reject("SIGNAL_EXPIRED_BEFORE_EXECUTION_VALIDATION")
        logger.info(
            "STAGE4_SIGNAL_VALIDATED symbol=%s candidate_id=%s worker_id=%s queue_wait_ms=%s candidate_age_at_pickup_ms=%s stage4_preflight_to_validation_ms=%.3f remaining_ttl_ms=%d",
            symbol, candidate.get("candidate_id"), dispatch.get("worker_id"),
            dispatch.get("queue_wait_ms"), dispatch.get("candidate_age_at_pickup_ms"),
            max(0.0, (time.perf_counter_ns() - validation_started_ns) / 1_000_000),
            int(signal_expires_at_ms) - validation_completed_at_ms,
        )
        reference_price = float(freshness["execution_price"])
        # The original signal expiry is retained for audit. Only a successful
        # live quote + synchronized-book revalidation grants a short execution
        # lease for risk sizing; this does not extend stale market evidence.
        live_candidate = lifecycle.execution_lease(
            now_ms=quote_observed_at_ms,
            ttl_ms=int(config.get("execution_lease_ttl_ms", 15000)),
            reference_price=reference_price,
        )
        live_candidate["freshness_validation"] = freshness

        raw_requested_leverage = config.get("requested_leverage", 10)
        if isinstance(raw_requested_leverage, bool) or not isinstance(raw_requested_leverage, (int, float)) or not float(raw_requested_leverage).is_integer() or not 1 <= float(raw_requested_leverage) <= 125:
            return {"status": "REJECTED", "reason": "INVALID_REQUESTED_LEVERAGE"}
        requested_leverage = int(raw_requested_leverage)
        risk_engine = app.state.phase6_risk_engine
        stop_pct = float(config.get("initial_stop_loss_pct", 0.25))
        take_pct = float(config.get("take_profit_pct", 0.5))
        margin_allocation_pct = float(config.get("margin_allocation_pct", 10.0))
        if not math.isfinite(margin_allocation_pct) or not 0 < margin_allocation_pct <= 100:
            return lifecycle.reject("INVALID_MARGIN_ALLOCATION_PERCENT")
        # Target margin is a percentage of Binance's currently available balance.
        # Quantity is then bounded again by the independent Phase 6 stop-risk
        # budget and exchange filters; this target never bypasses risk controls.
        requested_qty = None
        now_ms = int(time.time() * 1000)

        # Resolve leverage against the actual symbol-specific notional tier.
        # The effective value can only decrease from the operator's request;
        # a lower notional after fallback never silently raises leverage again.
        leverage = requested_leverage
        sizing = None
        size = None
        bracket = None
        limits = None
        for _ in range(5):
            limits = RiskLimits(
                max_daily_loss_pct=float(config.get("max_daily_loss_pct", 2.0)),
                max_total_exposure_pct=float(config.get("max_total_exposure_pct", 100.0)),
                max_position_notional_pct=float(config.get("max_position_notional_pct", 10.0)),
                enforce_single_position_notional=config.get("enforce_single_position_notional", False) is True,
                enforce_total_exposure=config.get("enforce_total_exposure", False) is True,
                max_total_open_risk_pct=float(config.get("max_total_open_risk_pct", 3.0)),
                max_trades_per_day=int(config.get("max_trades_per_day", 20)),
                max_open_positions=int(config.get("max_open_positions", 10)),
                same_symbol_cooldown_seconds=int(config.get("same_symbol_cooldown_seconds", 120)),
                max_consecutive_losses=int(config.get("max_consecutive_losses", 3)),
                max_leverage=float(leverage),
                max_risk_per_trade_pct=float(config.get("risk_per_trade_pct", 0.5)),
            )
            risk_engine.limits = limits
            requested_qty = (available_balance * margin_allocation_pct / 100.0 * leverage) / reference_price
            sizing = risk_engine.calculate(
                live_candidate, account_equity=equity, stop_loss_pct=stop_pct,
                leverage=leverage, requested_quantity=requested_qty,
                filters=filters, now_ms=now_ms,
                max_adverse_slippage_pct=float(config.get("max_adverse_slippage_pct", 0.25)),
            )
            if sizing.get("status") != "SIZED":
                rejection = lifecycle.reject("PHASE_6_6_RISK_SIZING_REJECTED")
                rejection["risk_sizing"] = sizing
                rejection["risk_configuration"] = {
                    "account_equity": equity, "available_balance": available_balance,
                    "margin_allocation_pct": margin_allocation_pct,
                    "risk_per_trade_pct": limits.max_risk_per_trade_pct,
                    "max_position_notional_pct": limits.max_position_notional_pct,
                    "requested_quantity_cap": requested_qty, "exchange_max_quantity": filters.get("max_quantity"),
                    "min_quantity": filters.get("min_quantity"), "min_notional": filters.get("min_notional"),
                    "quantity_step": filters.get("quantity_step"), "stop_loss_pct": stop_pct,
                    "leverage": leverage,
                    "requested_margin_cash": available_balance * margin_allocation_pct / 100.0,
                    "requested_quantity": requested_qty,
                }
                return rejection
            size = sizing["sizing"]
            bracket = await asyncio.wait_for(
                client.get_leverage_bracket_for_notional(symbol=symbol, notional=float(size["notional"])),
                timeout=timeout_seconds,
            )
            effective = min(requested_leverage, int(bracket["max_leverage"]), leverage)
            if effective == leverage:
                break
            leverage = effective
            # A bracket lookup can itself be slow. Before another sizing pass,
            # refresh the independent preflight inputs and grant a new lease
            # only if the original directional signal still matches fresh data.
            refreshed_quote, filters, account = await asyncio.wait_for(
                asyncio.gather(
                    client.get_book_ticker(symbol),
                    app.state.demo_order_service.get_symbol_filters(symbol),
                    client.get_account(),
                ),
                timeout=timeout_seconds,
            )
            refreshed_at_ms = int(time.time() * 1000)
            refreshed_book = app.state.unified_market_data.get_book("binance", symbol)
            refreshed = validate_candidate_freshness(
                candidate,
                {**refreshed_quote, "observed_at_ms": refreshed_at_ms},
                refreshed_book,
                now_ms=refreshed_at_ms,
                max_price_drift_pct=max_drift,
            )
            if refreshed.get("valid") is not True:
                return lifecycle.reject(refreshed.get("reason", "CANDIDATE_REVALIDATION_FAILED"))
            reference_price = float(refreshed["execution_price"])
            equity = float(account.get("totalWalletBalance", 0))
            available_balance = float(account.get("availableBalance", 0))
            if not math.isfinite(equity) or equity <= 0:
                return lifecycle.reject("BINANCE_DEMO_WALLET_EQUITY_UNAVAILABLE")
            if not math.isfinite(available_balance) or available_balance <= 0:
                return lifecycle.reject("BINANCE_DEMO_AVAILABLE_BALANCE_UNAVAILABLE")
            live_candidate = lifecycle.renew_execution_lease(
                now_ms=refreshed_at_ms,
                ttl_ms=int(config.get("execution_lease_ttl_ms", 15000)),
                reference_price=reference_price,
            )
            now_ms = refreshed_at_ms
            live_candidate["freshness_validation"] = refreshed
            freshness = refreshed
        else:
            return {"status": "REJECTED", "reason": "LEVERAGE_BRACKET_DID_NOT_STABILIZE"}
        if not sizing or not size or not bracket:
            return lifecycle.reject("LEVERAGE_PREFLIGHT_INCOMPLETE")
        lifecycle.transition("RISK_APPROVED")
        synthetic_fill = {
            "simulation_id": "phase67_" + str(candidate.get("candidate_id")),
            "candidate_id": candidate.get("candidate_id"), "symbol": symbol, "side": side,
            "quantity_filled": size["quantity"], "fill_price": reference_price,
            "fee": size["notional"] * size["fee_rate"], "status": "SIMULATED_FILL",
            "mode": "BINANCE_FUTURES_DEMO_ONLY", "exchange_order_submission": False, "paper_order_submission": False,
        }
        protection = app.state.protective_exit_engine.plan(
            synthetic_fill, stop_loss_pct=stop_pct, take_profit_pct=take_pct,
            price_tick=filters["price_tick"],
        )
        if protection.get("status") != "PROTECTION_PLANNED":
            return lifecycle.reject("PROTECTIVE_PLAN_REJECTED")
        lifecycle.transition("FINAL_REVALIDATION")
        final_quote = await asyncio.wait_for(client.get_book_ticker(symbol), timeout=timeout_seconds)
        final_observed_at_ms = int(time.time() * 1000)
        final_book = app.state.unified_market_data.get_book("binance", symbol)
        final_drift_limit = max(0.05, min(max_drift, float(config.get("candidate_final_price_drift_pct", 0.2))))
        final_freshness = validate_candidate_freshness(
            live_candidate,
            {**final_quote, "observed_at_ms": final_observed_at_ms},
            final_book,
            now_ms=final_observed_at_ms,
            max_price_drift_pct=final_drift_limit,
        )
        if final_freshness.get("valid") is not True:
            return lifecycle.reject(final_freshness.get("reason", "FINAL_CANDIDATE_REVALIDATION_FAILED"))
        # The coordinator is the only owner of durable reservation creation.
        # Derive the same stable identity on every retry; an existing reservation
        # is reconciled, never silently re-submitted.
        candidate_identity = str(candidate.get("candidate_id") or "").strip()
        if not candidate_identity:
            return lifecycle.reject("CANDIDATE_ID_REQUIRED_FOR_IDEMPOTENT_EXECUTION")
        reservation_digest = hashlib.sha256(
            ("BINANCE_FUTURES_DEMO:" + candidate_identity).encode()
        ).hexdigest()
        reserved = {
            "idempotency_key": "phase6_" + reservation_digest[:48],
            "client_order_id": "p6_" + reservation_digest[:24],
        }
        execution = await app.state.demo_order_service.execute_protected_demo_order(
            idempotency_key=reserved["idempotency_key"], client_order_id=reserved["client_order_id"],
            symbol=symbol, side=side, quantity=size["quantity"], entry_price=reference_price,
            stop_loss_price=protection["plan"]["stop_loss_price"],
            take_profit_price=protection["plan"]["take_profit_price"],
            stop_loss_pct=stop_pct, take_profit_pct=take_pct,
            leverage=leverage, equity=equity, limits=limits,
            max_slippage_pct=float(config.get("max_adverse_slippage_pct", 0.25)),
            execution_mode="AUTONOMOUS_DEMO",
            submission_deadline_ms=int(live_candidate["expires_at_ms"]),
        )
        lifecycle.transition("RESERVED")
        lifecycle.transition("ORDER_SUBMITTED")
        reserved["reservation"] = execution.get("reservation")
        audit_persisted = False
        audit_status = str(execution.get("status") or "UNKNOWN").upper()
        audit_persisted = await repository.demo_trade_audit(
            idempotency_key=reserved["idempotency_key"], symbol=symbol, side=side,
            candidate_id=candidate.get("candidate_id"), execution_status=audit_status,
            config_version=operator_control_module.config_version,
            decision_snapshot={"candidate":candidate,"operator_config":config,
                "requested_leverage":requested_leverage,"effective_leverage":leverage,
                "margin_allocation_pct":margin_allocation_pct,
                "available_balance_at_entry":available_balance,
                "binance_max_leverage_for_notional":int(bracket["max_leverage"]),
                "risk_sizing":sizing,"protective_plan":protection,"risk_reservation":reserved,
                "execution":execution,"entry_reference_price":reference_price,"equity_at_entry":equity,
                "captured_at":datetime.now(timezone.utc).isoformat()})
        if execution.get("status") == "PROTECTED":
            lifecycle.transition("PROTECTED")
        else:
            return lifecycle.reject(execution.get("status") or "DEMO_EXECUTION_NOT_PROTECTED")
        return {
            "status": "PROTECTED_DEMO_POSITION" if execution.get("status") == "PROTECTED" else execution.get("status"),
            "mode": "BINANCE_FUTURES_DEMO_ONLY", "candidate_id": candidate.get("candidate_id"),
            "candidate_lifecycle": lifecycle.snapshot(), "freshness_validation": freshness, "final_freshness_validation": final_freshness,
            "requested_leverage": requested_leverage, "effective_leverage": leverage,
            "margin_allocation_pct": margin_allocation_pct,
            "available_balance_at_entry": available_balance,
            "binance_max_leverage_for_notional": int(bracket["max_leverage"]),
            "leverage_fallback_applied": leverage < requested_leverage,
            "risk_sizing": sizing, "risk_reservation": reserved,
            "protective_plan": protection, "execution": execution, "trade_audit_persisted": audit_persisted, "live_execution_enabled": False,
        }
    except (OrderRejected, BinanceDemoError, asyncio.TimeoutError) as exc:
        if lifecycle is not None:
            reason = str(exc).strip()[:200] or (
                "BINANCE_PREFLIGHT_TIMEOUT" if isinstance(exc, asyncio.TimeoutError) else type(exc).__name__
            )
            rejected = lifecycle.reject(reason)
            if isinstance(reserved, dict) and reserved.get("idempotency_key"):
                try:
                    await repository.demo_trade_audit(
                        idempotency_key=reserved["idempotency_key"], symbol=symbol, side=side,
                        candidate_id=candidate.get("candidate_id"), execution_status=str(rejected.get("status") or "REJECTED").upper(),
                        config_version=operator_control_module.config_version,
                        decision_snapshot={"candidate":candidate,"execution_outcome":rejected,
                            "failure_reason":reason,"mode":"BINANCE_FUTURES_DEMO_ONLY",
                            "captured_at":datetime.now(timezone.utc).isoformat()},
                    )
                except Exception as audit_exc:
                    logger.warning("Stage 4 rejection audit persistence failed: %s", type(audit_exc).__name__)
            return rejected
        return {"status": "REJECTED", "reason": str(exc)[:240]}
    except Exception as exc:
        logger.exception("Autonomous Binance Demo execution failed")
        try:
            app.state.demo_risk_ledger.set_kill_switch(True, "AUTONOMOUS_DEMO_EXECUTION_FAILURE")
        except Exception:
            pass
        if lifecycle is not None:
            result = lifecycle.reject(type(exc).__name__, status="HALTED")
            result["risk_kill_switch_requested"] = True
            if isinstance(reserved, dict) and reserved.get("idempotency_key"):
                try:
                    await repository.demo_trade_audit(
                        idempotency_key=reserved["idempotency_key"], symbol=symbol, side=side,
                        candidate_id=candidate.get("candidate_id"), execution_status="HALTED",
                        config_version=operator_control_module.config_version,
                        decision_snapshot={"candidate":candidate,"execution_outcome":result,
                            "failure_reason":type(exc).__name__,"mode":"BINANCE_FUTURES_DEMO_ONLY",
                            "captured_at":datetime.now(timezone.utc).isoformat()},
                    )
                except Exception as audit_exc:
                    logger.warning("Stage 4 halt audit persistence failed: %s", type(audit_exc).__name__)
            return result
        return {"status": "HALTED", "reason": type(exc).__name__, "risk_kill_switch_requested": True}

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.monitoring_service=MonitoringService()
    app.state.database=database
    await database.start()
    set_config_store(database)
    try:
        config_load = await load_persisted_config()
        logger.info("Operator configuration loaded: persisted=%s version=%s", config_load["loaded"], config_load["version"])
    except Exception as exc:
        # Never block backend diagnostics on a config read failure. The defaults
        # remain conservative and Demo execution is independently fail-closed.
        logger.error("Persisted operator config unavailable; safe defaults retained: %s", type(exc).__name__)
    engine=UnifiedMarketDataEngine(); app.state.unified_market_data=engine
    # Momentum Survival runs in its own Render private service. The trading API
    # only proxies authenticated read-only assessments; it never runs research
    # sampling, estimator work, or persistence in the order-routing process.
    app.state.momentum_survival_worker_url = os.getenv("MOMENTUM_SURVIVAL_WORKER_URL", "").rstrip("/")
    app.state.momentum_survival_worker_token = os.getenv("MOMENTUM_SURVIVAL_WORKER_TOKEN", "")
    logger.info("MOMENTUM_SURVIVAL_REMOTE_WORKER_CONFIGURED=%s", bool(app.state.momentum_survival_worker_url and app.state.momentum_survival_worker_token))
    def publish_synced_demo_book(book):
        # Per-symbol feeder publishes only synchronized, fresh sequence books.
        symbol=book.get("symbol","BTCUSDT")
        engine.process("binance", {"topic":f"orderbook.{symbol}","type":"snapshot","data":{
            "s":symbol,"b":book.get("bids",[]),"a":book.get("asks",[]),"u":book.get("last_update_id")}})
    def publish_demo_trade(trade):
        engine.process('binance',trade)
        flow_engine = getattr(app.state, "independent_flow_engine", None)
        if flow_engine is not None:
            flow_engine.record_market_tick(trade)
    feeder=MultiSymbolOrderBookFeeder(on_book=publish_synced_demo_book,on_trade=publish_demo_trade,max_symbols=None); app.state.multi_symbol_feeder=feeder
    app.state.coin_scanner=CoinMarketScanner()
    app.state.opportunity_ranker=OpportunityRanker()
    app.state.imbalance_detector=OrderBookImbalanceDetector()
    app.state.absorption_detector=AbsorptionLiquidityDetector()
    # Separate read-only probe avoids coupling dashboard diagnostics to the runtime detector's history.
    app.state.absorption_live_probe=AbsorptionLiquidityDetector()
    app.state.liquidity_zone_detector=LiquidityZoneDetector()
    # Independent read-only probe: dashboard polling must not mutate runtime breakout history.
    app.state.liquidity_zone_live_probe=LiquidityZoneDetector()
    app.state.trade_flow_momentum_detector=TradeFlowMomentumDetector()
    app.state.market_context_dummy_api=DummyMarketContextAPI()
    app.state.market_regime_context_engine=MarketRegimeContextEngine()
    app.state.risk_management_engine=RiskManagementEngine()
    # Stage 6.1 execution risk is PostgreSQL-backed. SQLite is retained only
    # as a local/test diagnostic fallback and can never enable exchange execution.
    app.state.demo_risk_storage_ready=False
    app.state.demo_risk_storage_provider="unavailable"
    try:
        postgres_ledger=PostgresRiskLedger()
        # Verify both Data API access and the durable singleton before exposing
        # this adapter to the execution coordinator. Any failure stays fail-closed.
        postgres_ledger.kill_switch_status()
        app.state.demo_risk_ledger=postgres_ledger
        app.state.demo_risk_storage_ready=True
        app.state.demo_risk_storage_provider="supabase_postgres"
        logger.info("Stage 6.1 PostgreSQL risk ledger verified")
    except Exception as exc:
        logger.error("Stage 6.1 PostgreSQL risk ledger unavailable; guarded execution remains disabled: %s",type(exc).__name__)
        app.state.demo_risk_ledger=SQLiteRiskLedger()
        app.state.demo_risk_storage_ready=False
        app.state.demo_risk_storage_provider="sqlite_diagnostic_only"
    # Startup reads the durable reservation ledger but does not run the retired
    # account-wide recovery/reconciliation operation or set a global startup halt.
    app.state.demo_order_service=DemoOrderService(risk_ledger=app.state.demo_risk_ledger)
    app.state.exchange_rules_manager = ExchangeRulesManager(
        client=app.state.demo_order_service.client, persistence=repository, refresh_interval_seconds=86400,
    )
    try:
        await app.state.exchange_rules_manager.start()
    except Exception as exc:
        logger.exception("Persistent exchange rules startup initialization failed: %s", type(exc).__name__)
    configure_pressure_execution(
        order_service=app.state.demo_order_service,
        risk_ledger=app.state.demo_risk_ledger,
        storage_ready=app.state.demo_risk_storage_ready and app.state.demo_risk_storage_provider == "supabase_postgres",
        server_execution_enabled=bool(settings.execution_enabled),
    )
    # Independent Flow execution runtime: separate streams and strategy, never wired to the nine-layer engine.
    app.state.independent_flow_engine=IndependentFlowExecutionEngine(app.state.demo_order_service.client, app.state.demo_order_service)
    await app.state.independent_flow_engine.initialize_persistence()
    app.state.flow_control_scheduler=FlowControlScheduler(app.state.independent_flow_engine, app.state.demo_order_service.client, app.state.independent_flow_engine.execution_ledger.path, settings.execution_enabled)
    # Operational kill switch for the automatic Flow schedule. When disabled,
    # saved schedule windows remain intact but cannot start/restart the engine.
    app.state.flow_scheduler_enabled = str(os.getenv("FLOW_SCHEDULER_ENABLED", "true")).strip().lower() in {"1", "true", "yes", "on"}
    if app.state.flow_scheduler_enabled:
        app.state.flow_control_scheduler.start()
        logger.info("FLOW_CONTROL_SCHEDULER_STARTED enabled=true")
    else:
        logger.warning("FLOW_CONTROL_SCHEDULER_DISABLED_BY_ENV enabled=false")
    # The timer worker is process-scoped, not strategy-scoped: stopping Flow/Five-Equation
    # must not stop countdowns for positions already registered from confirmed fills.
    app.state.independent_flow_engine.exchange_timer_executor.start()
    # Percentage closing is a separate account-position monitor. It owns no
    # market scanner subscriptions and does not call Flow/Five-Equation logic.
    app.state.percentage_executor = BinancePercentageExecutor(app.state.demo_order_service.client)
    app.state.percentage_executor.start()
    # Live is a second, isolated runtime. It reuses the exact Flow/Five-Equation
    # and exit implementations but owns its own Binance client, risk database,
    # strategy store, market-data feeder and account-wide Momentum Survival worker.
    # The Demo runtime above is not mutated or rebound when Live is selected.
    live_client = BinanceDemoClient(environment="live")
    live_risk_path = os.getenv("LIVE_RISK_DB_PATH", "data/live-risk-ledger.sqlite3")
    live_risk_mount = os.getenv("LIVE_RISK_STORAGE_MOUNT", "/var/data")
    live_risk_storage_attested = str(os.getenv("LIVE_RISK_STORAGE_PERSISTENT", "false")).strip().lower() in {"1", "true", "yes", "on"}
    live_risk_storage_diagnostics = verify_live_persistent_storage(
        live_risk_path, live_risk_mount, live_risk_storage_attested
    )
    live_risk_storage_ready = bool(live_risk_storage_diagnostics.get("ready"))
    live_risk_ledger = SQLiteRiskLedger(live_risk_path)
    live_order_service = DemoOrderService(client=live_client, risk_ledger=live_risk_ledger)

    async def reconcile_live_exit_event(event: dict[str, Any]):
        result = await live_order_service.process_exit_trade_event(event)
        status = str(result.get("status") or "").upper()
        if status not in {"CLOSED", "RECONCILED", "NO_EXIT_TRADES", "IGNORED"}:
            raise RuntimeError(f"LIVE_EXIT_LEDGER_RECONCILIATION_{status or 'INCOMPLETE'}")
        return result

    live_strategy_store = InMemoryStrategyStore()
    live_flow_engine = IndependentFlowExecutionEngine(
        live_client, live_order_service, persistence=live_strategy_store
    )
    live_flow_engine.exchange_timer_executor.on_position_closed = reconcile_live_exit_event
    await live_flow_engine.initialize_persistence()
    live_flow_engine.exchange_timer_executor.start()
    live_percentage_executor = BinancePercentageExecutor(
        live_client, on_position_closed=reconcile_live_exit_event
    )
    live_percentage_executor.start()
    async def reconcile_live_after_private_stream(reason: str):
        result = await reconcile_live_runtime(live_order_service)
        app.state.live_startup_reconciliation = result
        if result.get("complete") is not True:
            try:
                live_risk_ledger.set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
            except Exception:
                logger.exception("LIVE_RECONCILIATION_KILL_SWITCH_PERSIST_FAILED reason=%s", reason)
        return result

    live_momentum_executor = IndependentMomentumSurvivalExecutor(
        live_client, on_reconcile=reconcile_live_after_private_stream,
        on_position_closed=reconcile_live_exit_event,
    )
    live_momentum_feeder = MultiSymbolOrderBookFeeder(
        on_book=live_momentum_executor.ingest_book,
        on_trade=live_momentum_executor.ingest_trade,
        max_symbols=max(1, min(800, int(os.getenv("MOMENTUM_SURVIVAL_MAX_SYMBOLS", "800")))),
        environment="live",
    )
    live_momentum_executor.feeder = live_momentum_feeder
    await live_momentum_feeder.set_symbols([])
    app.state.live_client = live_client
    app.state.live_risk_ledger = live_risk_ledger
    app.state.live_risk_storage_provider = "sqlite_persistent_volume" if live_risk_storage_ready else "sqlite_persistence_unverified"
    app.state.live_risk_storage_ready = live_risk_storage_ready
    app.state.live_risk_storage_diagnostics = live_risk_storage_diagnostics
    # Live Flow entries now pass through the isolated Live order service:
    # durable reservation -> submission boundary -> authoritative Binance fills
    # -> fill-based risk rebasing -> registered and independently verified SL/TP.
    # Momentum/software exits feed the same service's authoritative FIFO exit
    # fill and commission allocator. Storage and reconciliation gates remain
    # independent and must still pass before the API can authorize an order.
    app.state.live_risk_lifecycle_integrated = True
    app.state.live_risk_db_path = live_risk_path
    app.state.live_order_service = live_order_service
    app.state.live_strategy_store = live_strategy_store
    app.state.live_flow_engine = live_flow_engine
    app.state.live_percentage_executor = live_percentage_executor
    app.state.live_momentum_executor = live_momentum_executor
    app.state.live_momentum_feeder = live_momentum_feeder
    # Live is an opt-in runtime. When the Live execution gate is off, do not
    # contact production Binance at startup: Demo deployments must not consume
    # the shared Render IP's production REST quota or attempt a Live listenKey
    # with absent/unused Live credentials. The Live objects remain available
    # for status/configuration, but their account reconciliation and private
    # stream are started only after Live execution is explicitly enabled.
    live_credentials_configured = bool(live_client.api_key and (
        live_client.api_secret or live_client.auth_type in {"ed25519", "rsa"}
    ))
    if settings.live_execution_enabled and live_credentials_configured:
        app.state.live_startup_reconciliation = await reconcile_live_runtime(live_order_service)
        logger.info(
            "LIVE_STARTUP_RECONCILIATION status=%s complete=%s",
            app.state.live_startup_reconciliation.get("status"),
            app.state.live_startup_reconciliation.get("complete"),
        )
        live_momentum_executor.start()
    else:
        app.state.live_startup_reconciliation = {
            "status": "SKIPPED",
            "complete": False,
            "reason": (
                "LIVE_EXECUTION_DISABLED" if not settings.live_execution_enabled
                else "LIVE_CREDENTIALS_NOT_CONFIGURED"
            ),
        }
        logger.info(
            "LIVE_STARTUP_BINANCE_ACCESS_SKIPPED enabled=%s credentials_configured=%s",
            settings.live_execution_enabled, live_credentials_configured,
        )
    logger.info(
        "LIVE_RUNTIME_INITIALIZED enabled=%s credentials_configured=%s risk_store=%s",
        settings.live_execution_enabled, live_credentials_configured,
        app.state.live_risk_storage_provider,
    )
    # Momentum Survival runs in this same API process, alongside the timer
    # executor. This avoids a separate idle-prone Free web-service lifecycle.
    # It owns a separate Binance client, private user stream and position-scoped
    # market-data feeder; it never shares or mutates the scanner's subscriptions.
    momentum_client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
    momentum_executor = IndependentMomentumSurvivalExecutor(momentum_client)
    momentum_feeder = MultiSymbolOrderBookFeeder(
        on_book=momentum_executor.ingest_book,
        on_trade=momentum_executor.ingest_trade,
        max_symbols=max(1, min(800, int(os.getenv("MOMENTUM_SURVIVAL_MAX_SYMBOLS", "800")))),
    )
    momentum_executor.feeder = momentum_feeder
    app.state.momentum_survival_executor = momentum_executor
    app.state.momentum_survival_executor_feeder = momentum_feeder
    app.state.momentum_survival_executor_client = momentum_client
    await momentum_feeder.set_symbols([])
    momentum_executor.start()
    logger.info(
        "MOMENTUM_SURVIVAL_MAIN_API_RUNTIME_STARTED enabled=%s",
        momentum_executor.enabled,
    )
    # Read-only operator preview has a dedicated Binance REST pool. Scanner,
    # market-data and order-lifecycle traffic must not consume its connections.
    # It shares credentials/host configuration, but never submits orders.
    app.state.demo_preview_service=DemoOrderService(
        client=BinanceDemoClient(base_url=app.state.demo_order_service.client.base_url),
        risk_ledger=app.state.demo_risk_ledger,
    )
    async def warm_binance_demo_preflight():
        try:
            await app.state.demo_order_service.client.warm_preflight()
        except Exception as exc:
            # Warmup is an optimisation only. A cold cache still performs the
            # same authoritative checks and remains fail-closed at execution.
            logger.warning("BINANCE_DEMO_PREFLIGHT_WARMUP_FAILED error=%s", type(exc).__name__)
        if app.state.demo_risk_storage_ready and app.state.demo_risk_storage_provider == "supabase_postgres":
            try:
                await app.state.demo_order_service.reconcile_unknown_protections()
            except Exception:
                logger.exception("Initial targeted Demo protection verification failed; unresolved protection remains fail-closed")
    app.state.binance_demo_preflight_warm_task=asyncio.create_task(warm_binance_demo_preflight())
    try:
        active_rows=app.state.demo_risk_ledger.get_open_positions()
        unprotected=[]
        for row in active_rows:
            try:
                filled=float(row.get("filled_quantity") or 0)
            except (TypeError,ValueError,OverflowError):
                filled=0.0
            if filled>1e-12:
                coverage=app.state.demo_order_service.protection_status(str(row.get("idempotency_key") or ""))
                if coverage.get("protected") is not True:
                    unprotected.append(str(row.get("symbol") or "UNKNOWN"))
        current_kill=app.state.demo_risk_ledger.kill_switch_status()
        if unprotected and current_kill.get("active") is not True:
            app.state.demo_risk_ledger.set_kill_switch(True,"STARTUP_UNPROTECTED_RESERVATION")
            current_kill=app.state.demo_risk_ledger.kill_switch_status()
        legacy_reconciliation_reasons={
            "STARTUP_RECONCILIATION_REQUIRED",
            "RESTART_RECONCILIATION_INCOMPLETE",
            "STARTUP_RECONCILIATION_NOT_COMPLETED",
            "STARTUP_EXCHANGE_RECONCILIATION_FAILED",
            "BINANCE_DEMO_RECONCILIATION_INCOMPLETE",
            "PHASE68_MANUAL_RECONCILIATION_INCOMPLETE",
        }
        if current_kill.get("active") is True and current_kill.get("reason") in legacy_reconciliation_reasons and not unprotected:
            app.state.demo_risk_ledger.set_kill_switch(False,"LEGACY_GLOBAL_RECONCILIATION_RETIRED")
            logger.info("Cleared legacy global-reconciliation-only halt after durable reservation/protection checks")
        app.state.demo_risk_recovery={
            "recovered":True,
            "requires_reconciliation":False,
            "active_reservations":active_rows,
            "unprotected_positions":sorted(set(unprotected)),
            "kill_switch_active":app.state.demo_risk_ledger.kill_switch_status().get("active"),
            "global_reconciliation":{"status":"RETIRED"},
        }
    except Exception:
        # A failed durable-ledger/protection read remains fail-closed. No
        # account-wide Binance REST reconciliation is attempted.
        logger.exception("Durable reservation state unavailable during startup")
        raise
    async def handle_private_stream_disconnect():
        # Private-stream loss is an independent execution-safety condition.
        # It must not invoke the retired account-wide reconciliation process.
        current_runtime = getattr(app.state, "autonomous_paper_runtime", None)
        try:
            if current_runtime is not None and current_runtime.status().get("state") != "STOPPED":
                app.state.demo_risk_ledger.set_kill_switch(True, "BINANCE_USER_STREAM_DISCONNECTED")
                logger.warning("Binance Demo private stream disconnected; autonomous entries halted without global reconciliation")
        except Exception:
            logger.exception("Could not persist private-stream disconnect halt; entry execution remains fail-closed")

    async def process_private_order_event(event: dict):
        # Process the exact order/fill first, then run a coalesced authoritative
        # account snapshot. A private event is never itself treated as proof of
        # position or protection state.
        result = await app.state.demo_order_service.process_private_order_event(event)
        try:
            snapshot = await app.state.demo_order_service.reconcile_account_snapshot()
            app.state.demo_account_reconciliation = snapshot
            if snapshot.get("status") != "COMPLETE":
                logger.error("DEMO_ACCOUNT_RECONCILIATION_INCOMPLETE event=%s unresolved=%s",
                             str(event.get("e") or "UNKNOWN"), snapshot.get("unresolved", [])[:20])
        except Exception:
            logger.exception("Event-triggered Demo account reconciliation failed; entries remain fail-closed")
        return result

    app.state.binance_user_data_monitor = BinanceDemoUserDataMonitor(
        client=app.state.demo_order_service.client,
        on_event=process_private_order_event,
        on_disconnect=handle_private_stream_disconnect,
    )
    app.state.phase6_risk_engine=Phase6RiskEngine(ledger=app.state.demo_risk_ledger)
    # Retire the legacy account-wide startup reconciliation. The reservation-
    # scoped order lifecycle remains active in DemoOrderService.
    app.state.demo_risk_reconciliation={"status":"RETIRED","complete":None,"reason":"ORDER_SCOPED_LIFECYCLE_IS_AUTHORITATIVE"}

    # Historical breach resolution remains available through its authenticated,
    # explicit operator endpoint; it is not part of startup reconciliation.

    app.state.paper_trading_engine=PaperTradingEngine()
    app.state.trade_management_engine=TradeManagementEngine()
    app.state.entry_simulator=EntrySimulator()
    app.state.protective_exit_engine=ProtectiveExitEngine()
    position_store=app.state.demo_risk_ledger if app.state.demo_risk_storage_ready else None
    app.state.position_manager=PositionManager(store=position_store)
    persistence_worker=PaperPersistenceWorker(repository)
    app.state.paper_persistence_worker=persistence_worker
    recovered=await persistence_worker.restore_state(app.state.paper_trading_engine)
    app.state.paper_state_recovered=recovered
    persisted_halt=persistence_worker.risk_control_state
    if persisted_halt.get("active"):
        try:
            persistent_toggle=app.state.demo_risk_ledger.kill_switch_status()
            if persistent_toggle.get("enabled",True):
                app.state.risk_management_engine.set_kill_switch(True,persisted_halt.get("reason") or "PERSISTED_EMERGENCY_HALT")
                app.state.demo_risk_ledger.set_kill_switch(True,persisted_halt.get("reason") or "PERSISTED_EMERGENCY_HALT")
            else:
                app.state.risk_management_engine.set_kill_switch(False,"PERSISTENT_KILL_SWITCH_DISABLED_BY_OPERATOR")
        except Exception:
            # If the operator setting cannot be verified, retain the conservative
            # legacy halt rather than silently clearing an unknown state.
            app.state.risk_management_engine.set_kill_switch(True,persisted_halt.get("reason") or "PERSISTED_EMERGENCY_HALT")
    set_persistence_enqueue(persistence_worker.enqueue)
    await persistence_worker.start()
    app.state.backtesting_engine=BacktestEngine()
    validation_session=ControlledPaperSession({"enabled":False}); app.state.controlled_paper_session=validation_session
    decision_engine=NineLayerDecisionEngine(operator_control_state["config"]); app.state.nine_layer_decision_engine=decision_engine

    async def load_binance_demo_runtime_risk_snapshot():
        """Read authenticated Demo account/positions plus durable risk-ledger state once per scan."""
        if not app.state.demo_risk_storage_ready or app.state.demo_risk_storage_provider != "supabase_postgres":
            raise RuntimeError("VERIFIED_BINANCE_DEMO_RISK_LEDGER_REQUIRED")
        client=app.state.demo_order_service.client
        account=await client.get_account()
        exchange_positions=await client.get_position_risk()
        ledger_state=await asyncio.to_thread(app.state.demo_risk_ledger.status)
        reservations=ledger_state.get("reservations",[]) if isinstance(ledger_state,dict) else []
        closed_rows=ledger_state.get("closed_trades",[]) if isinstance(ledger_state,dict) else []
        closed_rows=sorted((row for row in closed_rows if isinstance(row,dict)),key=lambda row:int(row.get("closed_ms") or 0))
        active_by_symbol={}
        for row in reservations:
            if isinstance(row,dict):
                active_by_symbol.setdefault(str(row.get("symbol","")).upper(),[]).append(row)
        positions={}
        for row in exchange_positions:
            if not isinstance(row,dict):
                continue
            symbol=str(row.get("symbol","")).upper()
            try:
                amount=float(row.get("positionAmt",0))
                entry=float(row.get("entryPrice",0))
            except (TypeError,ValueError,OverflowError):
                continue
            if not math.isfinite(amount) or abs(amount)<=1e-12:
                continue
            reservations_for_symbol=active_by_symbol.get(symbol,[])
            reservation=next((x for x in reversed(reservations_for_symbol) if str(x.get("status","")).upper() in {"OPEN","PARTIAL"}),None)
            try:
                stop=float(reservation.get("stop_loss_price",0)) if reservation else 0.0
            except (TypeError,ValueError,OverflowError):
                stop=0.0
            positions[symbol]={
                "entry_price":entry,"stop_loss_price":stop,"quantity":abs(amount),
                "side":"long" if amount>0 else "short",
            }
        closed_trades=[]
        orders=[]
        for row in closed_rows:
            if not isinstance(row,dict):
                continue
            closed_ms=row.get("closed_ms")
            closed_trades.append({"net_pnl":row.get("net_pnl"),"closed_at_ms":closed_ms})
            orders.append({"status":"FILLED","created_at_ms":closed_ms,"symbol":str(row.get("symbol","")).upper()})
        for row in reservations:
            if not isinstance(row,dict):
                continue
            orders.append({"status":str(row.get("status","")).upper(),"created_at_ms":row.get("created_ms"),"symbol":str(row.get("symbol","")).upper(),"side":str(row.get("side","")).upper()})
        wallet=float(account.get("totalWalletBalance",0))
        margin=float(account.get("totalMarginBalance",wallet))
        equity=margin if math.isfinite(margin) and margin>0 else wallet
        if not math.isfinite(equity) or equity<=0 or not math.isfinite(wallet) or wallet<=0:
            raise RuntimeError("BINANCE_DEMO_EQUITY_UNAVAILABLE")
        return {
            "account_equity":equity,"risk_limit_basis_equity":wallet,
            "positions":positions,"closed_trades":closed_trades,"orders":orders,
            "fee_rate":0.0004,"observed_at_ms":int(time.time()*1000),
        }

    runtime=AutonomousPaperRuntime(app.state.coin_scanner,app.state.paper_trading_engine,operator_control_state["config"],operator_control_state["watchlist"],market_data=app.state.unified_market_data,feeder=app.state.multi_symbol_feeder,imbalance=app.state.imbalance_detector,absorption=app.state.absorption_detector,zones=app.state.liquidity_zone_detector,trade_flow=app.state.trade_flow_momentum_detector,risk_engine=app.state.risk_management_engine,decision_engine=decision_engine,repository=repository,validation_session=validation_session,demo_execution_callback=execute_autonomous_demo_candidate,demo_account_provider=load_binance_demo_runtime_risk_snapshot); app.state.autonomous_paper_runtime=runtime
    # Expose the durable Demo execution ledger and startup reconciliation to the
    # guarded operator reset path; runtime risk uses the authenticated Demo account.
    runtime.demo_risk_ledger=app.state.demo_risk_ledger
    runtime.demo_user_stream_monitor=app.state.binance_user_data_monitor
    runtime.demo_risk_storage_ready=app.state.demo_risk_storage_ready
    runtime.demo_execution_server_enabled=bool(settings.execution_enabled)
    set_runtime(runtime)
    callback=lambda exchange,payload: engine.process(exchange,payload)
    manager=ExchangeConnectionManager([
        # Keep the live Binance public adapter disabled: Binance Demo depth is
        # supplied by MultiSymbolOrderBookFeeder and shares the same normalized
        # exchange key. Mixing live depth into that key would contaminate Demo signals.
        BinancePublicAdapter(enabled=False,symbol="BTCUSDT",on_message=callback),
        BybitPublicAdapter(enabled=False,symbol=settings.bybit_public_symbol,on_message=callback),
        DeltaPublicAdapter(enabled=False,symbol=settings.delta_public_symbol,on_message=callback),
    ])
    app.state.exchange_manager=manager
    absorption_probe_task=None
    cooldown_watchdog_task=None
    unknown_protection_task=None
    async def run_absorption_probe():
        # Read-only BTCUSDT probe. This continues even when the decision engine is stopped,
        # allowing us to verify Demo aggTrade ingestion and Layer 2 scoring independently.
        while True:
            await asyncio.sleep(20)
            probe_book=engine.get_book("binance","BTCUSDT")
            probe_trades=engine.get_recent_trades("binance","BTCUSDT",500)
            if probe_book is None:
                logger.info("L2_ABSORPTION_PROBE symbol=BTCUSDT score_available=False reason=NO_NORMALIZED_BOOK buffered_trades=%s",len(probe_trades))
                continue
            try:
                result=app.state.absorption_live_probe.analyze(probe_book,probe_trades,lookback_seconds=15)
                metrics=result.get("metrics",{})
                logger.info(
                    "L2_ABSORPTION_PROBE symbol=BTCUSDT score_available=%s reason=%s progress_source=%s "
                    "classification=%s valid_trades=%s buffered_trades=%s buy_qty=%s sell_qty=%s buy_score=%s sell_score=%s",
                    result.get("score_available"),result.get("score_reason"),result.get("progress_source"),
                    result.get("classification"),result.get("trade_count",0),len(probe_trades),
                    metrics.get("aggressive_buy_quantity"),metrics.get("aggressive_sell_quantity"),
                    metrics.get("buy_absorption_score"),metrics.get("sell_absorption_score"),
                )
            except ValueError as exc:
                logger.info("L2_ABSORPTION_PROBE symbol=BTCUSDT score_available=False reason=%s buffered_trades=%s",str(exc),len(probe_trades))
    try:
        await feeder.start(operator_control_state["watchlist"]); await manager.start()
        if app.state.demo_risk_storage_ready and getattr(app.state.demo_order_service.client, "api_key", None) and getattr(app.state.demo_order_service.client, "api_secret", None):
            await app.state.binance_user_data_monitor.start()

        # Restore only an unexpired session that the operator explicitly
        # started. Durable PostgreSQL ledger recovery and market-data startup
        # remain prerequisites; retired account-wide REST reconciliation is
        # not part of scanner/runtime restoration.
        app.state.runtime_recovery = {"attempted": False, "restored": False, "reason": "NO_ACTIVE_PERSISTED_SESSION"}
        try:
            saved_session = await repository.load_runtime_session()
            if isinstance(saved_session, dict) and saved_session.get("active") is True:
                app.state.runtime_recovery = {"attempted": True, "restored": False, "reason": "DURABLE_LEDGER_AND_SESSION_VALIDATION"}
                durable_risk_ready = (
                    app.state.demo_risk_storage_ready is True
                    and app.state.demo_risk_storage_provider == "supabase_postgres"
                )
                # Without a verified durable risk ledger, restore only the
                # read-only scanner/decision path. Shadow mode never starts
                # Stage 4 workers and cannot enqueue exchange orders.
                restored = await runtime.restore_session(saved_session, shadow_only=not durable_risk_ready)
                if restored:
                    runtime_mode = "DEMO_EXECUTION_CAPABLE" if durable_risk_ready else "SHADOW_ONLY"
                    app.state.runtime_recovery = {"attempted": True, "restored": True,
                        "reason": None if durable_risk_ready else "DURABLE_RISK_LEDGER_UNAVAILABLE_SHADOW_ONLY",
                        "runtime_mode": runtime_mode,
                        "expires_at": runtime.status().get("run_expires_at")}
                    await repository.save_runtime_session(runtime.session_snapshot(), status="running")
                    logger.info("Restored operator-authorized runtime session runtime_mode=%s", runtime_mode)
                else:
                    app.state.runtime_recovery = {"attempted": True, "restored": False, "reason": "SESSION_EXPIRED_OR_INVALID"}
                    await repository.save_runtime_session({"active": False, "state": "STOPPED",
                        "reason": "SESSION_EXPIRED_OR_INVALID", "mode": "BINANCE_FUTURES_DEMO_ONLY"}, status="stopped")
        except Exception as recovery_exc:
            # Never clear a kill switch or bypass durable-ledger, account-risk,
            # order-idempotency or protection checks to resume. A blocked
            # recovery is visible in logs and stays stopped.
            app.state.runtime_recovery = {"attempted": True, "restored": False, "reason": str(recovery_exc)[:180]}
            logger.error("Automatic runtime recovery blocked; scanner remains stopped: %s", str(recovery_exc)[:180])
            # Preserve the original active intent. A transient storage or
            # reconciliation failure must not silently erase the operator's
            # unexpired session; execution remains blocked by independent gates.

        runtime.restart_recovery_status = app.state.runtime_recovery
        async def run_consecutive_loss_cooldown_watchdog():
            # Run independently of the scanner so a stopped runtime still
            # releases an expired, verified three-minute consecutive-loss cooldown.
            while True:
                await asyncio.sleep(10)
                if app.state.demo_risk_storage_ready and app.state.demo_risk_storage_provider == "supabase_postgres":
                    try:
                        await asyncio.to_thread(runtime._demo_risk_status)
                    except Exception:
                        logger.exception("Consecutive-loss cooldown watchdog check failed; persistent lock remains fail-closed")
        async def run_unknown_protection_recovery():
            # REST fallback covers missed/disconnected private-stream events.
            # The account snapshot is read-only: no order replacement, no auto-
            # close, and no automatic kill-switch clearing.
            while True:
                await asyncio.sleep(30)
                if app.state.demo_risk_storage_ready and app.state.demo_risk_storage_provider == "supabase_postgres":
                    try:
                        snapshot = await app.state.demo_order_service.reconcile_account_snapshot()
                        app.state.demo_account_reconciliation = snapshot
                        if snapshot.get("status") != "COMPLETE":
                            logger.error("Periodic Demo account reconciliation incomplete: %s", snapshot.get("unresolved", [])[:20])
                    except Exception:
                        logger.exception("Periodic Demo account reconciliation failed; unresolved state remains fail-closed")
        unknown_protection_task=asyncio.create_task(run_unknown_protection_recovery())
        cooldown_watchdog_task=asyncio.create_task(run_consecutive_loss_cooldown_watchdog())
        absorption_probe_task=asyncio.create_task(run_absorption_probe())
        app.state.monitoring_service.record('INFO','startup_complete',{'exchange_adapters':0,'primary_market_data':'BINANCE_FUTURES_DEMO','supabase_connected':database.connected})
        await repository.engine_state(mode='BINANCE_FUTURES_DEMO_ONLY',status='running',execution_enabled=bool(settings.execution_enabled),state={'server_demo_execution_enabled':bool(settings.execution_enabled),'operator_demo_auto_execution_enabled':bool(operator_control_state['config'].get('demo_auto_execution_enabled') is True and operator_control_state['config'].get('entry_mode') == 'AUTONOMOUS_DEMO'),'live_execution_enabled':False})
        await repository.system_log('INFO','Backend startup completed','lifecycle',{'database_connected':database.connected,'mode':'BINANCE_FUTURES_DEMO_ONLY'})
        yield
    except Exception as exc:
        app.state.monitoring_service.record('ERROR','startup_or_runtime_error',{'error_type':type(exc).__name__})
        logger.exception('Application lifecycle error')
        raise
    finally:
        # Tear down Live-owned tasks and clients independently of Demo shutdown.
        try: await app.state.live_flow_engine.close()
        except Exception: logger.exception("Live Flow runtime shutdown error")
        try: await app.state.live_flow_engine.exchange_timer_executor.stop()
        except Exception: logger.exception("Live timer executor shutdown error")
        try: await app.state.live_percentage_executor.stop()
        except Exception: logger.exception("Live percentage executor shutdown error")
        try: await app.state.live_momentum_executor.stop()
        except Exception: logger.exception("Live Momentum Survival shutdown error")
        try: await app.state.live_momentum_feeder.stop()
        except Exception: logger.exception("Live market-data feeder shutdown error")
        try: app.state.live_risk_ledger.close()
        except Exception: logger.exception("Live risk ledger shutdown error")
        try: await app.state.live_client.aclose()
        except Exception: logger.exception("Live Binance client shutdown error")
        try:
            await app.state.momentum_survival_executor.stop()
        except Exception:
            logger.exception("Momentum Survival Executor shutdown error")
        try:
            await app.state.momentum_survival_executor_feeder.stop()
        except Exception:
            logger.exception("Momentum Survival market-data feeder shutdown error")
        try:
            await app.state.momentum_survival_executor_client.aclose()
        except Exception:
            logger.exception("Momentum Survival Binance client shutdown error")
        try: await app.state.flow_control_scheduler.stop()
        except Exception: logger.exception("Flow control scheduler shutdown failed")
        try: await app.state.independent_flow_engine.exchange_timer_executor.stop()
        except Exception: logger.exception("Independent exchange timer shutdown error")
        try: await app.state.percentage_executor.stop()
        except Exception: logger.exception("Independent percentage executor shutdown error")
        try: await app.state.binance_user_data_monitor.stop()
        except Exception: logger.exception("Binance Demo User Data Stream shutdown error")
        if unknown_protection_task is not None:
            unknown_protection_task.cancel()
            try: await unknown_protection_task
            except asyncio.CancelledError: pass
        if absorption_probe_task is not None:
            absorption_probe_task.cancel()
            try: await absorption_probe_task
            except asyncio.CancelledError: pass
        if cooldown_watchdog_task is not None:
            cooldown_watchdog_task.cancel()
            try: await cooldown_watchdog_task
            except asyncio.CancelledError: pass
        try: await persistence_worker.stop()
        except Exception: logger.exception('Paper persistence worker shutdown error')
        try: await repository.engine_state(mode='BINANCE_FUTURES_DEMO_ONLY',status='stopped',execution_enabled=bool(settings.execution_enabled),state={'server_demo_execution_enabled':bool(settings.execution_enabled),'operator_demo_auto_execution_enabled':bool(operator_control_state['config'].get('demo_auto_execution_enabled') is True and operator_control_state['config'].get('entry_mode') == 'AUTONOMOUS_DEMO'),'live_execution_enabled':False})
        except Exception: logger.exception('Supabase engine-state shutdown update error')
        try: await repository.system_log('INFO','Backend shutdown initiated','lifecycle',{'mode':'BINANCE_FUTURES_DEMO_ONLY'})
        except Exception: logger.exception('Supabase shutdown log error')
        try: await database.write_heartbeat('offline', {'shutdown': True})
        except Exception: logger.exception('Supabase shutdown heartbeat error')
        try:
            if hasattr(app.state.demo_risk_ledger,"close"):
                app.state.demo_risk_ledger.close()
        except Exception: logger.exception("Demo risk ledger shutdown error")
        try: await database.close()
        except Exception: logger.exception('Supabase client shutdown error')
        try: await runtime.stop()
        except Exception: logger.exception("Autonomous runtime shutdown error")
        try:
            await app.state.demo_preview_service.client.aclose()
        except Exception: logger.exception("Binance Demo preview HTTP connection-pool shutdown error")
        try: await app.state.exchange_rules_manager.stop()
        except Exception: logger.exception('Exchange rules manager shutdown error')
        try:
            await app.state.demo_order_service.client.aclose()
        except Exception: logger.exception("Binance Demo execution HTTP connection-pool shutdown error")
        try: await pressure_scalper_service.stop()
        except Exception: logger.exception("Pressure Scalper shutdown error")
        try: await order_flow_monitor.stop()
        except Exception: logger.exception("Order-flow monitor shutdown error")
        try: await manager.stop()
        except Exception: logger.exception('Exchange manager shutdown error')
        try: await feeder.stop()
        except Exception: logger.exception('Multi-symbol feeder shutdown error')

app=FastAPI(title="OrderFlow Scalper API",description="Multi-exchange public market-data and Binance demo execution backend",version="0.5.0",lifespan=lifespan)
allowed_origins=list(dict.fromkeys([origin.strip() for origin in os.getenv("FRONTEND_ORIGINS","https://orderflow-scalper-ivory.vercel.app").split(",") if origin.strip()] + ["https://orderflow-scalper-ui.onrender.com"]))
app.add_middleware(CORSMiddleware,allow_origins=allowed_origins,allow_methods=["GET","POST","PUT","OPTIONS"],allow_headers=["Content-Type","X-Control-Token"])
@app.middleware("http")
async def request_monitoring(request, call_next):
    started=time.perf_counter()
    try:
        response=await call_next(request)
        duration_ms=(time.perf_counter()-started)*1000
        if hasattr(app.state,"monitoring_service"):
            app.state.monitoring_service.record("ERROR" if response.status_code>=500 else "INFO","http_request",{"method":request.method,"path":request.url.path,"status_code":response.status_code,"duration_ms":round(duration_ms,2)})
        if response.status_code>=500:
            logger.error("HTTP %s %s returned %s",request.method,request.url.path,response.status_code)
            await repository.system_log("ERROR","HTTP request returned server error","http",{"method":request.method,"path":request.url.path,"status_code":response.status_code,"duration_ms":round(duration_ms,2)})
        return response
    except Exception as exc:
        if hasattr(app.state,"monitoring_service"):
            app.state.monitoring_service.record("ERROR","request_exception",{"method":request.method,"path":request.url.path,"error_type":type(exc).__name__})
        logger.exception("Unhandled request exception")
        await repository.system_log("ERROR","Unhandled request exception","http",{"method":request.method,"path":request.url.path,"error_type":type(exc).__name__})
        raise


class RiskSizingRequest(BaseModel):
    symbol:str=Field(default="UNKNOWN",min_length=1,max_length=30)
    account_equity:float=Field(gt=0)
    entry_price:float=Field(gt=0)
    stop_loss_price:float=Field(gt=0)
    side:str
    risk_per_trade_pct:float|None=Field(default=None,ge=0.01,le=5)
    leverage:float=Field(default=1.0,ge=1,le=5)
    max_position_notional_pct:float|None=Field(default=None,ge=1,le=100)
class PortfolioRiskRequest(BaseModel):
    account_equity:float=Field(gt=0)
    daily_realized_loss:float=Field(default=0,ge=0)
    open_risk:float=Field(default=0,ge=0)
    open_positions:int=Field(default=0,ge=0)
    consecutive_losses:int=Field(default=0,ge=0)
    risk_per_trade_pct:float|None=Field(default=None,ge=0.01,le=5)
class PaperOrderRequest(BaseModel):
    symbol:str=Field(min_length=1,max_length=30)
    side:str
    quantity:float=Field(gt=0)
    price:float=Field(gt=0)
    leverage:float=Field(default=1.0,ge=1,le=5)
    stop_loss_price:float|None=Field(default=None,gt=0)
    take_profit_price:float|None=Field(default=None,gt=0)
    tsl_enabled:bool=False
    tsl_distance_pct:float|None=Field(default=None,gt=0,lt=100)
    ttp_enabled:bool=False
    ttp_activation_pct:float|None=Field(default=None,gt=0,lt=100)
    ttp_trail_pct:float|None=Field(default=None,gt=0,lt=100)
class PhaseDManagementEvaluationRequest(BaseModel):
    position: dict[str, Any]
    market: dict[str, Any]
    config: dict[str, Any] = Field(default_factory=dict)
    now_seconds: float | None = None

class PaperManagementRequest(BaseModel):
    stop_loss_price:float|None=None
    take_profit_price:float|None=None
    tsl_enabled:bool|None=None
    tsl_distance_pct:float|None=None
    ttp_enabled:bool|None=None
    ttp_activation_pct:float|None=None
    ttp_trail_pct:float|None=None
class PaperMarkPriceRequest(BaseModel):
    symbol:str=Field(min_length=1,max_length=30)
    price:float=Field(gt=0)
class PaperCloseRequest(BaseModel):
    price:float=Field(gt=0)
class PaperResetRequest(BaseModel):
    initial_equity:float=Field(gt=0)
class BacktestCandle(BaseModel):
    timestamp: str | int | float | None = None
    open: float=Field(gt=0)
    high: float=Field(gt=0)
    low: float=Field(gt=0)
    close: float=Field(gt=0)
class BacktestRunRequest(BaseModel):
    candles:list[BacktestCandle]
    config:dict[str,Any]={}
class DemoOrderRequest(BaseModel):
    symbol:str=Field(default="BTCUSDT",min_length=3,max_length=20)
    side:str
    quantity:float=Field(gt=0)
    stop_loss_price:float|None=Field(default=None,gt=0)
    take_profit_price:float|None=Field(default=None,gt=0)
    leverage:float=Field(default=1.0,ge=1,le=5)
    idempotency_key:str|None=Field(default=None,min_length=1,max_length=128)
class Phase6DemoExecutionRequest(BaseModel):
    candidate: dict[str, Any]
    stop_loss_pct: float = Field(default=1.0, gt=0, lt=50)
    take_profit_pct: float = Field(default=1.5, gt=0, lt=100)
    leverage: int = Field(default=1, ge=1, le=5)
    requested_quantity: float | None = Field(default=None, gt=0)

class ManualDemoExecutionRequest(BaseModel):
    symbol: str = Field(min_length=3, max_length=20, pattern=r"^[A-Z0-9]{3,20}$")
    side: str
    # Amount is the operator's intended isolated margin budget in USDT.
    amount_usdt: float = Field(gt=0, le=1000000000)
    order_type: str = "MARKET"
    stop_loss_pct: float = Field(gt=0.01, le=50)
    take_profit_pct: float = Field(gt=0.01, le=100)
    # Manual research path permits requests up to 20x; effective leverage is still
    # clamped by the symbol/notional Binance bracket and independent risk sizing.
    leverage: int = Field(default=1, ge=1, le=20)
    confirm_demo_only: bool = False
    enforce_single_position_notional: bool = False
    enforce_total_exposure: bool = False

class ManualDemoExecutionBatchRequest(BaseModel):
    # Orders are submitted sequentially through the same guarded route as the Test panel.
    orders: list[ManualDemoExecutionRequest] = Field(min_length=1, max_length=10)

class Phase6DemoCloseRequest(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=128)
    close_client_order_id: str | None = Field(default=None, min_length=1, max_length=36)

class DemoRiskKillSwitchRequest(BaseModel):
    active:bool
    reason:str=Field(default="OPERATOR_DEMO_RISK_HALT",max_length=160)
class DemoRiskResetRequest(BaseModel):
    confirm_reset:bool=False
class DemoRiskBreachResolutionRequest(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=128)
    resolution_notes: str = Field(min_length=10, max_length=2000)

@app.get("/")
async def root():
    return {"application":"OrderFlow Scalper","status":"running","mode":"BINANCE_FUTURES_DEMO","demo_execution_enabled":settings.execution_enabled}
@app.get("/health")
async def health():
    payload=app.state.monitoring_service.health()
    ledger=getattr(app.state,"demo_risk_ledger",None)
    try:
        kill=ledger.kill_switch_status() if ledger is not None else {"active":True}
        storage_ready=bool(getattr(app.state,"demo_risk_storage_ready",False))
        provider=getattr(app.state,"demo_risk_storage_provider","unavailable")
        kill_active=bool(kill.get("active",True))
    except Exception:
        storage_ready=False
        provider="unavailable"
        kill_active=True
    payload["stage6_1"]={
        "risk_storage_provider":provider,
        "risk_storage_ready":storage_ready,
        "kill_switch_active":kill_active,
        "demo_execution_enabled":bool(settings.execution_enabled),
        "demo_execution_allowed":bool(storage_ready and settings.execution_enabled and not kill_active),
    }
    return payload

@app.get("/api/database/status")
async def database_status():
    # Diagnostic endpoint performs a real DB check and heartbeat write so that
    # connectivity status is based on an actual write, not only a successful read.
    await database.check_connection()
    heartbeat_written = False
    if database.connected:
        heartbeat_written = await database.write_heartbeat("diagnostic", {"trigger": "database_status_endpoint"})
    result = await database.status(refresh=False)
    result["heartbeat_write_verified"] = heartbeat_written
    result["diagnostic_mode"] = "read_and_write"
    return result
@app.get("/api/monitoring/diagnostics")
async def monitoring_diagnostics():
    return app.state.monitoring_service.diagnostics(app)
@app.get("/api/monitoring/events")
async def monitoring_events(limit:int=Query(default=100,ge=1,le=500)):
    return app.state.monitoring_service.recent_events(limit)
@app.get("/api/exchanges/status")
async def exchange_connectivity_status(): return await app.state.exchange_manager.status()
@app.get("/api/market-data/status")
async def market_data_status(): return app.state.multi_symbol_feeder.status()
@app.get("/api/market-data/order-book")
async def get_order_book():
    book=app.state.unified_market_data.get_book("binance","BTCUSDT")
    if book is None or not book.get("synchronized") or book.get("stale"):
        raise HTTPException(status_code=503,detail="BTCUSDT demo order book is not synchronized and fresh yet.")
    return {"symbol":"BTCUSDT","order_book":book}
@app.get("/api/market-data/observability")
async def market_data_observability(symbols: str | None = None, include_probe: bool = True):
    """Read-only consolidated feed diagnostics for the monitoring UI."""
    requested_symbols={item.strip().upper() for item in (symbols or "").split(",") if item.strip()}
    selected=requested_symbols or None
    primary=app.state.multi_symbol_feeder.status(symbols=selected) if selected else app.state.multi_symbol_feeder.status()
    unified=app.state.unified_market_data.get_status(symbols=selected) if selected else app.state.unified_market_data.get_status()
    if include_probe:
        get_probe_book=getattr(app.state.unified_market_data,"get_book",None)
        get_probe_trades=getattr(app.state.unified_market_data,"get_recent_trades",None)
        probe_book=get_probe_book("binance","BTCUSDT") if callable(get_probe_book) else None
        probe_trades=get_probe_trades("binance","BTCUSDT",500) if callable(get_probe_trades) else []
        if probe_book is None:
            absorption_probe={"symbol":"BTCUSDT","score_available":False,"score_reason":"NO_NORMALIZED_BOOK","trade_buffer_count":len(probe_trades)}
        else:
            try:
                absorption_probe=app.state.absorption_live_probe.analyze(probe_book,probe_trades,lookback_seconds=15)
                absorption_probe["trade_buffer_count"]=len(probe_trades)
            except ValueError as exc:
                absorption_probe={"symbol":"BTCUSDT","score_available":False,"score_reason":str(exc),"trade_buffer_count":len(probe_trades)}
        probe_metrics=absorption_probe.get("metrics",{})
        logger.info(
            "L2_ABSORPTION_PROBE symbol=BTCUSDT score_available=%s reason=%s progress_source=%s classification=%s valid_trades=%s buffered_trades=%s buy_qty=%s sell_qty=%s buy_score=%s sell_score=%s",
            absorption_probe.get("score_available"),absorption_probe.get("score_reason"),absorption_probe.get("progress_source"),absorption_probe.get("classification"),absorption_probe.get("trade_count",0),absorption_probe.get("trade_buffer_count",0),probe_metrics.get("aggressive_buy_quantity"),probe_metrics.get("aggressive_sell_quantity"),probe_metrics.get("buy_absorption_score"),probe_metrics.get("sell_absorption_score"),
        )
    else:
        absorption_probe={"symbol":"BTCUSDT","score_available":False,"score_reason":"PROBE_SKIPPED_FOR_LIGHTWEIGHT_CERTIFICATION","trade_buffer_count":0}
    primary_symbols=primary.get("symbol_status",{})
    healthy_primary=sum(1 for s in primary_symbols.values() if s.get("healthy") is True and s.get("book_valid", True))
    primary_errors=sum(1 for s in primary_symbols.values() if s.get("error"))
    return {"timestamp":time.time(),"mode":"BINANCE_FUTURES_DEMO_ONLY","market_data_mode":"BINANCE_FUTURES_DEMO_PUBLIC_READ_ONLY",
        "market_data_venue":"BINANCE_FUTURES_DEMO","live_execution_enabled":False,
        "primary_binance_demo_stream":primary,"primary_binance_demo_feeder":primary,
        "unified_market_data":unified,"exchange_connections":{"mode":"BINANCE_FUTURES_DEMO_ONLY","exchanges":[]},
        "absorption_live_probe":absorption_probe,
        "summary":{"exchange_adapter_count":0,"unified_book_count":len(unified.get("books",{})),
          "synchronized_book_count":healthy_primary,"healthy_feed_count":healthy_primary,
          "feed_errors":primary_errors,"active_demo_stream_count":len(primary_symbols),
          "unhealthy_demo_stream_count":max(0,len(primary_symbols)-healthy_primary),
          "safety":"BINANCE_FUTURES_DEMO_ONLY; LIVE_EXECUTION_DISABLED; OTHER_EXCHANGE_FEEDS_DISABLED; DEMO_ORDERS_REQUIRE_SERVER_GATES"}}

@app.get("/api/order-flow/{environment}/{symbol}")
async def order_flow_monitor_snapshot(environment: str, symbol: str):
    """Read-only isolated Binance Futures Demo or production public order-flow snapshot."""
    try:
        return await order_flow_monitor.snapshot(environment, symbol)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except Exception as exc:
        logger.warning("Order-flow monitor snapshot unavailable: %s", type(exc).__name__)
        raise HTTPException(status_code=503, detail="Order-flow market data is temporarily unavailable.")

@app.get("/api/order-flow/status/{environment}")
async def order_flow_monitor_status(environment: str):
    try:
        return await order_flow_monitor.status(environment)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))


class IndependentFlowWatchlistRequest(BaseModel):
    symbols: list[str] = Field(default_factory=list, max_length=30)


class IndependentFlowStartRequest(BaseModel):
    margin_usdt: float = Field(gt=0, le=1000000)
    leverage: int = Field(ge=1, le=20)

class IndependentFlowStrategyRequest(BaseModel):
    strategy_id: str = Field(pattern="^(INDEPENDENT_FLOW|FIVE_EQUATION)$")


@app.get("/api/independent-flow/timer/status")
async def independent_flow_timer_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return app.state.independent_flow_engine.exchange_timer_executor.status()


@app.post("/api/independent-flow/timer/config")
async def independent_flow_timer_config(request: dict[str, Any],
                                        x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return app.state.independent_flow_engine.exchange_timer_executor.configure(
            enabled=request.get("enabled"),
            duration_seconds=request.get("duration_seconds"),
        )
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/api/independent-flow/report")
async def independent_flow_report(
    start_date: str = Query(..., description="Start date in YYYY-MM-DD (India time)"),
    end_date: str = Query(..., description="End date in YYYY-MM-DD (India time)"),
    output: str = Query(default="json", pattern="^(json|xlsx)$"),
    x_control_token: str | None = Header(default=None),
):
    control_auth(x_control_token)
    from datetime import date, datetime, time as day_time, timedelta, timezone
    from zoneinfo import ZoneInfo
    global _flow_report_rate_limited_until
    try:
        start_day = date.fromisoformat(start_date)
        end_day = date.fromisoformat(end_date)
        if end_day < start_day or (end_day - start_day).days > 90:
            raise ValueError("Choose a valid date range of up to 90 days.")
        ist = ZoneInfo("Asia/Kolkata")
        start_dt = datetime.combine(start_day, day_time.min, tzinfo=ist)
        end_dt = datetime.combine(end_day + timedelta(days=1), day_time.min, tzinfo=ist)
        start_ms = int(start_dt.astimezone(timezone.utc).timestamp() * 1000)
        end_ms = int(end_dt.astimezone(timezone.utc).timestamp() * 1000) - 1
        engine = app.state.independent_flow_engine
        base_symbols = tuple(sorted(set(engine.watchlist)))
        cache_key = (start_date, end_date, base_symbols)

        # A single-flight lock makes simultaneous dashboard and Excel requests
        # share the same snapshot. Excel generation below never calls Binance.
        async with _flow_report_lock:
            cached = _flow_report_cache.get(cache_key)
            now = time.monotonic()
            if cached and now - cached[0] < _FLOW_REPORT_CACHE_TTL_SECONDS:
                report = cached[1]
            else:
                if now < _flow_report_rate_limited_until:
                    raise HTTPException(status_code=429, detail="Binance reporting is cooling down after a rate limit. Please retry shortly.")
                open_rows = await engine.client.get_position_risk()
                symbols = set(base_symbols)
                symbols.update(str(p.get("symbol", "")).upper() for p in open_rows if float(p.get("positionAmt") or 0) != 0)
                report = await collect_demo_report(engine.client, sorted(symbols), start_ms, end_ms)
                report["summary"]["closed_fill_count"] = sum(
                    1 for t in report["trades"] if abs(float(t.get("Realized P&L (USDT)") or 0)) > 0
                )
                _flow_report_cache.clear()
                _flow_report_cache[cache_key] = (time.monotonic(), report)
                _flow_report_rate_limited_until = 0.0

        if output == "xlsx":
            data = build_trade_workbook(report, start_dt.isoformat(), (end_dt - timedelta(milliseconds=1)).isoformat())
            filename = f"binance_demo_trades_{start_date}_to_{end_date}.xlsx"
            return Response(content=data, media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                            headers={"Content-Disposition": f'attachment; filename="{filename}"'})
        return report
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except BinanceDemoError as exc:
        message = str(exc)
        if "-1003" in message or "429" in message or "Too many requests" in message:
            _flow_report_rate_limited_until = time.monotonic() + 30
            raise HTTPException(status_code=429, detail="Binance temporarily rate-limited report history. The report will retry after a short cooldown; no trading activity was changed.")
        raise HTTPException(status_code=502, detail=f"Binance Demo reporting request failed: {exc}")
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Flow trade report failed")
        raise HTTPException(status_code=502, detail=f"Unable to build Binance Demo report: {type(exc).__name__}")


@app.get("/api/independent-flow/metrics")
async def independent_flow_metrics(
    start_date: str = Query(..., description="Start date in YYYY-MM-DD (India time)"),
    end_date: str = Query(..., description="End date in YYYY-MM-DD (India time)"),
    x_control_token: str | None = Header(default=None),
):
    control_auth(x_control_token)
    from datetime import date, datetime, time as day_time, timedelta, timezone
    from zoneinfo import ZoneInfo
    try:
        start_day = date.fromisoformat(start_date)
        end_day = date.fromisoformat(end_date)
        if end_day < start_day or (end_day - start_day).days > 89:
            raise ValueError("Choose a valid date range of up to 90 days.")
        ist = ZoneInfo("Asia/Kolkata")
        start_at = datetime.combine(start_day, day_time.min, tzinfo=ist).astimezone(timezone.utc)
        end_at = datetime.combine(end_day + timedelta(days=1), day_time.min, tzinfo=ist).astimezone(timezone.utc)
        metrics = await repository.independent_flow_metrics(start_at.isoformat(), end_at.isoformat())
        outcomes = await repository.independent_flow_opportunity_outcomes(
            start_at.isoformat(), end_at.isoformat(), limit=50)
        exit_reasons = await repository.independent_flow_exit_reason_breakdown(
            start_at.isoformat(), end_at.isoformat())
        engine = app.state.independent_flow_engine
        return {
            **metrics, "outcomes": outcomes, "exit_reason_breakdown": exit_reasons,
            "active": len(engine.owned_positions),
            "start_date": start_day.isoformat(), "end_date": end_day.isoformat(),
            "timezone": "Asia/Kolkata", "persistence_status": "AVAILABLE",
        }
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except Exception as exc:
        logger.exception("Independent Flow date-filtered metrics unavailable")
        raise HTTPException(status_code=503, detail="Flow metrics are temporarily unavailable; no zero values were substituted.") from exc


@app.get("/api/independent-flow/scorecards")
async def independent_flow_scorecards(
    hours: int = Query(1, ge=1, le=720, description="Rolling lookback window in hours"),
    x_control_token: str | None = Header(default=None),
):
    control_auth(x_control_token)
    from datetime import datetime, timedelta, timezone
    now = datetime.now(timezone.utc)
    start = now - timedelta(hours=hours)
    start_ms = int(start.timestamp() * 1000)
    end_ms = int(now.timestamp() * 1000)
    cache = getattr(app.state, "flow_scorecard_cache", {})
    cached = cache.get(hours)
    if cached and now.timestamp() - cached["cached_at"] < 20:
        return {**cached["data"], "cached": True}
    try:
        engine = app.state.independent_flow_engine
        metrics = await repository.independent_flow_metrics(start.isoformat(), now.isoformat())
        symbols = sorted(
            set(getattr(engine, "watchlist", []) or [])
            | set(getattr(engine, "owned_positions", {}).keys())
            | set(getattr(engine, "open_positions", {}).keys())
        )
        report = await collect_demo_report(engine.client, symbols, start_ms, end_ms)
        flow_trades = [row for row in report.get("trades", []) if row.get("Trade Source") == "FLOW"]
        closing_orders = {}
        commission = 0.0
        for row in flow_trades:
            if str(row.get("Commission Asset", "")).upper() == "USDT":
                commission += abs(float(row.get("Commission (USDT)") or 0))
            realized = float(row.get("Realized P&L (USDT)") or 0)
            if abs(realized) > 0:
                order_id = str(row.get("Order ID") or row.get("Trade ID") or "")
                closing_orders[order_id] = closing_orders.get(order_id, 0.0) + realized
        turnover = calculate_profit_loss_turnover(flow_trades)
        profit_exits = sum(1 for value in closing_orders.values() if value > 0)
        loss_exits = sum(1 for value in closing_orders.values() if value < 0)
        gross_profit = sum(value for value in closing_orders.values() if value > 0)
        gross_loss = sum(value for value in closing_orders.values() if value < 0)
        data = {
            "hours": hours,
            "window_start": start.isoformat(),
            "window_end": now.isoformat(),
            "executed_positions": int(metrics.get("taken") or 0),
            "closed_positions": int(metrics.get("closed") or 0),
            "profit_exits": profit_exits,
            "loss_exits": loss_exits,
            "gross_profit": gross_profit,
            "gross_loss": gross_loss,
            **turnover,
            "gross_pnl": gross_profit + gross_loss,
            "commission": commission,
            "net_pnl": gross_profit + gross_loss - commission,
            "active_positions": int(metrics.get("active") or 0),
            "data_source": "FLOW_ORDER_FILLS_AND_POSITION_LEDGER",
            "persistence_status": getattr(repository, "persistence_status", "AVAILABLE"),
            "cached": False,
        }
        cache[hours] = {"cached_at": now.timestamp(), "data": data}
        app.state.flow_scorecard_cache = cache
        return data
    except Exception as exc:
        logger.exception("Independent Flow scorecard refresh failed")
        raise HTTPException(status_code=503, detail="Flow scorecards are temporarily unavailable; no zero values were substituted.") from exc


class FlowScheduleRequest(BaseModel):
    schedules: list[dict[str, Any]] = Field(default_factory=list)

class FlowCapitalThresholdRequest(BaseModel):
    threshold_pct: float = Field(ge=1, le=90)

@app.get("/api/independent-flow/control")
async def flow_control_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return app.state.flow_control_scheduler.status()

@app.post("/api/independent-flow/schedules")
async def flow_control_save_schedules(request: FlowScheduleRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try: return app.state.flow_control_scheduler.save_schedules(request.schedules)
    except ValueError as exc: raise HTTPException(status_code=422, detail=str(exc))

@app.post("/api/independent-flow/capital-threshold")
async def flow_control_capital_threshold(request: FlowCapitalThresholdRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try: return app.state.flow_control_scheduler.configure_threshold(request.threshold_pct)
    except ValueError as exc: raise HTTPException(status_code=422, detail=str(exc))

@app.post("/api/independent-flow/remove-halt")
async def flow_control_remove_halt(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try: return await app.state.flow_control_scheduler.remove_halt()
    except RuntimeError as exc: raise HTTPException(status_code=409, detail=str(exc))

class LiveFlowWatchlistRequest(BaseModel):
    symbols: list[str] = Field(default_factory=list, max_length=30)


class LiveFlowStartRequest(BaseModel):
    margin_usdt: float = Field(gt=0, le=1000000)
    leverage: int = Field(ge=1, le=20)


@app.get("/api/live/status")
async def live_runtime_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    ledger = app.state.live_risk_ledger
    try:
        risk = ledger.kill_switch_status()
        ledger_summary = ledger.status()
        ledger_available = True
    except Exception as exc:
        risk = {"active": True, "reason": type(exc).__name__}
        ledger_summary = {"available": False, "error": type(exc).__name__}
        ledger_available = False
    startup_reconciliation = getattr(app.state, "live_startup_reconciliation", {"status":"NOT_RUN","complete":False})
    risk_ready = bool(
        ledger_available
        and app.state.live_risk_storage_ready
        and startup_reconciliation.get("complete") is True
    )
    client = app.state.live_client
    return {
        "environment": "BINANCE_FUTURES_LIVE",
        "risk_ledger": ledger_summary,
        "execution_enabled_by_server": bool(settings.live_execution_enabled),
        "risk_reservations_certified": bool(settings.live_risk_reservations_enabled),
        "risk_lifecycle_integrated": bool(app.state.live_risk_lifecycle_integrated),
        "credentials_configured": bool(client.api_key and client.api_secret),
        "risk_storage_provider": app.state.live_risk_storage_provider,
        "risk_storage_ready": risk_ready,
        "risk_storage_diagnostics": app.state.live_risk_storage_diagnostics,
        "risk_ledger_available": ledger_available,
        "startup_reconciliation": startup_reconciliation,
        "risk_storage_path": app.state.live_risk_db_path,
        "risk_kill_switch": risk,
        "flow": app.state.live_flow_engine.status(),
        "percentage_exit": app.state.live_percentage_executor.status(),
        "momentum_survival": app.state.live_momentum_executor.status(),
        "timer_exit": app.state.live_flow_engine.exchange_timer_executor.status(),
        "live_order_submission_enabled": bool(
            settings.live_execution_enabled and settings.live_risk_reservations_enabled
            and app.state.live_risk_lifecycle_integrated
            and risk_ready and not risk.get("active", True)
        ),
    }


@app.get("/api/live/market-selection")
async def live_market_selection(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return await app.state.live_client.get_flow_market_selection()
    except BinanceDemoError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/api/live/account")
async def live_account_snapshot(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        account, positions, orders, algo_orders = await asyncio.gather(
            app.state.live_client.get_account(),
            app.state.live_client.get_position_risk(),
            app.state.live_client.get_all_open_orders(),
            app.state.live_client.get_open_algo_orders(),
        )
        active = []
        for row in positions:
            try:
                amount = float(row.get("positionAmt", 0))
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(amount) and abs(amount) > 1e-12:
                active.append(row)
        ledger = app.state.live_risk_ledger
        ledger_status = ledger.status()
        ledger_positions = ledger.get_open_positions()
        expected_by_symbol = {}
        for item in ledger_positions:
            symbol = str(item.get("symbol") or "").upper()
            quantity = float(item.get("remaining_quantity") or item.get("filled_quantity") or 0)
            signed = quantity if str(item.get("side") or "").upper() == "BUY" else -quantity
            expected_by_symbol[symbol] = expected_by_symbol.get(symbol, 0.0) + signed
        exchange_by_symbol = {
            str(row.get("symbol") or "").upper(): float(row.get("positionAmt") or 0)
            for row in active
        }
        quantity_mismatches = []
        for symbol in sorted(set(expected_by_symbol) | set(exchange_by_symbol)):
            expected = expected_by_symbol.get(symbol, 0.0)
            observed = exchange_by_symbol.get(symbol, 0.0)
            if abs(expected - observed) > max(1e-10, abs(expected) * 1e-8, abs(observed) * 1e-8):
                quantity_mismatches.append({"symbol": symbol, "ledger_quantity": expected, "exchange_quantity": observed})
        open_algo_ids = {
            str(row.get("algoId") or row.get("orderId") or "")
            for row in algo_orders
        }
        known_ledger_algo_ids = set()
        missing_protection_ids = []
        protection_errors = []
        for position in ledger_positions:
            try:
                protection = ledger.protection_status(str(position["idempotency_key"]))
                for order in protection.get("orders", []):
                    if order.get("status") == "CONFIRMED":
                        exchange_id = str(order.get("exchange_order_id") or "")
                        if exchange_id:
                            known_ledger_algo_ids.add(exchange_id)
                        if not exchange_id or exchange_id not in open_algo_ids:
                            missing_protection_ids.append({
                                "symbol": position.get("symbol"),
                                "role": order.get("role"),
                                "exchange_order_id": exchange_id or None,
                            })
            except Exception as protection_error:
                protection_errors.append(type(protection_error).__name__)
        untracked_algo_ids = sorted(value for value in open_algo_ids if value and value not in known_ledger_algo_ids)
        unresolved_reservations = max(0, int(ledger_status.get("active_reservations", 0)) - len(ledger_positions))
        if quantity_mismatches or missing_protection_ids or untracked_algo_ids:
            reconciliation_status = "MISMATCH"
        elif unresolved_reservations or ledger_status.get("unprotected_open_positions") or protection_errors or orders:
            reconciliation_status = "INCOMPLETE"
        else:
            reconciliation_status = "MATCHED"
        return {
            "environment": "BINANCE_FUTURES_LIVE",
            "reconciliation_status": reconciliation_status,
            "reconciliation_scope": "EXCHANGE_POSITIONS_AND_CONFIRMED_ALGO_PROTECTIONS_VS_LIVE_RISK_LEDGER",
            "ledger": ledger_status,
            "ledger_open_position_count": len(ledger_positions),
            "quantity_mismatches": quantity_mismatches,
            "missing_protection_orders": missing_protection_ids,
            "untracked_exchange_algo_order_ids": untracked_algo_ids,
            "protection_reconciliation_errors": protection_errors,
            "unresolved_reservation_count": unresolved_reservations,
            "account": account,
            "positions": active,
            "open_orders": orders,
            "open_algo_orders": algo_orders,
            "active_position_count": len(active),
            "open_order_count": len(orders),
            "open_algo_order_count": len(algo_orders),
            "observed_at_ms": int(time.time() * 1000),
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Live account reconciliation unavailable: {type(exc).__name__}")


@app.post("/api/live/risk/reconcile")
async def live_risk_reconcile(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    result = await reconcile_live_runtime(app.state.live_order_service)
    app.state.live_startup_reconciliation = result
    return {
        "environment": "BINANCE_FUTURES_LIVE",
        "storage_ready": bool(app.state.live_risk_storage_ready),
        "live_order_submission_allowed": False,
        **result,
    }


@app.post("/api/live/risk/acknowledge-rebuild")
async def live_risk_acknowledge_rebuild(request: dict[str, Any], x_control_token: str | None = Header(default=None)):
    """Explicit operator acknowledgement after a Binance-based ledger rebuild."""
    control_auth(x_control_token)
    if request.get("confirm_rebuilt_ledger_reviewed") is not True:
        raise HTTPException(status_code=422, detail="Explicit confirmation that the rebuilt Live ledger was reviewed is required.")
    if not app.state.live_risk_storage_ready:
        raise HTTPException(status_code=423, detail="Verified persistent Live storage is required.")
    ledger = app.state.live_risk_ledger
    try:
        risk_state = ledger.kill_switch_status()
        if risk_state.get("reason") != "LIVE_LEDGER_REBUILT_OPERATOR_REVIEW_REQUIRED":
            raise HTTPException(status_code=409, detail="There is no rebuilt-ledger review latch to acknowledge.")
        reconciliation = await app.state.live_order_service.reconcile_persisted_state()
        if not isinstance(reconciliation, dict) or reconciliation.get("complete") is not True:
            raise HTTPException(status_code=423, detail="Fresh Binance-to-ledger reconciliation is incomplete; the Live kill switch remains active.")
        result = ledger.set_kill_switch(False, "LIVE_OPERATOR_ACKNOWLEDGED_REBUILT_LEDGER")
        app.state.live_startup_reconciliation = {
            **reconciliation, "status": "COMPLETE", "complete": True,
            "operator_acknowledged_rebuilt_ledger": True,
            "live_order_submission_allowed": False,
        }
        return {"environment": "BINANCE_FUTURES_LIVE", "risk_kill_switch": result,
                "reconciliation": app.state.live_startup_reconciliation,
                "live_order_submission_allowed": False}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Live ledger rebuild acknowledgement failed: {type(exc).__name__}")


@app.post("/api/live/risk/kill-switch")
async def live_risk_kill_switch(request: dict[str, Any], x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    active = request.get("active")
    if not isinstance(active, bool):
        raise HTTPException(status_code=422, detail="active must be a boolean.")
    reason = str(request.get("reason") or "LIVE_OPERATOR_CONTROL")[:160]
    try:
        if not active:
            if not app.state.live_risk_storage_ready:
                raise HTTPException(status_code=423, detail="Persistent Live risk storage is not verified; the Live kill switch cannot be cleared.")
            reconciliation = await reconcile_live_runtime(app.state.live_order_service)
            app.state.live_startup_reconciliation = reconciliation
            if reconciliation.get("complete") is not True:
                raise HTTPException(status_code=423, detail="Live exchange-to-ledger reconciliation is incomplete; the Live kill switch remains active.")
        result = app.state.live_risk_ledger.set_kill_switch(active, reason)
        return {"environment": "BINANCE_FUTURES_LIVE", **result}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Live risk ledger unavailable: {type(exc).__name__}")


@app.post("/api/live/flow/watchlist")
async def live_flow_watchlist(request: LiveFlowWatchlistRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return await app.state.live_flow_engine.configure_watchlist(request.symbols)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/api/live/flow/status")
async def live_flow_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        await app.state.live_flow_engine.reconcile_exchange_positions()
    except BinanceDemoError as exc:
        logger.warning("Live Flow status reconciliation unavailable: %s", str(exc)[:160])
    return app.state.live_flow_engine.status()


@app.post("/api/live/flow/start")
async def live_flow_start(request: LiveFlowStartRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if not settings.live_execution_enabled:
        raise HTTPException(status_code=423, detail="Server Live execution is disabled.")
    if not settings.live_risk_reservations_enabled:
        raise HTTPException(status_code=423, detail="Live risk reservation lifecycle is not certified; Live order submission remains blocked.")
    if not app.state.live_risk_lifecycle_integrated:
        raise HTTPException(status_code=423, detail="Live Flow entry, fill, protection and exit lifecycle is not integrated with the durable risk ledger; Live order submission remains blocked.")
    if not app.state.live_risk_storage_ready:
        raise HTTPException(status_code=423, detail="Live risk storage is not verified on a persistent mounted volume; order submission remains blocked.")
    if not app.state.live_client.api_key or not app.state.live_client.api_secret:
        raise HTTPException(status_code=503, detail="Live Binance API credentials are not configured.")
    try:
        reconciliation = await reconcile_live_runtime(app.state.live_order_service)
        app.state.live_startup_reconciliation = reconciliation
        if reconciliation.get("complete") is not True:
            raise HTTPException(status_code=423, detail="Live restart/account reconciliation is incomplete; no Live entries may start.")
        risk = app.state.live_risk_ledger.kill_switch_status()
        if risk.get("active") is not False:
            raise HTTPException(status_code=423, detail="Live risk kill switch is active; explicitly clear the Live-only kill switch before starting.")
        return await app.state.live_flow_engine.start(margin_usdt=request.margin_usdt, leverage=request.leverage)
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=423, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Live Flow could not start: {type(exc).__name__}")


@app.post("/api/live/flow/stop")
async def live_flow_stop(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return await app.state.live_flow_engine.stop()


@app.get("/api/live/percentage/status")
async def live_percentage_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return app.state.live_percentage_executor.status()


@app.post("/api/live/percentage/config")
async def live_percentage_config(request: dict[str, Any], x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return app.state.live_percentage_executor.configure(
            enabled=request.get("enabled"), target_progress_pct=request.get("target_progress_pct"))
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/api/live/momentum/status")
async def live_momentum_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return app.state.live_momentum_executor.status()


@app.post("/api/live/momentum/config")
async def live_momentum_config(request: dict[str, Any], x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return app.state.live_momentum_executor.configure(enabled=request.get("enabled"))
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/api/live/timer/status")
async def live_timer_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return app.state.live_flow_engine.exchange_timer_executor.status()


@app.post("/api/live/timer/config")
async def live_timer_config(request: dict[str, Any], x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return app.state.live_flow_engine.exchange_timer_executor.configure(
            enabled=request.get("enabled"), duration_seconds=request.get("duration_seconds"))
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/api/independent-flow/status")
async def independent_flow_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        await app.state.independent_flow_engine.reconcile_exchange_positions()
    except BinanceDemoError as exc:
        logger.warning("Flow status reconciliation unavailable: %s", str(exc)[:160])
    return app.state.independent_flow_engine.status()


@app.get("/api/independent-flow/market-selection")
async def independent_flow_market_selection(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return await app.state.independent_flow_engine.client.get_flow_market_selection()
    except BinanceDemoError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/api/independent-flow/symbol-check")
async def independent_flow_symbol_check(symbol: str = Query(..., min_length=3, max_length=24), x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return await app.state.independent_flow_engine.client.check_flow_symbol(symbol)
    except BinanceDemoError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.post("/api/independent-flow/watchlist")
async def independent_flow_watchlist(request: IndependentFlowWatchlistRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        client = app.state.independent_flow_engine.client
        checks = await asyncio.gather(*(client.check_flow_symbol(symbol) for symbol in request.symbols))
        unavailable = [item["symbol"] for item in checks if not item.get("tradable")]
        if unavailable:
            raise HTTPException(status_code=422, detail="Not tradable on Binance Futures Demo: " + ", ".join(unavailable))
        return await app.state.independent_flow_engine.configure_watchlist(request.symbols)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/api/independent-flow/strategy")
async def independent_flow_get_strategy(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    engine = app.state.independent_flow_engine
    return {"selected_strategy_id": engine.selected_strategy_id,
            "strategy_options": ["INDEPENDENT_FLOW", "FIVE_EQUATION"],
            "switch_scope": "NEW_ENTRIES_ONLY"}


@app.post("/api/independent-flow/strategy")
async def independent_flow_select_strategy(request: IndependentFlowStrategyRequest,
                                           x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return app.state.independent_flow_engine.select_strategy(request.strategy_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.post("/api/independent-flow/start-shadow")
async def independent_flow_start_shadow(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        await app.state.flow_control_scheduler.verify_capital()
        if app.state.flow_control_scheduler.halted:
            raise HTTPException(status_code=423, detail="Engine halt due to capital threshold drop. Remove halt manually before starting.")
        return await app.state.independent_flow_engine.start_shadow_only()
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.post("/api/independent-flow/start")
async def independent_flow_start(request: IndependentFlowStartRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if not settings.execution_enabled:
        raise HTTPException(status_code=423, detail="Server Binance Demo execution is disabled.")
    try:
        await app.state.flow_control_scheduler.verify_capital()
        if app.state.flow_control_scheduler.halted:
            raise HTTPException(status_code=423, detail="Engine halt due to capital threshold drop. Remove halt manually before starting.")
        return await app.state.independent_flow_engine.start(margin_usdt=request.margin_usdt, leverage=request.leverage)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=423, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.post("/api/independent-flow/stop")
async def independent_flow_stop(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    result = await app.state.independent_flow_engine.stop()
    # Finalize an explicitly opted-in research run on every API-driven engine stop,
    # including stops initiated outside the Flow workspace UI.
    from app.services.independent_exit_suite import suite as independent_exit_suite
    ledger_result = independent_exit_suite.stop_ledger_run()
    return {**result, "research_ledger": ledger_result}

@app.get("/api/market-data/unified/status")
async def unified_status(): return app.state.unified_market_data.get_status()
@app.get("/api/market-data/unified/book/{exchange}/{symbol}")
async def unified_book(exchange:str,symbol:str):
    if exchange.lower() != "binance":
        raise HTTPException(status_code=400,detail="Only Binance Futures Demo market data is supported.")
    book=app.state.unified_market_data.get_book(exchange,symbol)
    if book is None: raise HTTPException(status_code=404,detail="No normalized book data available for this exchange/symbol.")
    return book
@app.get("/api/market-data/unified/trades/{exchange}/{symbol}")
async def unified_trades(exchange:str,symbol:str,limit:int=100):
    if exchange.lower() != "binance": raise HTTPException(status_code=400,detail="Unsupported exchange.")
    return {"exchange":exchange.lower(),"symbol":symbol.upper(),"trades":app.state.unified_market_data.get_recent_trades(exchange,symbol,limit)}
@app.get("/api/imbalance/status")
async def imbalance_status():
    return app.state.imbalance_detector.status()
@app.get("/api/imbalance/{exchange}/{symbol}")
async def analyze_imbalance(exchange:str,symbol:str,levels:int=Query(default=20,ge=1,le=200)):
    if exchange.lower() != "binance":
        raise HTTPException(status_code=400,detail="Unsupported exchange.")
    book=app.state.unified_market_data.get_book(exchange,symbol)
    if book is None:
        raise HTTPException(status_code=404,detail="No normalized book data available for this exchange/symbol.")
    try:
        return app.state.imbalance_detector.analyze(book,levels=levels)
    except ValueError as exc:
        raise HTTPException(status_code=422,detail=str(exc))
@app.get("/api/absorption/status")
async def absorption_status():
    return app.state.absorption_detector.status()
@app.get("/api/absorption/{exchange}/{symbol}")
async def analyze_absorption(exchange:str,symbol:str,lookback_seconds:float=Query(default=15.0,ge=1.0,le=120.0),limit:int=Query(default=500,ge=1,le=500)):
    if exchange.lower() != "binance":
        raise HTTPException(status_code=400,detail="Unsupported exchange.")
    book=app.state.unified_market_data.get_book(exchange,symbol)
    if book is None:
        raise HTTPException(status_code=404,detail="No normalized order book available for this exchange/symbol.")
    trades=app.state.unified_market_data.get_recent_trades(exchange,symbol,limit)
    try:
        return app.state.absorption_detector.analyze(book,trades,lookback_seconds=lookback_seconds)
    except ValueError as exc:
        raise HTTPException(status_code=422,detail=str(exc))
@app.get("/api/liquidity-zones/status")
async def liquidity_zones_status():
    return app.state.liquidity_zone_detector.status()
@app.get("/api/liquidity-zones/{exchange}/{symbol}")
async def analyze_liquidity_zones(exchange:str,symbol:str,lookback_seconds:float=Query(default=300.0,ge=10.0,le=3600.0),limit:int=Query(default=500,ge=1,le=500)):
    if exchange.lower() != "binance":
        raise HTTPException(status_code=400,detail="Unsupported exchange.")
    book=app.state.unified_market_data.get_book(exchange,symbol)
    if book is None:
        raise HTTPException(status_code=404,detail="No normalized order book available for this exchange/symbol.")
    trades=app.state.unified_market_data.get_recent_trades(exchange,symbol,limit)
    try:
        # Keep UI polling isolated from the autonomous runtime's state-transition history.
        result=app.state.liquidity_zone_live_probe.analyze(book,trades,lookback_seconds=lookback_seconds)
        decision=app.state.nine_layer_decision_engine.evaluate(
            symbol,{"zones":result},risk={"allowed":True,"blockers":[]})
        result["layer3_evaluation"]=decision["layers"]["liquidity_breakout"]
        return result
    except ValueError as exc:
        raise HTTPException(status_code=422,detail=str(exc))
@app.get("/api/trade-flow/status")
async def trade_flow_status():
    return app.state.trade_flow_momentum_detector.status()
@app.get("/api/trade-flow/{exchange}/{symbol}")
async def analyze_trade_flow(exchange:str,symbol:str,lookback_seconds:float=Query(default=15.0,ge=1.0,le=120.0),limit:int=Query(default=500,ge=1,le=500)):
    if exchange.lower() != "binance":
        raise HTTPException(status_code=400,detail="Unsupported exchange.")
    book=app.state.unified_market_data.get_book(exchange,symbol)
    if book is None:
        raise HTTPException(status_code=404,detail="No normalized order book available for this exchange/symbol.")
    trades=app.state.unified_market_data.get_recent_trades(exchange,symbol,limit)
    try:
        return app.state.trade_flow_momentum_detector.analyze(book,trades,lookback_seconds=lookback_seconds)
    except ValueError as exc:
        raise HTTPException(status_code=422,detail=str(exc))
@app.get("/api/monitoring/latest-scan")
async def latest_scan_monitoring(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return await repository.latest_monitoring_snapshot()

@app.get("/api/decision-engine/status")
async def decision_engine_status():
    return {"engine":"nine_layer_decision_engine","mode":"BINANCE_FUTURES_DEMO_ONLY","live_exchange_execution":False,"decision_engine_config":app.state.nine_layer_decision_engine.config,"runtime":app.state.autonomous_paper_runtime.status()}

@app.get("/api/signal-to-trade/status")
async def signal_to_trade_status():
    runtime=app.state.autonomous_paper_runtime
    status=runtime.status()
    recent=[]
    for row in status.get("recent_decisions",[]):
        item=row.get("signal_to_trade",{})
        if isinstance(item,dict):
            recent.append({
                "symbol":row.get("symbol"),
                "decision":row.get("decision"),
                "status":item.get("status"),
                "eligible":item.get("eligible",False),
                "candidate":item.get("candidate"),
                "blockers":item.get("blockers",[]),
            })
    return {
        **status.get("signal_to_trade_engine",{}),
        "recent_evaluations":recent,
        "automatic_exchange_order_execution":status.get("automatic_exchange_order_execution",False),
        "automatic_demo_execution_blockers":status.get("automatic_demo_execution_blockers",[]),
        "live_execution_enabled":False,
    }

@app.get("/api/entry-simulation/status")
async def entry_simulation_status():
    return app.state.entry_simulator.status()

@app.post("/api/entry-simulation/evaluate")
async def entry_simulation_evaluate(request: dict[str, Any]):
    try:
        return app.state.entry_simulator.simulate(
            request.get("candidate"),
            request.get("quote"),
            quantity=request.get("quantity"),
            filters=request.get("filters"),
            now_ms=request.get("now_ms"),
        )
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/api/protective-exit/status")
async def protective_exit_status():
    return app.state.protective_exit_engine.status()

@app.post("/api/protective-exit/plan")
async def protective_exit_plan(request: dict[str, Any]):
    try:
        return app.state.protective_exit_engine.plan(
            request.get("entry_fill"),
            stop_loss_pct=request.get("stop_loss_pct"),
            take_profit_pct=request.get("take_profit_pct"),
            price_tick=request.get("price_tick", "0"),
        )
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))

@app.post("/api/protective-exit/evaluate")
async def protective_exit_evaluate(request: dict[str, Any]):
    try:
        return app.state.protective_exit_engine.evaluate(
            request.get("plan"),
            request.get("quote"),
            now_ms=request.get("now_ms"),
        )
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))



@app.get("/api/phase6-risk/status")
async def phase6_risk_status():
    return app.state.phase6_risk_engine.status()

@app.post("/api/phase6-risk/calculate")
async def phase6_risk_calculate(request: dict[str, Any], x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return app.state.phase6_risk_engine.calculate(
            request.get("candidate"),
            account_equity=request.get("account_equity"),
            stop_loss_pct=request.get("stop_loss_pct", 1.0),
            leverage=request.get("leverage", 1.0),
            requested_quantity=request.get("requested_quantity"),
            filters=request.get("filters"),
            now_ms=request.get("now_ms"),
        )
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))

@app.post("/api/phase6-risk/reserve")
async def phase6_risk_reserve(request: dict[str, Any], x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return app.state.phase6_risk_engine.reserve(
        request.get("candidate"),
        request.get("sizing"),
        now_ms=request.get("now_ms"),
    )

@app.get("/api/position-management/status")
async def position_management_status():
    return app.state.position_manager.status()

@app.post("/api/position-management/open")
async def position_management_open(request: dict[str, Any]):
    try:
        return app.state.position_manager.open_position(
            request.get("entry_fill"),
            request.get("protection_plan"),
            now_ms=request.get("now_ms"),
        )
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))

@app.post("/api/position-management/mark")
async def position_management_mark(request: dict[str, Any]):
    try:
        return app.state.position_manager.mark(
            request.get("symbol"),
            request.get("quote"),
            now_ms=request.get("now_ms"),
        )
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))

@app.post("/api/position-management/partial-exit")
async def position_management_partial_exit(request: dict[str, Any]):
    try:
        return app.state.position_manager.apply_partial_exit(
            request.get("symbol"),
            exit_id=request.get("exit_id"),
            quantity=request.get("quantity"),
            exit_price=request.get("exit_price"),
            now_ms=request.get("now_ms"),
        )
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/api/paper/validation/status")
async def paper_validation_status():
    return app.state.controlled_paper_session.status()

@app.post("/api/paper/validation/start")
async def paper_validation_start():
    account=app.state.paper_trading_engine.account()
    controller=app.state.controlled_paper_session
    controller.config_values["enabled"]=True
    try:
        return controller.start(float(account.get("equity",0)))
    except ValueError as exc:
        raise HTTPException(status_code=400,detail=str(exc))

@app.post("/api/paper/validation/pause")
async def paper_validation_pause():
    try: return app.state.controlled_paper_session.pause("OPERATOR_PAUSE")
    except ValueError as exc: raise HTTPException(status_code=400,detail=str(exc))

@app.post("/api/paper/validation/resume")
async def paper_validation_resume():
    try: return app.state.controlled_paper_session.resume()
    except ValueError as exc: raise HTTPException(status_code=400,detail=str(exc))

@app.post("/api/paper/validation/stop")
async def paper_validation_stop():
    try: return app.state.controlled_paper_session.stop("OPERATOR_STOP")
    except ValueError as exc: raise HTTPException(status_code=400,detail=str(exc))

@app.get("/api/scanner/coins")
async def scan_coins(limit:int|None=Query(default=None,ge=1),include_rejected:bool=False):
    """On-demand market scan. It calls Binance Futures Demo public endpoints only."""
    try:
        return await app.state.coin_scanner.scan(limit=limit,include_rejected=include_rejected)
    except Exception as exc:
        raise HTTPException(status_code=502,detail=f"Coin scan failed: {exc}")

@app.get("/api/scanner/opportunities")
async def scan_opportunities(
    limit:int|None=Query(default=None,ge=1),
    min_score:float=Query(default=0,ge=0,le=100),
    min_volume_usdt:float=Query(default=0,ge=0),
    max_spread_pct:float=Query(default=100,ge=0),
    include_filtered:bool=False,
):
    """Read-only Phase C ranking over Binance Futures Demo public market data."""
    try:
        raw=await app.state.coin_scanner.scan(limit=None,include_rejected=True)
        ranked=app.state.opportunity_ranker.rank(raw.get("markets",[]))
        markets=ranked.get("markets",[])
        filtered=[]
        for row in markets:
            if row.get("phase_c_score",0)<min_score: continue
            if row.get("quote_volume_24h",0)<min_volume_usdt: continue
            if row.get("spread_pct",0)>max_spread_pct: continue
            if not include_filtered and row.get("phase_c_review_status")!="REVIEW_CANDIDATE": continue
            filtered.append(row)
        filtered=filtered if limit is None else filtered[:limit]
        return {
            **ranked,
            "markets":filtered,
            "filters":{"limit":limit,"min_score":min_score,"min_volume_usdt":min_volume_usdt,
                "max_spread_pct":max_spread_pct,"include_filtered":include_filtered},
            "source_scan":{"scanned_at_ms":raw.get("scanned_at_ms"),
                "total_symbols_scanned":raw.get("total_symbols_scanned"),
                "candidate_count":raw.get("candidate_count")},
        }
    except Exception as exc:
        raise HTTPException(status_code=502,detail=f"Opportunity scan failed: {exc}")

@app.get("/api/demo/account")
async def demo_account(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try: return await BinanceDemoClient().get_account()
    except BinanceDemoError as exc: raise HTTPException(status_code=502,detail=str(exc))
@app.post("/api/demo/orders")
async def place_demo_order(request:DemoOrderRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if app.state.risk_management_engine.kill_switch_status()["active"]:
        raise HTTPException(status_code=423,detail="Emergency risk kill switch is active; demo orders are blocked.")
    try:
        ledger_state=app.state.demo_risk_ledger.kill_switch_status()
        if ledger_state["active"]:
            raise HTTPException(status_code=423,detail="Durable demo risk kill switch is active; demo orders are blocked.")
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503,detail="Durable risk ledger unavailable; demo execution fails closed.") from exc
    if not getattr(app.state,"demo_risk_storage_ready",False):
        raise HTTPException(status_code=423,detail="Durable Postgres risk-ledger adapter is not active; no exchange order was submitted.")
    if not settings.execution_enabled:
        raise HTTPException(status_code=423,detail="Demo execution feature flag is disabled; no exchange order was submitted.")
    if not request.stop_loss_price or not request.take_profit_price or not request.idempotency_key:
        raise HTTPException(status_code=422,detail="stop_loss_price, take_profit_price and idempotency_key are mandatory for guarded demo execution.")
    try:
        direct_preflight_timeout = 8.0
        account=await asyncio.wait_for(
            app.state.demo_order_service.client.get_account(),
            timeout=direct_preflight_timeout,
        )
        equity=float(account.get("availableBalance",account.get("totalWalletBalance",0)))
        if not equity or equity<=0:
            raise HTTPException(status_code=503,detail="Binance Demo account equity is unavailable; execution fails closed.")
        client_order_id="entry_"+ "".join(ch for ch in request.idempotency_key if ch.isalnum())[:25]
        result=await app.state.demo_order_service.execute_protected_demo_order(
            idempotency_key=request.idempotency_key,
            client_order_id=client_order_id,
            symbol=request.symbol,
            side=request.side,
            quantity=request.quantity,
            entry_price=float((await asyncio.wait_for(app.state.demo_order_service.client.get_symbol_price(request.symbol), timeout=direct_preflight_timeout)).get("price",0)),
            stop_loss_price=request.stop_loss_price,
            take_profit_price=request.take_profit_price,
            leverage=request.leverage,
            equity=equity,
        )
        return {"mode":"BINANCE_FUTURES_DEMO","order":result}
    except HTTPException:
        raise
    except OrderRejected as exc: raise HTTPException(status_code=409,detail=str(exc))
    except BinanceDemoError as exc: raise HTTPException(status_code=502,detail=str(exc))
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=504,detail="Binance Demo read-only preflight timed out; no reservation or order was submitted.") from exc
    except Exception as exc:
        logger.exception("Guarded demo execution failed; execution remains halted")
        try: app.state.demo_risk_ledger.set_kill_switch(True,"GUARDED_EXECUTION_UNEXPECTED_FAILURE")
        except Exception: pass
        raise HTTPException(status_code=503,detail="Guarded demo execution failed; durable safety halt requested.") from exc

@app.get("/api/demo/contract-rules")
async def manual_demo_contract_rules(symbol: str = Query(..., min_length=3, max_length=20), amount_usdt: float = Query(0, ge=0), leverage: int = Query(1, ge=1, le=20), x_control_token: str | None = Header(default=None)):
    """Read-only Binance Futures Demo contract validation for the manual panel."""
    control_auth(x_control_token)
    preview_service = app.state.demo_preview_service
    client = preview_service.client
    if client.base_url != "https://demo-fapi.binance.com":
        raise HTTPException(status_code=423, detail="Contract validation is restricted to Binance Futures Demo.")
    sym = symbol.strip().upper()
    try:
        filters = await preview_service.get_symbol_filters(sym)
        # This is a read-only UI preview, not the execution path. Allow a
        # bounded 5s quote window so transient Demo REST latency does not
        # render otherwise-valid contract rules as unavailable. Execution
        # preflight keeps the client's shorter latency-sensitive default.
        book = await client.get_book_ticker(sym, timeout_seconds=5.0)
        price = float(book.get("askPrice") or 0)
        if not math.isfinite(price) or price <= 0:
            raise HTTPException(status_code=503, detail="Fresh Binance Demo quote unavailable.")
        notional = float(amount_usdt) * int(leverage)
        qty = notional / price if notional > 0 else 0.0
        step = float(filters.get("quantity_step") or 0)
        rounded_qty = math.floor(qty / step) * step if step > 0 else 0.0
        rounded_notional = rounded_qty * price
        issues = []
        min_qty = float(filters.get("min_quantity") or 0)
        max_qty = float(filters.get("max_quantity") or 0)
        if rounded_qty > 0 and min_qty and rounded_qty < min_qty:
            issues.append({"code":"BELOW_MIN_QUANTITY","message":f"Rounded quantity {rounded_qty:.12g} is below Binance minimum quantity {min_qty:.12g}."})
        if max_qty and rounded_qty > max_qty:
            issues.append({"code":"ABOVE_MAX_QUANTITY","message":f"Rounded quantity {rounded_qty:.12g} exceeds Binance maximum quantity {max_qty:.12g}."})
        minimum = float(filters.get("min_notional") or 0)
        maximum = float(filters.get("max_notional") or 0)
        if notional > 0 and minimum and rounded_notional < minimum:
            issues.append({"code":"BELOW_MIN_NOTIONAL","message":f"Rounded notional {rounded_notional:.8f} USDT is below Binance minimum {minimum:.8f} USDT.","suggested_margin_usdt":minimum / leverage})
        if maximum and rounded_notional > maximum:
            issues.append({"code":"ABOVE_MAX_NOTIONAL","message":f"Rounded notional {rounded_notional:.8f} USDT exceeds Binance maximum {maximum:.8f} USDT."})
        # Leverage-bracket lookup is a signed account endpoint and can be
        # temporarily unavailable even when public contract filters and quote
        # have succeeded. Keep this preview useful, but never treat a missing
        # bracket as approval: manual execution repeats the authoritative
        # bracket check immediately before placing an order.
        max_lev = None
        warnings = []
        if rounded_notional > 0:
            try:
                bracket = await asyncio.wait_for(
                    client.get_leverage_bracket_for_notional(symbol=sym, notional=rounded_notional),
                    timeout=2.0,
                )
                max_lev = int(bracket.get("max_leverage") or 0) or None
            except (BinanceDemoError, asyncio.TimeoutError) as exc:
                warnings.append({"code":"LEVERAGE_TIER_PREVIEW_UNAVAILABLE","message":"Leverage tier preview is temporarily unavailable; the manual execution endpoint will independently verify the Binance leverage bracket before any order."})
        if max_lev and leverage > max_lev:
            issues.append({"code":"LEVERAGE_EXCEEDED","message":f"Requested {leverage}x exceeds Binance maximum {max_lev}x for this notional tier.","maximum_leverage":max_lev})
        return {"symbol":sym,"tradable":True,"status":filters.get("symbol_status"),"reference_price":price,"min_notional":minimum,"max_notional":maximum,"min_quantity":filters.get("min_quantity"),"max_quantity":filters.get("max_quantity"),"quantity_step":step,"price_tick":filters.get("price_tick"),"requested_margin_usdt":amount_usdt,"requested_leverage":leverage,"estimated_notional":rounded_notional,"maximum_leverage":max_lev,"leverage_tier_verified":max_lev is not None,"warnings":warnings,"valid":not issues,"issues":issues}
    except OrderRejected as exc:
        return {"symbol":sym,"tradable":False,"valid":False,"issues":[{"code":"SYMBOL_UNAVAILABLE","message":str(exc)}]}
    except BinanceDemoError as exc:
        raise HTTPException(status_code=502, detail=str(exc))

@app.post("/api/demo/manual-execution")
async def manual_demo_execution(request: ManualDemoExecutionRequest, x_control_token: str | None = Header(default=None)):
    """Manual market-entry test path; bypasses scanner/signals but retains all Demo risk/protection gates."""
    control_auth(x_control_token)
    if request.confirm_demo_only is not True:
        raise HTTPException(status_code=422, detail="Explicit Binance Futures Demo confirmation is required.")
    if request.side.upper() not in {"BUY", "SELL"}:
        raise HTTPException(status_code=422, detail="side must be BUY (LONG) or SELL (SHORT).")
    if request.order_type.upper() != "MARKET":
        raise HTTPException(status_code=422, detail="Only MARKET entry is currently supported by the protected manual test route.")
    if not settings.execution_enabled:
        raise HTTPException(status_code=423, detail="Server Demo execution feature flag is disabled.")
    # Manual Demo orders are operator-initiated and are deliberately independent
    # of the autonomous engine's in-memory/persistent global kill switches and
    # startup reconciliation gate. Keep the durable per-order reservation,
    # authoritative exchange outcome checks, risk sizing, and SL/TP verification
    # inside DemoOrderService; these protect this individual manual test.
    if not getattr(app.state, "demo_risk_storage_ready", False) or getattr(app.state, "demo_risk_storage_provider", "") != "supabase_postgres":
        raise HTTPException(status_code=423, detail="Verified Supabase PostgreSQL per-order risk ledger is required.")
    config = operator_control_state.get("config", {})
    client = app.state.demo_order_service.client
    if client.base_url != "https://demo-fapi.binance.com":
        raise HTTPException(status_code=423, detail="Manual execution is restricted to the exact Binance Futures Demo host.")
    symbol = request.symbol.upper()
    side = request.side.upper()
    try:
        timeout = max(1.0, min(15.0, float(config.get("demo_preflight_timeout_seconds", 8.0))))
        # Manual execution is operator-initiated, so tolerate a transient
        # Demo best-bid/ask delay without weakening freshness or failing open.
        # Keep the quote bounded and within the existing overall preflight cap.
        book, filters, account = await asyncio.wait_for(asyncio.gather(
            client.get_book_ticker(symbol, timeout_seconds=min(5.0, timeout)),
            app.state.demo_order_service.get_symbol_filters(symbol),
            client.get_account(),
        ), timeout=timeout)
        equity = float(account.get("totalWalletBalance", 0))
        if not math.isfinite(equity) or equity <= 0:
            raise HTTPException(status_code=503, detail="Binance Demo wallet equity is unavailable.")
        entry = float(book.get("askPrice" if side == "BUY" else "bidPrice", 0))
        available_balance = float(account.get("availableBalance", 0))
        if not math.isfinite(available_balance) or available_balance <= 0:
            raise HTTPException(status_code=503, detail="Binance Demo available balance is unavailable.")
        if request.amount_usdt > available_balance:
            raise HTTPException(status_code=422, detail=f"Requested margin budget {request.amount_usdt:.4f} USDT exceeds available Demo balance {available_balance:.4f} USDT.")
        if not math.isfinite(entry) or entry <= 0:
            raise HTTPException(status_code=503, detail="Fresh executable market price is unavailable.")
        stop = entry * (1 - request.stop_loss_pct / 100 if side == "BUY" else 1 + request.stop_loss_pct / 100)
        take = entry * (1 + request.take_profit_pct / 100 if side == "BUY" else 1 - request.take_profit_pct / 100)
        # Round triggers to the exchange tick in the protective direction.
        from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
        tick_decimal = Decimal(str(filters.get("price_tick", 0)))
        if tick_decimal <= 0:
            raise HTTPException(status_code=503, detail="Valid Binance price tick is unavailable.")
        stop_raw, take_raw = Decimal(str(stop)), Decimal(str(take))
        if side == "BUY":
            stop = float((stop_raw / tick_decimal).to_integral_value(rounding=ROUND_FLOOR) * tick_decimal)
            take = float((take_raw / tick_decimal).to_integral_value(rounding=ROUND_CEILING) * tick_decimal)
        else:
            stop = float((stop_raw / tick_decimal).to_integral_value(rounding=ROUND_CEILING) * tick_decimal)
            take = float((take_raw / tick_decimal).to_integral_value(rounding=ROUND_FLOOR) * tick_decimal)
        if not all(math.isfinite(x) and x > 0 for x in (entry, stop, take)):
            raise HTTPException(status_code=422, detail="Entry, stop-loss and take-profit prices must be finite and positive.")
        if side == "BUY" and not stop < entry < take:
            raise HTTPException(status_code=422, detail="LONG requires stop-loss < executable entry < take-profit.")
        if side == "SELL" and not take < entry < stop:
            raise HTTPException(status_code=422, detail="SHORT requires take-profit < executable entry < stop-loss.")
        tick = float(filters.get("price_tick", 0))
        if tick <= 0:
            raise HTTPException(status_code=503, detail="Valid Binance price tick is unavailable.")
        from decimal import Decimal
        for label, price in (("stop-loss", stop), ("take-profit", take)):
            units = Decimal(str(price)) / Decimal(str(tick))
            if units != units.to_integral_value():
                raise HTTPException(status_code=422, detail=f"{label} price does not match Binance tick size {tick}.")
        requested_notional = request.amount_usdt * int(request.leverage)
        bracket = await asyncio.wait_for(
            client.get_leverage_bracket_for_notional(symbol=symbol, notional=requested_notional),
            timeout=timeout,
        )
        # Manual Demo research orders intentionally do not enforce the
        # autonomous strategy's configured minimum risk/reward ratio. The
        # operator-selected SL/TP geometry is still validated above, and
        # per-trade loss sizing plus mandatory exchange-side protection remain.
        stop_pct = abs(entry - stop) / entry * 100
        max_leverage = 20  # Manual Demo research ceiling; Binance bracket remains authoritative.
        requested_leverage = min(int(request.leverage), max_leverage, int(bracket.get("max_leverage", 1)))
        if requested_leverage < 1:
            raise HTTPException(status_code=422, detail="No valid leverage is available for this symbol/notional tier.")
        limits = RiskLimits(
            max_daily_loss_pct=float(config.get("max_daily_loss_pct", 2.0)),
            # Manual Test-panel checkbox limits remain isolated from Control-tab automatic settings.
            max_total_exposure_pct=10.0,
            max_position_notional_pct=10.0,
            enforce_single_position_notional=request.enforce_single_position_notional,
            enforce_total_exposure=request.enforce_total_exposure,
            max_total_open_risk_pct=float(config.get("max_total_open_risk_pct", 3.0)),
            max_trades_per_day=int(config.get("max_trades_per_day", 20)),
            max_open_positions=int(config.get("max_open_positions", 10)),
            same_symbol_cooldown_seconds=int(config.get("same_symbol_cooldown_seconds", 120)),
            max_consecutive_losses=int(config.get("max_consecutive_losses", 3)),
            max_leverage=float(max_leverage),
            max_risk_per_trade_pct=float(config.get("risk_per_trade_pct", 0.5)),
        )
        risk_engine = app.state.phase6_risk_engine
        risk_engine.limits = limits
        now_ms = int(time.time() * 1000)
        candidate = {
            "candidate_id": "manual_" + hashlib.sha256(f"{symbol}:{side}:{now_ms}".encode()).hexdigest()[:24],
            "symbol": symbol, "side": side, "exchange": "binance",
            "status": "ELIGIBLE_DEMO_CANDIDATE", "mode": "BINANCE_FUTURES_DEMO_CANDIDATE",
            "execution_authorized": False, "reference_price": entry, "expires_at_ms": now_ms + 15000,
        }
        requested_quantity = (request.amount_usdt * requested_leverage) / entry
        sizing = risk_engine.calculate(
            candidate, account_equity=equity, stop_loss_pct=stop_pct,
            stop_loss_price=stop,
            leverage=requested_leverage, requested_quantity=requested_quantity,
            filters=filters, now_ms=now_ms,
            max_adverse_slippage_pct=float(config.get("max_adverse_slippage_pct", 0.25)),
        )
        if sizing.get("status") != "SIZED":
            raise HTTPException(status_code=409, detail={"message":"Manual test blocked by Phase 6.6 risk sizing.", "risk_sizing":sizing})
        # Never let the sizing engine silently change the operator's protective trigger.
        if abs(float(sizing["sizing"]["stop_loss_price"]) - stop) > tick * 0.500001:
            raise HTTPException(status_code=422, detail="Requested stop-loss does not align with the risk engine's exchange-rounded trigger.")
        digest = hashlib.sha256((candidate["candidate_id"] + ":MANUAL_DEMO").encode()).hexdigest()
        idempotency_key = "manual_" + digest[:48]
        client_order_id = "mtest_" + digest[:24]
        result = await app.state.demo_order_service.execute_protected_demo_order(
            idempotency_key=idempotency_key, client_order_id=client_order_id,
            execution_mode="MANUAL_DEMO",
            symbol=symbol, side=side, quantity=float(sizing["sizing"]["quantity"]),
            entry_price=entry, stop_loss_price=stop, take_profit_price=take,
            stop_loss_pct=request.stop_loss_pct, take_profit_pct=request.take_profit_pct,
            leverage=requested_leverage, equity=equity, limits=limits,
            max_slippage_pct=float(config.get("max_adverse_slippage_pct", 0.25)),
        )
        audit_ok = False
        if result.get("status") == "PROTECTED":
            audit_ok = await repository.demo_trade_audit(
                idempotency_key=idempotency_key, symbol=symbol, side=side,
                candidate_id=candidate["candidate_id"], execution_status="PROTECTED",
                config_version=operator_control_module.config_version,
                decision_snapshot={"manual_test":True,"request":request.model_dump(),"risk_sizing":sizing,
                    "effective_leverage":requested_leverage,"execution":result,
                    "mode":"BINANCE_FUTURES_DEMO_ONLY","captured_at":datetime.now(timezone.utc).isoformat()},
            )
        if result.get("status") != "PROTECTED":
            raise HTTPException(status_code=409, detail={"message":"Manual Demo execution did not achieve verified protection.", "execution":result})
        return {
            "status":"PROTECTED", "mode":"BINANCE_FUTURES_DEMO_ONLY",
            "scanner_bypassed":True, "nine_layer_engine_bypassed":True,
            "requested_margin_usdt":request.amount_usdt, "risk_approved_quantity":sizing["sizing"]["quantity"],
            "entry_reference_price":entry, "requested_stop_loss_pct":request.stop_loss_pct, "requested_take_profit_pct":request.take_profit_pct,
            "risk_sizing":sizing, "effective_leverage":requested_leverage,
            "execution":result, "trade_audit_persisted":audit_ok,
            "protection_verified":bool(result.get("protection",{}).get("protected")),
            "live_execution_enabled":False,
        }
    except HTTPException:
        raise
    except (OrderRejected, BinanceDemoError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=504, detail="Binance Demo preflight timed out; no order should be assumed submitted.") from exc
    except Exception as exc:
        logger.exception("Manual Binance Demo execution failed; per-order outcome remains subject to reconciliation")
        raise HTTPException(status_code=503, detail="Manual Demo execution failed; inspect this order's exchange outcome before retrying.") from exc

@app.post("/api/demo/manual-execution/batch")
async def manual_demo_execution_batch(
    request: ManualDemoExecutionBatchRequest,
    x_orderflow_chatgpt_token: str | None = Header(default=None),
):
    """Execute up to ten manual Demo orders sequentially through the existing protected Test-panel path."""
    # Give ChatGPT a dedicated, narrowly scoped secret instead of exposing the
    # general operator control token to an external Action.
    import secrets
    expected_chatgpt_token = os.getenv("ORDERFLOW_CHATGPT_TOKEN", "")
    if not expected_chatgpt_token:
        raise HTTPException(status_code=503, detail="ORDERFLOW_CHATGPT_TOKEN is not configured; ChatGPT execution is disabled.")
    if not x_orderflow_chatgpt_token or not secrets.compare_digest(x_orderflow_chatgpt_token, expected_chatgpt_token):
        raise HTTPException(status_code=401, detail="Invalid or missing OrderFlow ChatGPT token.")
    internal_control_token = os.getenv("CONTROL_API_TOKEN", "")
    if not internal_control_token:
        raise HTTPException(status_code=503, detail="CONTROL_API_TOKEN is not configured; manual Demo execution is disabled.")
    results = []
    attempted = 0
    for index, order in enumerate(request.orders):
        attempted += 1
        try:
            result = await manual_demo_execution(order, internal_control_token)
            item = {"index": index, "symbol": order.symbol, "side": order.side.upper(), **result}
            if item.get("status") != "PROTECTED" or item.get("protection_verified") is not True:
                item["status"] = "FAILED_OR_BLOCKED"
                item["error"] = "Both protective orders are not confirmed. Reconcile before submitting another order."
                item["live_execution_enabled"] = False
                results.append(item)
                break
            results.append(item)
        except HTTPException as exc:
            results.append({
                "index": index,
                "symbol": order.symbol,
                "side": order.side.upper(),
                "status": "FAILED_OR_BLOCKED",
                "http_status": exc.status_code,
                "error": exc.detail,
                "live_execution_enabled": False,
            })
            break
        except Exception:
            logger.exception("ChatGPT batch manual Demo order %s failed closed", index)
            # Stop immediately after any uncertain or unprotected outcome. Reconcile
            # before another order is attempted; never continue into unknown exposure.
            results.append({
                "index": index,
                "symbol": order.symbol,
                "side": order.side.upper(),
                "status": "FAILED_OR_BLOCKED",
                "error": "Execution/protection outcome is not confirmed. Stop and reconcile before submitting another order.",
                "live_execution_enabled": False,
            })
            break
    for index in range(attempted, len(request.orders)):
        order = request.orders[index]
        results.append({
            "index": index,
            "symbol": order.symbol,
            "side": order.side.upper(),
            "status": "NOT_ATTEMPTED",
            "error": "Earlier order did not complete with verified protection; reconcile before continuing.",
            "live_execution_enabled": False,
        })
    protected = sum(1 for item in results if item.get("status") == "PROTECTED" and item.get("protection_verified") is True)
    failed = sum(1 for item in results if item.get("status") == "FAILED_OR_BLOCKED")
    not_attempted = sum(1 for item in results if item.get("status") == "NOT_ATTEMPTED")
    return {
        "mode": "BINANCE_FUTURES_DEMO_ONLY",
        "requested_count": len(request.orders),
        "attempted_count": attempted,
        "protected_count": protected,
        "failed_or_blocked_count": failed,
        "not_attempted_count": not_attempted,
        "results": results,
        "live_execution_enabled": False,
    }

@app.get("/api/demo/manual-execution/status")
async def manual_demo_execution_status(x_control_token: str | None = Header(default=None)):
    """Read Manual Demo ledger state only; never invoke autonomous startup/account reconciliation."""
    control_auth(x_control_token)
    try:
        rows = app.state.demo_risk_ledger.get_open_positions()
        manual_rows = [
            row for row in rows
            if str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO"
        ]
        orders = []
        for row in manual_rows:
            key = str(row.get("idempotency_key") or "")
            protection = app.state.demo_order_service.protection_status(key) if key else {"protected": False}
            orders.append({
                "idempotency_key": key,
                "symbol": row.get("symbol"),
                "side": row.get("side"),
                "status": row.get("status"),
                "execution_mode": "MANUAL_DEMO",
                "filled_quantity": row.get("filled_quantity"),
                "exchange_order_id": row.get("exchange_order_id"),
                "protection": protection,
                "order_reconciliation_required": str(row.get("status") or "").upper() == "UNKNOWN",
            })
        return {
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "manual_orders": orders,
            "manual_order_count": len(orders),
            "autonomous_kill_switch_applied": False,
            "account_flatness_required": False,
            "note": "Unknown outcomes remain isolated to their own idempotency keys; resolve an unknown order before retrying that same order.",
        }
    except Exception as exc:
        logger.exception("Manual Demo ledger status read failed")
        raise HTTPException(status_code=503, detail="Manual Demo ledger status is temporarily unavailable; no global kill switch was changed.") from exc

@app.get("/api/phase6-recovery/status")
async def phase6_recovery_status():
    try:
        ledger=app.state.demo_risk_ledger.status()
        return {
            "stage":"6.8",
            "global_reconciliation":{"status":"RETIRED"},
            "active_reservations":ledger.get("active_reservations"),
            "kill_switch_active":ledger.get("kill_switch",{}).get("active",True),
            "mode":"BINANCE_FUTURES_DEMO_ONLY",
            "new_order_submission":False,
            "live_execution_enabled":False,
        }
    except Exception as exc:
        return {
            "stage":"6.8",
            "global_reconciliation":{"status":"RETIRED"},
            "active_reservations":None,
            "kill_switch_active":True,
            "mode":"BINANCE_FUTURES_DEMO_ONLY",
            "new_order_submission":False,
            "live_execution_enabled":False,
        }

@app.post("/api/phase6-recovery/reconcile")
async def phase6_recovery_reconcile(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    raise HTTPException(
        status_code=410,
        detail="BINANCE_DEMO_GLOBAL_RECONCILIATION_RETIRED; reservation lifecycle reconciliation remains active per order.",
    )

@app.get("/api/phase6-demo/dashboard-metrics")
async def phase6_demo_dashboard_metrics(window_start_ms: int | None = Query(default=None, ge=0)):
    """Server-side durable aggregates for the Demo Live dashboard; no execution side effects."""
    if not database.connected:
        raise HTTPException(status_code=503, detail="Dashboard metrics database is unavailable.")
    try:
        result = await database._request("POST", "rpc/phase6_demo_dashboard_metrics", payload={"p_window_start_ms":window_start_ms})
        if not isinstance(result, dict):
            raise RuntimeError("Dashboard metrics RPC returned an invalid response.")
        return {"mode":"BINANCE_FUTURES_DEMO_ONLY","source":"POSTGRES_DURABLE_LEDGER","status":"AVAILABLE",**result}
    except Exception as exc:
        logger.warning("Demo dashboard metrics unavailable: %s", type(exc).__name__)
        raise HTTPException(status_code=503, detail="Durable Demo dashboard metrics are temporarily unavailable.") from exc

@app.get("/api/phase6-demo/status")
async def phase6_demo_status(symbol: str = Query(default="BTCUSDT", min_length=3, max_length=20)):
    ledger_state={"status":"UNAVAILABLE","kill_switch_active":True}
    try:
        if getattr(app.state,"demo_risk_storage_ready",False):
            kill=app.state.demo_risk_ledger.kill_switch_status()
            ledger_state={"status":"VERIFIED","kill_switch_enabled":bool(kill.get("enabled",True)),
                          "kill_switch_active":bool(kill.get("active",True)),
                          "kill_switch_reason":kill.get("reason"),
                          "cooldown_until_ms":kill.get("cooldown_until_ms"),
                          "cooldown_remaining_seconds":kill.get("cooldown_remaining_seconds")}
    except Exception:
        ledger_state={"status":"UNAVAILABLE","kill_switch_active":True}
    # Test Center diagnostics use their own bounded REST pool, independent of
    # the autonomous scanner, shared market feed and protected order lifecycle.
    preview_service=app.state.demo_preview_service
    client=preview_service.client
    credentials=bool(client.api_key and client.api_secret)
    demo_reads={"book_ticker":"NOT_CHECKED","account":"NOT_CHECKED","exchange_filters":"NOT_CHECKED"}
    try:
        book=await client.get_book_ticker(symbol)
        demo_reads["book_ticker"]="CONNECTED"
        demo_reads["spread_pct"]=(
            (float(book["askPrice"])-float(book["bidPrice"])) /
            ((float(book["askPrice"])+float(book["bidPrice"]))/2) * 100
        )
    except Exception as exc:
        demo_reads["book_ticker"]="FAILED"
        demo_reads["book_ticker_error"]=type(exc).__name__
    try:
        account=await client.get_account()
        equity=float(account.get("totalWalletBalance",0))
        demo_reads["account"]="CONNECTED" if math.isfinite(equity) and equity > 0 else "INVALID_EQUITY"
        demo_reads["equity_available"]=bool(math.isfinite(equity) and equity > 0)
    except Exception as exc:
        demo_reads["account"]="FAILED"
        demo_reads["account_error"]=type(exc).__name__
    try:
        filters=await preview_service.get_symbol_filters(symbol)
        demo_reads["exchange_filters"]="VALID"
        demo_reads["quantity_step"]=filters["quantity_step"]
        demo_reads["min_quantity"]=filters["min_quantity"]
        demo_reads["price_tick"]=filters["price_tick"]
        demo_reads["min_notional"]=filters["min_notional"]
    except Exception as exc:
        demo_reads["exchange_filters"]="FAILED"
        demo_reads["exchange_filters_error"]=type(exc).__name__
    enabled=bool(settings.execution_enabled and getattr(app.state,"demo_risk_storage_ready",False) and ledger_state["status"]=="VERIFIED" and ledger_state["kill_switch_active"] is False)
    return {
        "stage":"6.7",
        "mode":"BINANCE_FUTURES_DEMO_ONLY",
        "symbol":symbol.upper(),
        "demo_base_url":client.base_url,
        "demo_credentials_configured":credentials,
        "demo_readiness":demo_reads,
        "demo_execution_feature_flag":bool(settings.execution_enabled),
        "persistent_risk_ledger":ledger_state,
        "execution_route_enabled":enabled,
        "live_execution_enabled":False,
    }

@app.get("/api/phase6-demo/positions")
async def phase6_demo_positions(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        client = app.state.demo_order_service.client
        account = await client.get_account()
        positions = await client.get_position_risk()
        open_positions = []
        for row in positions:
            try:
                amount = float(row.get("positionAmt", 0))
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(amount) and abs(amount) > 1e-12:
                open_positions.append(row)
        try:
            closed_trades = await database.select(
                "execution_risk_closed_trades",
                columns="idempotency_key,symbol,net_pnl,closed_ms",
                limit=50, order="closed_ms.desc"
            )
        except Exception:
            closed_trades = []
        return {
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "account": {
                "total_wallet_balance": account.get("totalWalletBalance"),
                "available_balance": account.get("availableBalance"),
                "total_unrealized_profit": account.get("totalUnrealizedProfit"),
                "assets": account.get("assets", []),
            },
            "positions": open_positions,
            "position_count": len(open_positions),
            "closed_trades": closed_trades or [],
            "live_execution_enabled": False,
            "observed_at_ms": int(time.time() * 1000),
        }
    except (BinanceDemoError, Exception) as exc:
        raise HTTPException(status_code=502, detail=f"Binance Futures Demo position read failed: {type(exc).__name__}") from exc

@app.post("/api/phase6-demo/execute-candidate")
async def execute_phase6_demo_candidate(request: Phase6DemoExecutionRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if not settings.execution_enabled:
        raise HTTPException(status_code=423,detail="DEMO_EXECUTION_ENABLED is false; no exchange order was submitted.")
    if not getattr(app.state,"demo_risk_storage_ready",False) or getattr(app.state,"demo_risk_storage_provider","") != "supabase_postgres":
        raise HTTPException(status_code=423,detail="Verified PostgreSQL risk storage is required for Phase 6.7 Demo execution.")
    try:
        kill=app.state.demo_risk_ledger.kill_switch_status()
        if kill.get("active") is not False:
            raise HTTPException(status_code=423,detail="Persistent risk kill switch is active; Demo execution is blocked.")
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503,detail="Persistent risk ledger is unavailable; Demo execution fails closed.") from exc

    candidate=request.candidate
    if not isinstance(candidate,dict) or candidate.get("status") != "ELIGIBLE_DEMO_CANDIDATE" or candidate.get("mode") != "BINANCE_FUTURES_DEMO_CANDIDATE" or candidate.get("execution_authorized") is not False:
        raise HTTPException(status_code=422,detail="A valid Stage 6.2 read-only Demo candidate is required.")
    symbol=str(candidate.get("symbol","")).upper()
    side=str(candidate.get("side","")).upper()
    if not symbol or side not in {"BUY","SELL"} or str(candidate.get("exchange","binance")).lower() != "binance":
        raise HTTPException(status_code=422,detail="Only valid Binance Futures Demo BUY/SELL candidates are accepted.")

    try:
        client=app.state.demo_order_service.client
        book=await client.get_book_ticker(symbol)
        reference_price=float(book["askPrice"] if side == "BUY" else book["bidPrice"])
        live_candidate={**candidate,"exchange":"binance","reference_price":reference_price}
        filters=await app.state.demo_order_service.get_symbol_filters(symbol)
        account=await client.get_account()
        equity=float(account.get("totalWalletBalance",0))
        if not math.isfinite(equity) or equity <= 0:
            raise HTTPException(status_code=503,detail="Authenticated Binance Demo wallet equity is unavailable.")
        now_ms=int(time.time()*1000)
        sizing=app.state.phase6_risk_engine.calculate(
            live_candidate,
            account_equity=equity,
            stop_loss_pct=request.stop_loss_pct,
            leverage=request.leverage,
            requested_quantity=min(
                request.requested_quantity if request.requested_quantity is not None else settings.max_order_quantity,
                settings.max_order_quantity,
            ),
            filters=filters,
            now_ms=now_ms,
        )
        if sizing.get("status") != "SIZED":
            raise HTTPException(status_code=409,detail={"risk_sizing":sizing})
        size=sizing["sizing"]
        synthetic_fill={
            "simulation_id":f"phase67_{candidate.get('candidate_id')}",
            "candidate_id":candidate.get("candidate_id"),
            "symbol":symbol,
            "side":side,
            "quantity_filled":size["quantity"],
            "fill_price":reference_price,
            "fee":size["notional"]*size["fee_rate"],
            "status":"SIMULATED_FILL",
            "mode":"BINANCE_FUTURES_DEMO_ONLY",
            "exchange_order_submission":False,
            "paper_order_submission":False,
        }
        protection=app.state.protective_exit_engine.plan(
            synthetic_fill,
            stop_loss_pct=request.stop_loss_pct,
            take_profit_pct=request.take_profit_pct,
            price_tick=filters["price_tick"],
        )
        if protection.get("status") != "PROTECTION_PLANNED":
            raise HTTPException(status_code=409,detail={"protective_plan":protection})
        reserved=app.state.phase6_risk_engine.reserve(live_candidate,sizing,now_ms=now_ms)
        if reserved.get("status") != "RESERVED":
            raise HTTPException(status_code=423,detail={"risk_reservation":reserved})
        result=await app.state.demo_order_service.execute_protected_demo_order(
            idempotency_key=reserved["idempotency_key"],
            client_order_id=reserved["client_order_id"],
            symbol=symbol,
            side=side,
            quantity=size["quantity"],
            entry_price=reference_price,
            stop_loss_price=protection["plan"]["stop_loss_price"],
            take_profit_price=protection["plan"]["take_profit_price"],
            leverage=request.leverage,
            equity=equity,
            limits=app.state.phase6_risk_engine.limits,
        )
        return {
            "stage":"6.7",
            "status":"PROTECTED_DEMO_POSITION" if result.get("status") == "PROTECTED" else result.get("status"),
            "mode":"BINANCE_FUTURES_DEMO_ONLY",
            "candidate_id":candidate.get("candidate_id"),
            "risk_sizing":sizing,
            "risk_reservation":reserved,
            "protective_plan":protection,
            "execution":result,
            "live_execution_enabled":False,
        }
    except HTTPException:
        raise
    except (OrderRejected,BinanceDemoError) as exc:
        raise HTTPException(status_code=409,detail=str(exc))
    except Exception as exc:
        logger.exception("Phase 6.7 guarded Demo execution failed")
        try:
            app.state.demo_risk_ledger.set_kill_switch(True,"PHASE67_GUARDED_EXECUTION_FAILURE")
        except Exception:
            pass
        raise HTTPException(status_code=503,detail="Phase 6.7 Demo execution failed; durable safety halt requested.") from exc

@app.post("/api/phase6-demo/close-position")
async def close_phase6_demo_position(request: Phase6DemoCloseRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if not getattr(app.state,"demo_risk_storage_ready",False) or getattr(app.state,"demo_risk_storage_provider","") != "supabase_postgres":
        raise HTTPException(status_code=423,detail="Verified PostgreSQL risk storage is required for Demo position closure.")
    close_id=request.close_client_order_id or ("close_" + hashlib.sha256(request.idempotency_key.encode()).hexdigest()[:24])
    try:
        return await app.state.demo_order_service.close_protected_demo_position(
            request.idempotency_key,
            close_client_order_id=close_id,
        )
    except OrderRejected as exc:
        raise HTTPException(status_code=409,detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=502,detail=str(exc))
    except Exception as exc:
        logger.exception("Phase 6.7 protected Demo position closure failed")
        try:
            app.state.demo_risk_ledger.set_kill_switch(True,"PHASE67_POSITION_CLOSE_FAILURE")
        except Exception:
            pass
        raise HTTPException(status_code=503,detail="Protected Demo close failed; durable safety halt requested.") from exc

@app.get("/api/demo/risk-ledger/status")
async def demo_risk_ledger_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        return app.state.demo_risk_ledger.status()
    except Exception as exc:
        raise HTTPException(status_code=503,detail="Durable demo risk ledger unavailable; execution remains blocked.") from exc

@app.post("/api/demo/risk-ledger/reconcile")
async def reconcile_demo_risk_ledger(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    raise HTTPException(
        status_code=410,
        detail="BINANCE_DEMO_GLOBAL_RECONCILIATION_RETIRED; use the reservation-scoped order lifecycle.",
    )

@app.get("/api/demo/risk-ledger/recovery")
async def demo_risk_ledger_recovery(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    try:
        # Read-only local ledger status. This endpoint never runs startup
        # reconciliation or changes the persistent kill switch.
        active_rows=app.state.demo_risk_ledger.get_open_positions()
        kill=app.state.demo_risk_ledger.kill_switch_status()
        recovery={
            "recovered":True,
            "requires_reconciliation":False,
            "active_reservations":active_rows,
            "kill_switch_active":kill.get("active"),
            "kill_switch_reason":kill.get("reason"),
            "global_reconciliation":{"status":"RETIRED"},
        }
        return recovery
    except Exception as exc:
        raise HTTPException(status_code=503,detail="Durable risk recovery unavailable; execution remains blocked.") from exc

@app.post("/api/demo/risk-ledger/historical-breaches/resolve")
async def resolve_demo_historical_breach(
    request: DemoRiskBreachResolutionRequest,
    x_control_token: str | None = Header(default=None),
):
    """Record incident containment after live, read-only Binance Demo checks."""
    control_auth(x_control_token)
    if not getattr(app.state, "demo_risk_storage_ready", False) or getattr(app.state, "demo_risk_storage_provider", "") != "supabase_postgres":
        raise HTTPException(status_code=423, detail="Verified PostgreSQL risk storage is required for historical breach resolution.")
    try:
        result = await app.state.demo_order_service.resolve_historical_breach(
            idempotency_key=request.idempotency_key,
            resolution_notes=request.resolution_notes,
        )
        return {
            "resolved": True,
            "resolution": result,
            "original_breach_preserved": True,
            "kill_switch_cleared": False,
            "execution_enabled": False,
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
        }
    except OrderRejected as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=502, detail="Binance Demo verification failed; breach remains unresolved.") from exc
    except Exception as exc:
        logger.exception("Historical Demo risk breach resolution failed")
        raise HTTPException(status_code=503, detail="Historical breach resolution could not be persisted; execution remains blocked.") from exc

@app.post("/api/demo/risk-ledger/kill-switch")
async def demo_risk_ledger_kill_switch(request:DemoRiskKillSwitchRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if not request.active:
        raise HTTPException(status_code=400,detail="This endpoint only activates the demo kill switch. Use the guarded reset endpoint to deactivate it.")
    try:
        result=app.state.demo_risk_ledger.set_kill_switch(True,request.reason)
        app.state.risk_management_engine.set_kill_switch(True,request.reason)
        return {"activated":True,"kill_switch":result,"mode":"BINANCE_FUTURES_DEMO_ONLY"}
    except Exception as exc:
        raise HTTPException(status_code=503,detail="Could not persist demo kill switch; execution remains blocked.") from exc

@app.post("/api/demo/risk-ledger/reset")
async def demo_risk_ledger_reset(request:DemoRiskResetRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if not request.confirm_reset:
        raise HTTPException(status_code=400,detail="Explicit confirm_reset=true is required.")
    runtime=app.state.autonomous_paper_runtime
    if runtime.status().get("state") != "STOPPED":
        raise HTTPException(status_code=409,detail="Stop the paper runtime before resetting the demo risk kill switch.")
    try:
        status=app.state.demo_risk_ledger.status()
        if status["active_reservations"]:
            raise HTTPException(status_code=409,detail="Cannot reset while active reservations exist.")
        current_kill=status.get("kill_switch",{})
        # OPERATOR_EMERGENCY_HALT may be cleared only through this explicit,
        # authenticated reset after the durable reservation ledger is verified empty.
        allowed_reset_reasons={"PHASE68_MANUAL_RECONCILIATION_INCOMPLETE","RESTART_RECONCILIATION_INCOMPLETE","STARTUP_RECONCILIATION_REQUIRED","OPERATOR_EMERGENCY_HALT"}
        if current_kill.get("reason") not in allowed_reset_reasons:
            raise HTTPException(status_code=409,detail="Kill switch reason is not an eligible reconciliation-only halt; it will not be cleared by this workflow.")
        decision_kill=app.state.risk_management_engine.kill_switch_status()
        if decision_kill.get("active") and decision_kill.get("reason") not in allowed_reset_reasons:
            raise HTTPException(status_code=409,detail="Independent decision-engine kill switch is active for a non-reconciliation reason.")
        result=app.state.demo_risk_ledger.set_kill_switch(False,"OPERATOR_GUARDED_RESET_AFTER_VERIFIED_RECONCILIATION")
        # The Demo activation endpoint also halts the shared decision gate.
        # Clear that companion in-memory halt only after the durable Demo ledger
        # reset has succeeded and all reservations have been confirmed absent.
        app.state.risk_management_engine.set_kill_switch(False)
        return {"reset":True,"kill_switch":result,"decision_gate_kill_switch":app.state.risk_management_engine.kill_switch_status(),"execution_still_locked":True,"mode":"BINANCE_FUTURES_DEMO_ONLY"}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503,detail="Risk ledger unavailable; kill switch remains active.") from exc

# Phase 9 — Dummy market context endpoints (explicitly non-live)
@app.get("/api/market-context/status")
async def market_context_status():
    return {"phase":9,"provider":"dummy_ohlcv_api","data_mode":"DUMMY","is_live":False,"engine":"market_regime_context","message":"Dummy OHLCV API is enabled for integration testing. Replace provider with real exchange APIs later."}
@app.get("/api/market-context/candles/{symbol}")
async def market_context_candles(symbol:str,interval:str="1m",limit:int=Query(default=120,ge=40,le=500)):
    allowed={"1m","3m","5m","15m","1h"}
    if interval not in allowed: raise HTTPException(status_code=400,detail="Supported intervals: 1m, 3m, 5m, 15m, 1h")
    return app.state.market_context_dummy_api.get_candles(symbol,interval,limit)
@app.get("/api/market-context/regime/{symbol}")
async def market_context_regime(symbol:str,interval:str="1m",limit:int=Query(default=120,ge=40,le=500),fast_period:int=Query(default=12,ge=3,le=50),slow_period:int=Query(default=36,ge=4,le=200)):
    allowed={"1m","3m","5m","15m","1h"}
    if interval not in allowed: raise HTTPException(status_code=400,detail="Supported intervals: 1m, 3m, 5m, 15m, 1h")
    if slow_period<=fast_period: raise HTTPException(status_code=400,detail="slow_period must be greater than fast_period")
    payload=app.state.market_context_dummy_api.get_candles(symbol,interval,limit)
    try: return app.state.market_regime_context_engine.analyze(payload,fast_period,slow_period)
    except ValueError as exc: raise HTTPException(status_code=422,detail=str(exc))

# Phase 10 risk-management endpoints — advisory/calculation only
@app.get("/api/risk/status")
async def risk_engine_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    engine=app.state.risk_management_engine; paper=app.state.paper_trading_engine
    config=operator_control_state["config"]
    account=paper.account()
    live_gate=engine.evaluate_runtime_gate(account_equity=account.get("equity",0),closed_trades=paper.closed_trades,
        orders=paper.orders,positions=paper.positions,symbol="RISK_MONITOR",config=config,synchronized_book=True,
        proposed_trade_risk_cash=0,proposed_notional=0,proposed_leverage=1,risk_limit_basis_equity=account.get("initial_equity",account.get("equity",0)),fee_rate=paper.fee_rate)
    return {**engine.status(),"mode":"BINANCE_FUTURES_DEMO_ONLY","live_portfolio_gate":live_gate,
        "account":account,"execution_enabled":False}
@app.post("/api/risk/position-size")
async def risk_position_size(request:RiskSizingRequest):
    try: return app.state.risk_management_engine.calculate(request.model_dump())
    except ValueError as exc: raise HTTPException(status_code=422,detail=str(exc))
@app.post("/api/risk/portfolio-check")
async def risk_portfolio_check(request:PortfolioRiskRequest):
    try: return app.state.risk_management_engine.evaluate_portfolio(**request.model_dump())
    except ValueError as exc: raise HTTPException(status_code=422,detail=str(exc))

# Phase 13 — Offline historical backtesting (never fetches market data)
@app.get("/api/backtest/status")
async def backtest_status():
    return {"phase":13,"engine":"offline_backtesting","mode":"OFFLINE_HISTORICAL_CANDLES","data_is_live":False,"strategy":"EMA_CROSS baseline","exchange_api_calls":False,"metrics":["net_pnl","return_pct","win_rate","profit_factor","average_win","average_loss","max_drawdown","long_short_attribution"],"warning":"Candle-only baseline. Order-book strategy evaluation requires richer historical data and later integration."}
@app.post("/api/backtest/run")
async def run_backtest(request:BacktestRunRequest):
    try: return app.state.backtesting_engine.run([c.model_dump() for c in request.candles],request.config)
    except (ValueError,TypeError,KeyError) as exc: raise HTTPException(status_code=422,detail=str(exc))

# Phase 11 — Paper-only simulator endpoints; never call exchange execution
@app.get("/api/paper/status")
async def paper_status():
    return app.state.paper_trading_engine.status()
@app.get("/api/paper/persistence/status")
async def paper_persistence_status():
    result=app.state.paper_persistence_worker.status()
    result["state_recovered_on_startup"]=bool(getattr(app.state,"paper_state_recovered",False))
    return result
@app.get("/api/paper/account")
async def paper_account():
    return app.state.paper_trading_engine.account()
@app.get("/api/paper/orders")
async def paper_orders():
    engine=app.state.paper_trading_engine
    return {"mode":"BINANCE_FUTURES_DEMO_ONLY","real_orders":False,"orders":list(engine.orders[-500:]),"count":len(engine.orders)}
@app.post("/api/paper/orders")
async def paper_submit_order(request:PaperOrderRequest):
    risk_engine=app.state.risk_management_engine; paper_engine=app.state.paper_trading_engine
    if risk_engine.kill_switch_status()["active"]:
        raise HTTPException(status_code=423,detail="Emergency risk kill switch is active; paper entries are blocked.")
    if request.stop_loss_price is None:
        raise HTTPException(status_code=422,detail="Phase E requires a protective stop-loss for every new paper entry.")
    side=request.side.lower()
    if side not in ("long","short") or (side=="long" and request.stop_loss_price>=request.price) or (side=="short" and request.stop_loss_price<=request.price):
        raise HTTPException(status_code=422,detail="Stop-loss must be on the protective side of the entry price.")
    # Keep the legacy /api/paper simulator's historical 10% account-exposure guard
    # isolated from the Control-tab percentage used by autonomous Binance Demo entries.
    config={**operator_control_state["config"], "max_total_exposure_pct":10.0, "enforce_total_exposure":True}
    actual_risk=abs(request.price-request.stop_loss_price)*request.quantity+request.quantity*(request.price+request.stop_loss_price)*paper_engine.fee_rate
    notional=request.price*request.quantity
    account=paper_engine.account()
    gate=risk_engine.evaluate_runtime_gate(account_equity=account["equity"],closed_trades=paper_engine.closed_trades,
        orders=paper_engine.orders,positions=paper_engine.positions,symbol=request.symbol.upper(),config=config,
        synchronized_book=True,proposed_trade_risk_cash=actual_risk,proposed_notional=notional,proposed_leverage=request.leverage,risk_limit_basis_equity=account.get("initial_equity",account.get("equity",0)),fee_rate=paper_engine.fee_rate)
    if not gate["allowed"]:
        raise HTTPException(status_code=409,detail={"message":"Phase E risk gate rejected paper entry.","blockers":gate["blockers"],"risk":gate})
    try: return paper_engine.submit(request.model_dump())
    except ValueError as exc: raise HTTPException(status_code=422,detail=str(exc))
@app.post("/api/paper/manage/{symbol}")
async def paper_manage_position(symbol:str,request:PaperManagementRequest):
    try: return app.state.paper_trading_engine.update_management(symbol,request.model_dump(exclude_unset=True))
    except ValueError as exc: raise HTTPException(status_code=422,detail=str(exc))
@app.post("/api/paper/mark-price")
async def paper_mark_price(request:PaperMarkPriceRequest):
    try: return app.state.paper_trading_engine.mark(request.symbol,request.price)
    except ValueError as exc: raise HTTPException(status_code=422,detail=str(exc))
@app.post("/api/paper/close/{symbol}")
async def paper_close_position(symbol:str,request:PaperCloseRequest):
    try: return app.state.paper_trading_engine.close(symbol,request.price)
    except ValueError as exc: raise HTTPException(status_code=422,detail=str(exc))
@app.get("/api/paper/history")
async def paper_history(limit:int=Query(default=100,ge=1,le=500)):
    return app.state.paper_trading_engine.history(limit)
@app.post("/api/paper/reset")
async def paper_reset(request:PaperResetRequest):
    return app.state.paper_trading_engine.reset(request.initial_equity)

# Standalone Momentum Survival API. Both manual and automatic clients use this
# same read-only assessment contract; it never submits or authorizes an order.
async def _momentum_worker_request(method: str, path: str, payload: dict[str, Any] | None = None):
    base = getattr(app.state, "momentum_survival_worker_url", "")
    token = getattr(app.state, "momentum_survival_worker_token", "")
    if not base or not token:
        return {
            "engine": "momentum_survival",
            "status": "WORKER_NOT_CONFIGURED",
            "mode": "SHADOW_ONLY",
            "execution_authorized": False,
            "reason": "SEPARATE_RESEARCH_WORKER_NOT_CONFIGURED",
        }
    try:
        timeout = httpx.Timeout(0.8, connect=0.4, read=0.8, write=0.4, pool=0.4)
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.request(
                method, base + path,
                headers={"X-Momentum-Worker-Token": token},
                json=payload,
            )
        if response.status_code != 200:
            return {
                "engine": "momentum_survival",
                "status": "WORKER_UNAVAILABLE",
                "mode": "SHADOW_ONLY",
                "execution_authorized": False,
                "http_status": response.status_code,
            }
        result = response.json()
        if isinstance(result, dict):
            result["mode"] = "SHADOW_ONLY"
            result["execution_authorized"] = False
            return result
        return {"engine": "momentum_survival", "status": "INVALID_WORKER_RESPONSE",
                "mode": "SHADOW_ONLY", "execution_authorized": False}
    except Exception as exc:
        # A research-worker outage is data for the caller, never a trading halt.
        return {
            "engine": "momentum_survival",
            "status": "WORKER_UNAVAILABLE",
            "mode": "SHADOW_ONLY",
            "execution_authorized": False,
            "reason": type(exc).__name__,
        }


@app.get("/api/momentum-survival-executor/status")
async def momentum_survival_executor_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    executor = getattr(app.state, "momentum_survival_executor", None)
    if executor is None:
        raise HTTPException(status_code=503, detail="Momentum Survival Executor is not initialized.")
    return executor.status()


@app.post("/api/momentum-survival-executor/configure")
async def configure_momentum_survival_executor(
    payload: dict[str, Any],
    x_control_token: str | None = Header(default=None),
):
    control_auth(x_control_token)
    executor = getattr(app.state, "momentum_survival_executor", None)
    if executor is None:
        raise HTTPException(status_code=503, detail="Momentum Survival Executor is not initialized.")

    horizon = payload.get("prediction_horizon_seconds")
    threshold = payload.get("markov_exit_threshold_pct")
    observations = payload.get("min_observations")
    consecutive_hits = payload.get("consecutive_threshold_hits")
    if all(value is None for value in (horizon, threshold, observations, consecutive_hits)):
        raise HTTPException(status_code=422, detail="Provide at least one Momentum Survival Markov setting.")

    # Validate every supplied value before mutating runtime configuration.
    if horizon is not None and (isinstance(horizon, bool) or not isinstance(horizon, (int, float)) or not math.isfinite(float(horizon)) or not 1 <= float(horizon) <= 60):
        raise HTTPException(status_code=422, detail="Prediction horizon must be between 1 and 60 seconds.")
    if threshold is not None and (isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or not math.isfinite(float(threshold)) or not 1 <= float(threshold) <= 90):
        raise HTTPException(status_code=422, detail="Markov threshold must be between 1 and 90 percent.")
    if observations is not None and (isinstance(observations, bool) or not isinstance(observations, int) or not 1 <= observations <= 80):
        raise HTTPException(status_code=422, detail="Number of observations must be an integer between 1 and 80.")
    if consecutive_hits is not None and (isinstance(consecutive_hits, bool) or not isinstance(consecutive_hits, int) or not 1 <= consecutive_hits <= 80):
        raise HTTPException(status_code=422, detail="Consecutive threshold hits must be an integer between 1 and 80.")

    if horizon is not None:
        executor.engine.config.horizon_seconds = float(horizon)
    if threshold is not None:
        executor.engine.config.markov_exit_probability = float(threshold) / 100.0
    if observations is not None:
        executor.engine.config.min_samples_for_exit = observations
    if consecutive_hits is not None:
        executor.engine.config.persistence_observations = consecutive_hits

    logger.info(
        "MOMENTUM_SURVIVAL_MARKOV_CONFIG_UPDATED horizon_seconds=%.2f exit_threshold_pct=%.2f min_observations=%d consecutive_threshold_hits=%d critical_threshold_pct=%.2f",
        executor.engine.config.horizon_seconds,
        executor.engine.config.markov_exit_probability * 100.0,
        executor.engine.config.min_samples_for_exit,
        executor.engine.config.persistence_observations,
        executor.engine.config.markov_critical_exit_probability * 100.0,
    )
    return executor.status()


@app.get("/api/momentum-survival/status")
async def momentum_survival_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    return await _momentum_worker_request("GET", "/api/momentum-survival/status")


@app.post("/api/momentum-survival/assess")
async def momentum_survival_assess(payload: dict[str, Any], x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    symbol = str(payload.get("symbol") or "").upper()
    side = str(payload.get("side") or "").upper()
    if not symbol or not symbol.isalnum() or not symbol.endswith("USDT") or side not in {"BUY", "SELL"}:
        raise HTTPException(status_code=422, detail="A valid USDT symbol and BUY/SELL side are required.")
    tp, sl = payload.get("take_profit_pct"), payload.get("stop_loss_pct")
    if (tp is None) != (sl is None):
        raise HTTPException(status_code=422, detail="Take-profit and stop-loss percentages must be supplied together.")
    worker_payload = {"symbol": symbol, "side": side}
    if tp is not None:
        worker_payload.update({
            "take_profit_pct": tp, "stop_loss_pct": sl,
            "fee_round_trip_pct": payload.get("fee_round_trip_pct"),
            "slippage_round_trip_pct": payload.get("slippage_round_trip_pct"),
            "funding_cost_pct": payload.get("funding_cost_pct"),
        })
    return await _momentum_worker_request(
        "POST", "/api/momentum-survival/assess", worker_payload
    )

# Operator controls (API-only state; autonomous engine integration is not yet enabled)
app.include_router(operator_control_router)
app.include_router(pressure_scalper_router)
app.include_router(independent_exits_router)

# Infrastructure readiness summary. This endpoint is diagnostic and never enables execution.
@app.get("/api/infrastructure/status")
async def infrastructure_status():
    database_status = await database.status(refresh=True)
    diagnostics = app.state.monitoring_service.diagnostics(app)
    return {        "service": "orderflow-scalper-api",
        "status": "ready" if diagnostics["status"] == "ok" and database_status.get("connected") else "degraded",
        "core_components_ready": diagnostics["status"] == "ok",
        "database_required_for_testing": True,
        "mode": "BINANCE_FUTURES_DEMO_ONLY",
        "live_execution_enabled": False,
        "deployment": {
            "platform": os.getenv("RENDER", "unknown"),
            "instance_id": os.getenv("RENDER_INSTANCE_ID", "unknown"),
        },
        "components": diagnostics,
        "database": database_status,
        "market_data": {
            "primary_stream": app.state.multi_symbol_feeder.status(),
            "unified_data": app.state.unified_market_data.get_status(),
            "exchange_connections": await app.state.exchange_manager.status(),
        },
    }

@app.get("/api/exchange-rules/status")
async def exchange_rules_status():
    manager = getattr(app.state, "exchange_rules_manager", None)
    if manager is None:
        return {"status": "UNAVAILABLE", "reason": "MANAGER_NOT_INITIALIZED"}
    return manager.status()

@app.get("/ready")
async def readiness():
    diagnostics = app.state.monitoring_service.diagnostics(app)
    if diagnostics["status"] != "ok":
        raise HTTPException(status_code=503, detail={"status": "not_ready", "components": diagnostics["initialized_components"]})
    return {"status": "ready", "mode": "BINANCE_FUTURES_DEMO_ONLY", "live_execution_enabled": False}


@app.get("/api/connectivity/binance/diagnostics")
async def binance_connectivity_diagnostics():
    """Backend-origin Binance connectivity checks; read-only, never places orders."""
    return await run_binance_diagnostics()

# Phase D — deterministic trade-management evaluation (advisory; paper-only)
@app.get("/api/trade-management/status")
async def trade_management_status():
    return app.state.trade_management_engine.describe()

@app.post("/api/trade-management/evaluate")
async def trade_management_evaluate(request: PhaseDManagementEvaluationRequest):
    try:
        config = TradeManagementConfig(**request.config)
        engine = TradeManagementEngine(config)
        result = engine.evaluate(request.position, request.market, request.now_seconds)
        return {**result.__dict__, "management_notes": list(result.management_notes), "mode": "BINANCE_FUTURES_DEMO_ONLY", "execution_performed": False}
    except (ValueError, TypeError, KeyError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))
