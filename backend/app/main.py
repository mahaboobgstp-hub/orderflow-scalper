import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Query, Header
from fastapi.responses import Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from typing import Any
from app.config import settings
from app.api.independent_exits import router as independent_exits_router
from app.api.market_alerts import router as market_alerts_router
from app.database.supabase_client import database
from app.database.repository import repository
from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.binance_percentage_executor import BinancePercentageExecutor
from app.execution.early_reversal_executor import IndependentEarlyReversalExecutor
from app.services.exchange_rules_manager import ExchangeRulesManager
from app.execution.independent_flow_engine import IndependentFlowExecutionEngine
from app.momentum_survival_executor import IndependentMomentumSurvivalExecutor
from app.services.flow_trade_reporting import collect_demo_report, build_trade_workbook
from app.services.binance_connectivity_diagnostics import run_binance_diagnostics
from app.execution.order_service import DemoOrderService, OrderRejected
from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor
from app.execution.risk_ledger import SQLiteRiskLedger, RiskLimits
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

def _momentum_survival_execution_enabled() -> bool:
    """Legacy environment flags must never grant account-wide exit authority."""
    return False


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
    # Flow recovery is exchange-primary and independent of Supabase. Perform a
    # read-only Binance Demo reconciliation at API startup so the Flow recovery
    # state is observable even when the global autonomous runtime's Supabase
    # session/risk-ledger restoration is unavailable. This never starts entries.
    try:
        flow_recovery = await app.state.independent_flow_engine.recover_primary_state_from_exchange()
        logger.info(
            "FLOW_STARTUP_EXCHANGE_RECOVERY ready=%s recovered=%s blocked=%s",
            flow_recovery.get("ready"),
            flow_recovery.get("recovered_symbols", []),
            flow_recovery.get("blocked_positions", []),
        )
    except Exception as flow_recovery_exc:
        logger.error(
            "FLOW_STARTUP_EXCHANGE_RECOVERY_BLOCKED error=%s detail=%s",
            type(flow_recovery_exc).__name__, str(flow_recovery_exc)[:240],
        )
        # Startup remains available for read-only diagnostics. Flow's explicit
        # start endpoint repeats recovery and remains fail-closed on any issue.
    # The timer worker is process-scoped, not strategy-scoped: stopping Flow/Five-Equation
    # must not stop countdowns for positions already registered from confirmed fills.
    app.state.independent_flow_engine.exchange_timer_executor.start()
    # Percentage closing is a separate account-position monitor. It owns no
    # market scanner subscriptions and does not call Flow/Five-Equation logic.
    app.state.percentage_executor = BinancePercentageExecutor(app.state.demo_order_service.client)
    app.state.percentage_executor.start()
    # Momentum Survival runs in this same API process, alongside the timer
    # executor. This avoids a separate idle-prone Free web-service lifecycle.
    # It owns a separate Binance client, private user stream and position-scoped
    # market-data feeder; it never shares or mutates the scanner's subscriptions.
    momentum_client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
    momentum_executor = IndependentMomentumSurvivalExecutor(momentum_client)
    # Fail closed on every API process start. Only the authenticated Flow-tab
    # checkbox may grant authority, and only while the Flow engine is running.
    momentum_executor.configure(enabled=False)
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
    # Do not start the account monitor at API startup. It is started on explicit
    # opt-in during an active Flow session and stopped when permission is revoked.
    logger.info(
        "MOMENTUM_SURVIVAL_MAIN_API_RUNTIME_READY enabled=%s worker_running=%s",
        momentum_executor.enabled,
        momentum_executor.status()["worker_running"],
    )
    # Early Reversal Exit owns a separate Binance client, position reconciliation,
    # market-data feeder and close lifecycle. It never calls an entry engine.
    reversal_client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
    reversal_executor = IndependentEarlyReversalExecutor(reversal_client)
    reversal_feeder = MultiSymbolOrderBookFeeder(
        on_book=reversal_executor.ingest_book,
        on_trade=reversal_executor.ingest_trade,
        max_symbols=800,
    )
    reversal_executor.feeder = reversal_feeder
    app.state.early_reversal_executor = reversal_executor
    app.state.early_reversal_executor_feeder = reversal_feeder
    app.state.early_reversal_executor_client = reversal_client
    await reversal_feeder.set_symbols([])
    reversal_executor.start()
    logger.info("EARLY_REVERSAL_EXECUTOR_RUNTIME_STARTED enabled=%s", reversal_executor.enabled)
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
        # Process only the order/fill represented by this private event.
        # Account-wide reconciliation is deliberately excluded from this
        # latency-sensitive callback: Flow owns its exchange-primary,
        # symbol-scoped position/protection recovery directly against Binance.
        # The separate legacy risk-ledger path must never delay Flow SL/TP.
        started_ns = time.perf_counter_ns()
        result = await app.state.demo_order_service.process_private_order_event(event)
        logger.info(
            "DEMO_PRIVATE_EVENT_PROCESSED event=%s symbol=%s elapsed_ms=%.3f account_snapshot=SKIPPED flow_reconciliation=BINANCE_SYMBOL_SCOPED",
            str(event.get("e") or "UNKNOWN"),
            str((event.get("o") or {}).get("s") or "UNKNOWN") if isinstance(event.get("o"), dict) else "UNKNOWN",
            (time.perf_counter_ns() - started_ns) / 1_000_000,
        )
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
        app.state.monitoring_service.record('INFO','startup_complete',{'exchange_adapters':0,'primary_market_data':'BINANCE_FUTURES_DEMO'})
        logger.info('BACKEND_STARTUP_COMPLETED mode=BINANCE_FUTURES_DEMO_ONLY operational_store=RENDER_LOGS')
        yield
    except Exception as exc:
        app.state.monitoring_service.record('ERROR','startup_or_runtime_error',{'error_type':type(exc).__name__})
        logger.exception('Application lifecycle error')
        raise
    finally:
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
        try:
            await app.state.early_reversal_executor.stop()
        except Exception:
            logger.exception("Early Reversal Executor shutdown error")
        try:
            await app.state.early_reversal_executor_feeder.stop()
        except Exception:
            logger.exception("Early Reversal market-data feeder shutdown error")
        try:
            await app.state.early_reversal_executor_client.aclose()
        except Exception:
            logger.exception("Early Reversal Binance client shutdown error")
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
        logger.info('BACKEND_SHUTDOWN_INITIATED mode=BINANCE_FUTURES_DEMO_ONLY operational_store=RENDER_LOGS')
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

        return response
    except Exception as exc:
        if hasattr(app.state,"monitoring_service"):
            app.state.monitoring_service.record("ERROR","request_exception",{"method":request.method,"path":request.url.path,"error_type":type(exc).__name__})
        logger.exception("Unhandled request exception")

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
    """Exchange-derived Flow metrics; skipped opportunity telemetry is not held by Binance."""
    control_auth(x_control_token)
    from datetime import date, datetime, time as day_time, timedelta, timezone
    from zoneinfo import ZoneInfo
    try:
        start_day = date.fromisoformat(start_date)
        end_day = date.fromisoformat(end_date)
        if end_day < start_day or (end_day - start_day).days > 89:
            raise ValueError("Choose a valid date range of up to 90 days.")
        ist = ZoneInfo("Asia/Kolkata")
        start_at = datetime.combine(start_day, day_time.min, tzinfo=ist)
        end_at = datetime.combine(end_day + timedelta(days=1), day_time.min, tzinfo=ist)
        start_ms = int(start_at.astimezone(timezone.utc).timestamp() * 1000)
        end_ms = int(end_at.astimezone(timezone.utc).timestamp() * 1000) - 1
        engine = app.state.independent_flow_engine
        symbols = set(engine.watchlist) | set(engine.open_positions)
        report = await collect_demo_report(engine.client, sorted(symbols), start_ms, end_ms)
        flow_trades = [row for row in report.get("trades", []) if row.get("Trade Source") == "FLOW"]
        flow_orders = [row for row in report.get("orders", [])
                       if str(row.get("clientOrderId") or "").startswith("flowv1")]
        closing = [row for row in flow_trades if float(row.get("Realized P&L (USDT)") or 0) != 0]
        profit = sum(float(row.get("Realized P&L (USDT)") or 0) for row in closing if float(row.get("Realized P&L (USDT)") or 0) > 0)
        loss = sum(float(row.get("Realized P&L (USDT)") or 0) for row in closing if float(row.get("Realized P&L (USDT)") or 0) < 0)
        commission = sum(float(row.get("Commission (USDT)") or 0) for row in flow_trades
                         if str(row.get("Commission Asset") or "").upper() == "USDT")
        outcomes = [{
            "event_id": f"BINANCE:{row.get('Symbol')}:{row.get('Trade ID')}",
            "symbol": row.get("Symbol"), "side": row.get("Side"),
            "outcome_reason": "BINANCE_REALIZED_PNL",
            "realized_pnl_usdt": row.get("Realized P&L (USDT)"),
            "execution_time": row.get("Execution Time (UTC)"),
        } for row in sorted(closing, key=lambda item: item.get("Execution Time (UTC)", ""), reverse=True)[:50]]
        return {
            "identified": None,
            "taken": len({str(row.get("orderId")) for row in flow_orders if row.get("orderId")}),
            "closed": len({str(row.get("Order ID")) for row in closing if row.get("Order ID")}),
            "active": len(engine.open_positions),
            "skipped": None, "rejected": None, "execution_event_gaps": None,
            "gross_realized_pnl_usdt": round(profit + loss, 8),
            "commission_usdt": round(commission, 8),
            "net_realized_pnl_before_funding_usdt": round(profit + loss - commission, 8),
            "funding_attribution": "NOT_AVAILABLE_PER_STRATEGY_FROM_BINANCE_ACCOUNT_INCOME",
            "outcomes": outcomes,
            "exit_reason_breakdown": [],
            "data_limitations": [
                "Binance does not record unexecuted opportunities, skipped signals, or rejected strategy decisions.",
                "Funding income is account-wide and cannot be attributed to Flow when other/manual positions share the account.",
                "Exit reason attribution is strategy telemetry, not an exchange execution field."
            ],
            "start_date": start_day.isoformat(), "end_date": end_day.isoformat(),
            "timezone": "Asia/Kolkata", "persistence_status": "BINANCE_EXCHANGE",
            "source": "BINANCE_FUTURES_DEMO_USER_TRADES_AND_ORDER_HISTORY",
            "exchange_execution_count": len(flow_trades),
            "profit_closing_fills": sum(1 for row in closing if float(row.get("Realized P&L (USDT)") or 0) > 0),
            "loss_closing_fills": sum(1 for row in closing if float(row.get("Realized P&L (USDT)") or 0) < 0),
        }
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=502, detail=f"Binance Demo Flow metrics unavailable: {exc}") from exc
    except Exception as exc:
        logger.exception("Binance-derived Independent Flow metrics unavailable")
        raise HTTPException(status_code=503, detail="Binance Flow metrics are temporarily unavailable; unavailable values were not replaced with zero.") from exc


@app.get("/api/independent-flow/scorecards")
async def independent_flow_scorecards(
    hours: int = Query(default=10, ge=1, le=720),
    x_control_token: str | None = Header(default=None),
):
    """Historical Flow scorecards reconstructed from Binance exchange records."""
    control_auth(x_control_token)
    from datetime import datetime, timedelta, timezone
    end_at = datetime.now(timezone.utc)
    start_at = end_at - timedelta(hours=hours)
    start_ms = int(start_at.timestamp() * 1000)
    end_ms = int(end_at.timestamp() * 1000)
    try:
        engine = app.state.independent_flow_engine
        symbols = set(engine.watchlist) | set(engine.open_positions)
        report = await collect_demo_report(engine.client, sorted(symbols), start_ms, end_ms)
        flow_trades = [row for row in report.get("trades", []) if row.get("Trade Source") == "FLOW"]
        flow_orders = [row for row in report.get("orders", [])
                       if str(row.get("clientOrderId") or "").startswith("flowv1")]
        closing = [row for row in flow_trades if float(row.get("Realized P&L (USDT)") or 0) != 0]
        profit_rows = [row for row in closing if float(row.get("Realized P&L (USDT)") or 0) > 0]
        loss_rows = [row for row in closing if float(row.get("Realized P&L (USDT)") or 0) < 0]
        gross_pnl = sum(float(row.get("Realized P&L (USDT)") or 0) for row in closing)
        commission = sum(float(row.get("Commission (USDT)") or 0) for row in flow_trades
                         if str(row.get("Commission Asset") or "").upper() == "USDT")
        def turnover(rows):
            return sum(abs(float(row.get("Quote Quantity (USDT)") or 0)) for row in rows)
        closed_order_ids = {str(row.get("Order ID")) for row in closing if row.get("Order ID")}
        return {
            "status": "AVAILABLE",
            "source": "BINANCE_FUTURES_DEMO_USER_TRADES_AND_ORDER_HISTORY",
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "hours": hours,
            "start_at": start_at.isoformat(),
            "end_at": end_at.isoformat(),
            "executed_positions": len({str(row.get("orderId")) for row in flow_orders if row.get("orderId")}),
            "closed_positions": len(closed_order_ids),
            "profit_exits": len(profit_rows),
            "loss_exits": len(loss_rows),
            "profit_trade_turnover": round(turnover(profit_rows), 8),
            "loss_trade_turnover": round(turnover(loss_rows), 8),
            "executed_trade_turnover": round(turnover(flow_trades), 8),
            "gross_pnl": round(gross_pnl, 8),
            "commission": round(commission, 8),
            "net_pnl": round(gross_pnl - commission, 8),
            "pnl_reconciled_exits": len(closing),
            "pnl_unreconciled_exits": None,
            "funding_attribution": "NOT_AVAILABLE_PER_STRATEGY_FROM_BINANCE_ACCOUNT_INCOME",
            "active_positions": len(engine.open_positions),
            "note": "Closing fills are exchange-derived; fill counts can exceed completed position counts. Funding and exit-reason attribution are not reliably separable by strategy when the account also has manual trades."
        }
    except BinanceDemoError as exc:
        raise HTTPException(status_code=502, detail=f"Binance Demo Flow scorecards unavailable: {exc}") from exc
    except Exception as exc:
        logger.exception("Binance-derived Independent Flow scorecards unavailable")
        raise HTTPException(status_code=503, detail="Binance Flow scorecards are temporarily unavailable; unavailable values were not replaced with zero.") from exc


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
        # Watchlist is selected in the app and held in backend memory for this
        # process. Do not persist this lightweight setting through Supabase.
        return await app.state.independent_flow_engine.configure_watchlist(request.symbols, persist=False)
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
        return await app.state.independent_flow_engine.start_shadow_only()
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.post("/api/independent-flow/start")
async def independent_flow_start(request: IndependentFlowStartRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    if not settings.execution_enabled:
        raise HTTPException(status_code=423, detail="Server Binance Demo execution is disabled.")
    try:
        # Momentum Survival remains opt-in; starting Flow does not silently
        # grant any independent exit executor permission.
        return await app.state.independent_flow_engine.start(margin_usdt=request.margin_usdt, leverage=request.leverage)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except BinanceDemoError as exc:
        raise HTTPException(status_code=423, detail=str(exc))


@app.post("/api/independent-flow/stop")
async def independent_flow_stop(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    # Revoke Momentum Survival permission before stopping Flow. This blocks
    # both Markov and hazardous-entry paths before any further Binance close.
    momentum_executor = getattr(app.state, "momentum_survival_executor", None)
    if momentum_executor is not None:
        momentum_executor.configure(enabled=False)
        await momentum_executor.stop()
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