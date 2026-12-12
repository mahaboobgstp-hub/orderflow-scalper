import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Query, Header
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from typing import Any
from app.config import settings
from app.database.supabase_client import database
from app.database.repository import repository
from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.binance_environment import BinanceExecutionEnvironment, load_binance_environment
from app.execution.binance_live_client import BinanceLiveClient, BinanceLiveError
from app.services.binance_connectivity_diagnostics import run_binance_diagnostics
from app.execution.order_service import DemoOrderService, OrderRejected
from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor, BinanceLiveUserDataMonitor
from app.execution.risk_ledger import SQLiteRiskLedger, RiskLimits
from app.execution.postgres_risk_ledger import PostgresRiskLedger, PostgresRiskLedgerError
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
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
from app.services.candidate_lifecycle import CandidateLifecycle, validate_candidate_freshness
import logging
from datetime import datetime, timezone
import hashlib
import math
import os
import time

logging.basicConfig(level=os.getenv('LOG_LEVEL','INFO').upper(),format='%(asctime)s %(levelname)s %(name)s %(message)s')
logger=logging.getLogger('orderflow-scalper')

async def execute_autonomous_candidate(candidate: dict[str, Any], config: dict[str, Any], environment: str = "DEMO") -> dict[str, Any]:
    """Route a qualified signal through its isolated Binance Futures execution environment."""
    selected = str(environment or "").strip().upper()
    if selected not in {"DEMO", "LIVE"}:
        return {"status": "BLOCKED", "reason": "UNSUPPORTED_BINANCE_EXECUTION_ENVIRONMENT"}
    is_live = selected == "LIVE"
    mode_label = "BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO_ONLY"
    execution_mode = "AUTONOMOUS_LIVE" if is_live else "AUTONOMOUS_DEMO"
    execution_requested = (config.get("live_auto_execution_enabled") is True and config.get("entry_mode") == "AUTONOMOUS_LIVE") if is_live else (config.get("demo_auto_execution_enabled") is True and config.get("entry_mode") == "AUTONOMOUS_DEMO")
    if not execution_requested:
        return {"status": "BLOCKED", "reason": f"OPERATOR_{selected}_EXECUTION_SWITCH_OFF"}
    feature_enabled = app.state.live_server_execution_enabled if is_live else settings.execution_enabled
    if not feature_enabled:
        return {"status": "BLOCKED", "reason": f"SERVER_{selected}_EXECUTION_FEATURE_FLAG_OFF"}
    service = app.state.live_order_service if is_live else app.state.demo_order_service
    risk_ledger = app.state.live_risk_ledger if is_live else app.state.demo_risk_ledger
    risk_engine = app.state.live_phase6_risk_engine if is_live else app.state.phase6_risk_engine
    storage_ready = app.state.live_risk_storage_ready if is_live else app.state.demo_risk_storage_ready
    storage_provider = app.state.live_risk_storage_provider if is_live else app.state.demo_risk_storage_provider
    expected_provider = "supabase_live_prefixed_postgres" if is_live else "supabase_postgres"
    expected_base_url = "https://fapi.binance.com" if is_live else "https://demo-fapi.binance.com"
    if not storage_ready or storage_provider != expected_provider or risk_ledger is None or service is None or risk_engine is None:
        return {"status": "BLOCKED", "reason": f"VERIFIED_{selected}_RISK_LEDGER_AND_CLIENT_REQUIRED"}
    if is_live:
        runtime = getattr(app.state, "autonomous_paper_runtime", None)
        monitor = getattr(app.state, "live_user_data_monitor", None)
        reconciliation = getattr(app.state, "live_risk_reconciliation", {}) or {}
        if runtime is None or getattr(runtime, "live_execution_router_ready", False) is not True:
            return {"status": "BLOCKED", "reason": "LIVE_EXECUTION_ROUTER_NOT_CERTIFIED"}
        if monitor is None or monitor.connected is not True or reconciliation.get("complete") is not True:
            return {"status": "BLOCKED", "reason": "LIVE_PRIVATE_STREAM_OR_RECONCILIATION_NOT_READY"}
        if (getattr(app.state, "live_read_only_preflight", None) or {}).get("read_only_preflight_passed") is not True:
            return {"status": "BLOCKED", "reason": "LIVE_READ_ONLY_PREFLIGHT_NOT_PASSED"}
    try:
        if getattr(service.client, "base_url", expected_base_url) != expected_base_url:
            return {"status": "BLOCKED", "reason": f"BINANCE_{selected}_HOST_MISMATCH"}
        if is_live:
            position_mode = await service.client.get_position_mode()
            if not isinstance(position_mode, dict) or position_mode.get("dualSidePosition") is not False:
                risk_ledger.set_kill_switch(True, "LIVE_POSITION_MODE_NOT_ONE_WAY")
                return {"status":"BLOCKED","reason":"LIVE_POSITION_MODE_NOT_ONE_WAY"}
        kill = risk_ledger.kill_switch_status()
        if kill.get("active") is not False:
            return {"status": "BLOCKED", "reason": f"PERSISTENT_{selected}_RISK_KILL_SWITCH_ACTIVE"}
    except Exception:
        return {"status": "BLOCKED", "reason": f"PERSISTENT_{selected}_RISK_LEDGER_UNAVAILABLE"}

    if not isinstance(candidate, dict) or candidate.get("status") != "ELIGIBLE_DEMO_CANDIDATE":
        return {"status": "BLOCKED", "reason": "STAGE_6_2_CANDIDATE_NOT_ELIGIBLE"}
    symbol = str(candidate.get("symbol", "")).upper()
    side = str(candidate.get("side", "")).upper()
    if side not in {"BUY", "SELL"} or candidate.get("exchange") != "binance":
        return {"status": "BLOCKED", "reason": f"BINANCE_FUTURES_{selected}_ONLY"}
    lifecycle = CandidateLifecycle(candidate)
    lifecycle.transition("QUEUED")
    try:
        client = service.client
        lifecycle.transition("PREFLIGHT")
        # These reads do not depend on one another. Run them concurrently so
        # network latency is paid once rather than serially three times.
        timeout_seconds = max(1.0, min(15.0, float(config.get("live_preflight_timeout_seconds" if is_live else "demo_preflight_timeout_seconds", 8.0))))
        book, filters, account = await asyncio.wait_for(
            asyncio.gather(
                client.get_book_ticker(symbol),
                service.get_symbol_filters(symbol),
                client.get_account(),
            ),
            timeout=timeout_seconds,
        )
        quote_observed_at_ms = int(time.time() * 1000)
        equity = float(account.get("totalWalletBalance", 0))
        if not math.isfinite(equity) or equity <= 0:
            return lifecycle.reject(f"BINANCE_{selected}_WALLET_EQUITY_UNAVAILABLE")

        lifecycle.transition("REVALIDATING")
        market_book = app.state.unified_market_data.get_book("binance", symbol)
        max_drift = max(0.1, min(5.0, float(config.get("candidate_max_price_drift_pct", 1.0))))
        freshness = validate_candidate_freshness(
            candidate,
            {**book, "observed_at_ms": quote_observed_at_ms},
            market_book,
            now_ms=quote_observed_at_ms,
            max_price_drift_pct=max_drift,
        )
        if freshness.get("valid") is not True:
            return lifecycle.reject(freshness.get("reason", "CANDIDATE_FRESHNESS_REVALIDATION_FAILED"))
        signal_expires_at_ms = candidate.get("expires_at_ms")
        if isinstance(signal_expires_at_ms, bool) or not isinstance(signal_expires_at_ms, (int, float)) or quote_observed_at_ms > int(signal_expires_at_ms):
            return lifecycle.reject("SIGNAL_EXPIRED_BEFORE_EXECUTION_VALIDATION")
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
        if is_live:
            requested_leverage = min(requested_leverage, 5)
        stop_pct = float(config.get("initial_stop_loss_pct", 1.0))
        rr = float(config.get("min_risk_reward", 1.5))
        take_pct = min(99.0, stop_pct * rr)
        # Let the risk engine calculate the largest quantity allowed by the
        # operator risk budget and notional cap. A global base-asset quantity
        # ceiling is not portable across symbols (especially low-priced contracts).
        # The exchange-specific max_quantity filter is enforced in Phase6RiskEngine.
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
                max_total_exposure_pct=float(config.get("max_total_exposure_pct", 25.0)),
                max_position_notional_pct=float(config.get("max_position_notional_pct", 25.0)),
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
                    "account_equity": equity, "risk_per_trade_pct": limits.max_risk_per_trade_pct,
                    "max_position_notional_pct": limits.max_position_notional_pct,
                    "requested_quantity_cap": requested_qty, "exchange_max_quantity": filters.get("max_quantity"),
                    "min_quantity": filters.get("min_quantity"), "min_notional": filters.get("min_notional"),
                    "quantity_step": filters.get("quantity_step"), "stop_loss_pct": stop_pct,
                    "leverage": leverage,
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
                    service.get_symbol_filters(symbol),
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
            if not math.isfinite(equity) or equity <= 0:
                return lifecycle.reject(f"BINANCE_{selected}_WALLET_EQUITY_UNAVAILABLE")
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
            "mode": mode_label, "exchange_order_submission": False, "paper_order_submission": False,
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
            ((mode_label + ":") + candidate_identity).encode()
        ).hexdigest()
        reserved = {
            "idempotency_key": "phase6_" + reservation_digest[:48],
            "client_order_id": "p6_" + reservation_digest[:24],
        }
        execution = await service.execute_protected_demo_order(
            idempotency_key=reserved["idempotency_key"], client_order_id=reserved["client_order_id"],
            symbol=symbol, side=side, quantity=size["quantity"], entry_price=reference_price,
            stop_loss_price=protection["plan"]["stop_loss_price"],
            take_profit_price=protection["plan"]["take_profit_price"],
            stop_loss_pct=stop_pct, take_profit_pct=take_pct,
            leverage=leverage, equity=equity, limits=limits,
            max_slippage_pct=float(config.get("max_adverse_slippage_pct", 0.25)),
            execution_mode=execution_mode,
            submission_deadline_ms=int(live_candidate["expires_at_ms"]),
        )
        lifecycle.transition("RESERVED")
        lifecycle.transition("ORDER_SUBMITTED")
        reserved["reservation"] = execution.get("reservation")
        audit_persisted = False
        if execution.get("status") == "PROTECTED":
            audit_persisted = await (repository.live_trade_audit if is_live else repository.demo_trade_audit)(
                idempotency_key=reserved["idempotency_key"], symbol=symbol, side=side,
                candidate_id=candidate.get("candidate_id"), execution_status="PROTECTED",
                config_version=operator_control_module.config_version,
                decision_snapshot={"candidate":candidate,"operator_config":config,
                    "requested_leverage":requested_leverage,"effective_leverage":leverage,
                    "binance_max_leverage_for_notional":int(bracket["max_leverage"]),
                    "risk_sizing":sizing,"protective_plan":protection,"risk_reservation":reserved,
                    "execution":execution,"entry_reference_price":reference_price,"equity_at_entry":equity,
                    "captured_at":datetime.now(timezone.utc).isoformat()})
        if execution.get("status") == "PROTECTED":
            lifecycle.transition("PROTECTED")
        else:
            return lifecycle.reject(execution.get("status") or f"{selected}_EXECUTION_NOT_PROTECTED")
        return {
            "status": ("PROTECTED_LIVE_POSITION" if is_live else "PROTECTED_DEMO_POSITION") if execution.get("status") == "PROTECTED" else execution.get("status"),
            "mode": mode_label, "candidate_id": candidate.get("candidate_id"),
            "candidate_lifecycle": lifecycle.snapshot(), "freshness_validation": freshness, "final_freshness_validation": final_freshness,
            "requested_leverage": requested_leverage, "effective_leverage": leverage,
            "binance_max_leverage_for_notional": int(bracket["max_leverage"]),
            "leverage_fallback_applied": leverage < requested_leverage,
            "risk_sizing": sizing, "risk_reservation": reserved,
            "protective_plan": protection, "execution": execution, "trade_audit_persisted": audit_persisted, "live_execution_enabled": is_live,
        }
    except (OrderRejected, BinanceDemoError, asyncio.TimeoutError) as exc:
        if lifecycle is not None:
            reason = str(exc).strip()[:200] or (
                "BINANCE_PREFLIGHT_TIMEOUT" if isinstance(exc, asyncio.TimeoutError) else type(exc).__name__
            )
            return lifecycle.reject(reason)
        return {"status": "REJECTED", "reason": str(exc)[:240]}
    except Exception as exc:
        logger.exception("Autonomous Binance %s execution failed", selected)
        try:
            risk_ledger.set_kill_switch(True, f"AUTONOMOUS_{selected}_EXECUTION_FAILURE")
        except Exception:
            pass
        if lifecycle is not None:
            result = lifecycle.reject(type(exc).__name__, status="HALTED")
            result["risk_kill_switch_requested"] = True
            return result
        return {"status": "HALTED", "reason": type(exc).__name__, "risk_kill_switch_requested": True}


async def execute_autonomous_demo_candidate(candidate: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
    return await execute_autonomous_candidate(candidate, config, "DEMO")


async def execute_autonomous_live_candidate(candidate: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
    return await execute_autonomous_candidate(candidate, config, "LIVE")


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
    def publish_synced_demo_book(book):
        # Per-symbol feeder publishes only synchronized, fresh sequence books.
        symbol=book.get("symbol","BTCUSDT")
        engine.process("binance", {"topic":f"orderbook.{symbol}","type":"snapshot","data":{
            "s":symbol,"b":book.get("bids",[]),"a":book.get("asks",[]),"u":book.get("last_update_id")}})
    feeder=MultiSymbolOrderBookFeeder(on_book=publish_synced_demo_book,on_trade=lambda trade: engine.process('binance',trade),max_symbols=None,on_environment_change=lambda selected: engine.clear_exchange("binance")); app.state.multi_symbol_feeder=feeder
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
        # Private events only wake the service. Entry and reduce-side fills are
        # reconciled from authoritative Binance Demo REST order/trade history.
        return await app.state.demo_order_service.process_private_order_event(event)

    app.state.binance_user_data_monitor = BinanceDemoUserDataMonitor(
        client=app.state.demo_order_service.client,
        on_event=process_private_order_event,
        on_disconnect=handle_private_stream_disconnect,
    )
    app.state.phase6_risk_engine=Phase6RiskEngine(ledger=app.state.demo_risk_ledger)
    # Retire the legacy account-wide startup reconciliation. The reservation-
    # scoped order lifecycle remains active in DemoOrderService.
    app.state.demo_risk_reconciliation={"status":"RETIRED","complete":None,"reason":"ORDER_SCOPED_LIFECYCLE_IS_AUTHORITATIVE"}

    # Live has a separate prefixed Postgres ledger and credentials. Startup only
    # verifies read access; LIVE_NOT_ARMED is never cleared and no order route
    # is enabled by constructing the Live client.
    app.state.live_risk_storage_ready = False
    app.state.live_risk_storage_provider = "unavailable"
    app.state.live_risk_ledger = None
    app.state.live_phase6_risk_engine = None
    app.state.live_risk_management_engine = RiskManagementEngine(defaults=app.state.risk_management_engine.defaults.copy())
    app.state.live_order_service = None
    app.state.live_binance_client = None
    app.state.live_user_data_monitor = None
    app.state.live_credentials_configured = False
    app.state.live_server_execution_enabled = False
    app.state.live_server_execution_requested = False
    app.state.live_router_certified_flag = False
    app.state.live_schema_isolation_certified_flag = False
    app.state.live_risk_reconciliation = {"attempted":False,"complete":False,"reason":"LIVE_RECONCILIATION_NOT_CERTIFIED"}
    app.state.live_read_only_preflight = None
    app.state.live_startup_recovery = {"attempted":False,"complete":False,"reason":"NOT_ATTEMPTED"}
    try:
        live_ledger = PostgresRiskLedger(schema="public", object_prefix="live_")
        live_ledger.kill_switch_status()
        live_ledger.status()
        app.state.live_risk_ledger = live_ledger
        app.state.live_risk_storage_ready = True
        app.state.live_risk_storage_provider = "supabase_live_prefixed_postgres"
        app.state.live_phase6_risk_engine = Phase6RiskEngine(ledger=live_ledger)
        logger.info("Isolated Binance Live PostgreSQL risk ledger verified; persistent Live halt remains active")
    except Exception as exc:
        logger.error("Isolated Live risk ledger unavailable; Live remains blocked: %s", type(exc).__name__)
        app.state.live_risk_ledger = None
        app.state.live_risk_storage_ready = False
        app.state.live_risk_storage_provider = "unavailable"

    try:
        live_environment_config = load_binance_environment(BinanceExecutionEnvironment.LIVE)
        app.state.live_credentials_configured = live_environment_config.credentials_configured
        app.state.live_server_execution_enabled = live_environment_config.execution_enabled
        app.state.live_server_execution_requested = live_environment_config.server_execution_requested
        app.state.live_router_certified_flag = live_environment_config.router_certified
        app.state.live_schema_isolation_certified_flag = live_environment_config.schema_isolation_certified
        if live_environment_config.credentials_configured and app.state.live_risk_storage_ready:
            live_client = BinanceLiveClient(config=live_environment_config)
            app.state.live_binance_client = live_client
            app.state.live_order_service = DemoOrderService(client=live_client, risk_ledger=app.state.live_risk_ledger)

            async def process_live_private_order_event(event: dict):
                return await app.state.live_order_service.process_private_order_event(event)

            async def handle_live_private_stream_disconnect():
                try:
                    app.state.live_risk_ledger.set_kill_switch(True, "LIVE_USER_STREAM_DISCONNECTED")
                except Exception:
                    logger.exception("Could not persist Live private-stream disconnect halt")

            async def reconcile_live_after_private_event(reason: str):
                try:
                    if reason == "LIVE_PRIVATE_ACCOUNT_CONFIG_UPDATE":
                        mode = await app.state.live_order_service.client.get_position_mode()
                        if not isinstance(mode, dict) or mode.get("dualSidePosition") is not False:
                            app.state.live_risk_ledger.set_kill_switch(True, "LIVE_POSITION_MODE_CHANGED")
                            result = {"attempted":True,"complete":False,"reason":"LIVE_POSITION_MODE_CHANGED"}
                            app.state.live_risk_reconciliation = result
                            runtime = getattr(app.state, "autonomous_paper_runtime", None)
                            if runtime is not None:
                                runtime.live_risk_reconciliation = result
                            return result
                    result = await app.state.live_order_service.reconcile_persisted_state()
                    app.state.live_risk_reconciliation = result
                    runtime = getattr(app.state, "autonomous_paper_runtime", None)
                    if runtime is not None:
                        runtime.live_risk_reconciliation = result
                    if result.get("complete") is not True:
                        app.state.live_risk_ledger.set_kill_switch(True, "LIVE_PRIVATE_EVENT_RECONCILIATION_INCOMPLETE")
                    return result
                except Exception:
                    app.state.live_risk_ledger.set_kill_switch(True, "LIVE_PRIVATE_EVENT_RECONCILIATION_FAILED")
                    app.state.live_risk_reconciliation = {"attempted":True,"complete":False,"reason":reason}
                    raise

            app.state.live_user_data_monitor = BinanceLiveUserDataMonitor(
                client=live_client, on_event=process_live_private_order_event,
                on_disconnect=handle_live_private_stream_disconnect,
                on_reconcile=reconcile_live_after_private_event,
            )
    except Exception as exc:
        app.state.live_credentials_configured = False
        app.state.live_server_execution_enabled = False
        app.state.live_schema_isolation_certified_flag = False
        app.state.live_order_service = None
        app.state.live_binance_client = None
        app.state.live_risk_reconciliation = {"attempted":False,"complete":False,"reason":type(exc).__name__}
        logger.warning("Live Binance client unavailable; Live remains blocked: %s", type(exc).__name__)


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

    async def load_binance_live_runtime_risk_snapshot():
        """Read Live account, positions and only the Live-prefixed durable ledger."""
        if not app.state.live_risk_storage_ready or app.state.live_risk_storage_provider != "supabase_live_prefixed_postgres":
            raise RuntimeError("VERIFIED_BINANCE_LIVE_RISK_LEDGER_REQUIRED")
        if app.state.live_order_service is None:
            raise RuntimeError("BINANCE_LIVE_CREDENTIALS_UNAVAILABLE")
        client = app.state.live_order_service.client
        account = await client.get_account()
        exchange_positions = await client.get_position_risk()
        ledger_state = await asyncio.to_thread(app.state.live_risk_ledger.status)
        reservations = ledger_state.get("reservations", []) if isinstance(ledger_state, dict) else []
        closed_rows = ledger_state.get("closed_trades", []) if isinstance(ledger_state, dict) else []
        closed_rows = sorted((row for row in closed_rows if isinstance(row, dict)), key=lambda row: int(row.get("closed_ms") or 0))
        active_by_symbol = {}
        for row in reservations:
            if isinstance(row, dict):
                active_by_symbol.setdefault(str(row.get("symbol", "")).upper(), []).append(row)
        positions = {}
        for row in exchange_positions:
            if not isinstance(row, dict):
                continue
            symbol = str(row.get("symbol", "")).upper()
            try:
                amount = float(row.get("positionAmt", 0))
                entry = float(row.get("entryPrice", 0))
            except (TypeError, ValueError, OverflowError):
                continue
            if not math.isfinite(amount) or abs(amount) <= 1e-12:
                continue
            rows_for_symbol = active_by_symbol.get(symbol, [])
            reservation = next((item for item in reversed(rows_for_symbol) if str(item.get("status", "")).upper() in {"OPEN", "PARTIAL"}), None)
            try:
                stop = float(reservation.get("stop_loss_price", 0)) if reservation else 0.0
            except (TypeError, ValueError, OverflowError):
                stop = 0.0
            positions[symbol] = {
                "entry_price": entry, "stop_loss_price": stop, "quantity": abs(amount),
                "side": "long" if amount > 0 else "short",
            }
        closed_trades = []
        orders = []
        for row in closed_rows:
            if isinstance(row, dict):
                closed_trades.append({"net_pnl": row.get("net_pnl"), "closed_at_ms": row.get("closed_ms")})
                orders.append({"status": "FILLED", "created_at_ms": row.get("closed_ms"), "symbol": str(row.get("symbol", "")).upper()})
        for row in reservations:
            if isinstance(row, dict):
                orders.append({"status": str(row.get("status", "")).upper(), "created_at_ms": row.get("created_ms"), "symbol": str(row.get("symbol", "")).upper(), "side": str(row.get("side", "")).upper()})
        wallet = float(account.get("totalWalletBalance", 0))
        margin = float(account.get("totalMarginBalance", wallet))
        equity = margin if math.isfinite(margin) and margin > 0 else wallet
        if not math.isfinite(equity) or equity <= 0 or not math.isfinite(wallet) or wallet <= 0:
            raise RuntimeError("BINANCE_LIVE_EQUITY_UNAVAILABLE")
        return {
            "account_equity": equity, "risk_limit_basis_equity": wallet,
            "positions": positions, "closed_trades": closed_trades, "orders": orders,
            "fee_rate": 0.0004, "observed_at_ms": int(time.time() * 1000),
        }

    runtime=AutonomousPaperRuntime(app.state.coin_scanner,app.state.paper_trading_engine,operator_control_state["config"],operator_control_state["watchlist"],market_data=app.state.unified_market_data,feeder=app.state.multi_symbol_feeder,imbalance=app.state.imbalance_detector,absorption=app.state.absorption_detector,zones=app.state.liquidity_zone_detector,trade_flow=app.state.trade_flow_momentum_detector,risk_engine=app.state.risk_management_engine,decision_engine=decision_engine,repository=repository,validation_session=validation_session,demo_execution_callback=execute_autonomous_demo_candidate,demo_account_provider=load_binance_demo_runtime_risk_snapshot,live_execution_callback=execute_autonomous_live_candidate,live_account_provider=load_binance_live_runtime_risk_snapshot,live_risk_engine=app.state.live_risk_management_engine); app.state.autonomous_paper_runtime=runtime
    runtime.live_risk_ledger = app.state.live_risk_ledger
    runtime.live_risk_storage_ready = app.state.live_risk_storage_ready
    runtime.live_schema_isolation_certified = bool(app.state.live_schema_isolation_certified_flag)
    runtime.live_risk_engine = app.state.live_risk_management_engine
    runtime.live_execution_server_enabled = app.state.live_server_execution_enabled
    runtime.live_risk_reconciliation = app.state.live_risk_reconciliation
    runtime.live_user_stream_monitor = app.state.live_user_data_monitor
    runtime.live_read_only_preflight = app.state.live_read_only_preflight
    async def verify_binance_environment_switch(target_environment: str):
        """Both accounts must be flat and have no active orders/reservations before switching."""
        if str(target_environment or "").upper() == "BINANCE_FUTURES_LIVE" and not app.state.live_schema_isolation_certified_flag:
            logger.warning("Environment switch blocked: Live schema isolation is not certified")
            return False
        environments = [
            ("DEMO", app.state.demo_order_service, app.state.demo_risk_ledger, app.state.demo_risk_storage_ready),
            ("LIVE", app.state.live_order_service, app.state.live_risk_ledger, app.state.live_risk_storage_ready),
        ]
        terminal = {"CLOSED", "CANCELLED", "RELEASED", "EXPIRED", "REJECTED"}
        try:
            for name, service, ledger, ready in environments:
                if not ready or service is None or ledger is None:
                    logger.warning("Environment switch blocked: %s account/ledger unavailable", name)
                    return False
                positions, open_orders = await asyncio.gather(
                    service.client.get_position_risk(),
                    service.client.get_all_open_orders(),
                )
                if not isinstance(positions, list) or any(not isinstance(row, dict) for row in positions) or not isinstance(open_orders, list) or any(not isinstance(row, dict) for row in open_orders):
                    return False
                if any(abs(float(row.get("positionAmt", 0))) > 1e-12 for row in positions):
                    logger.warning("Environment switch blocked: %s has an open position", name)
                    return False
                if open_orders:
                    logger.warning("Environment switch blocked: %s has open standard or Algo orders", name)
                    return False
                ledger_state = await asyncio.to_thread(ledger.status)
                if not isinstance(ledger_state, dict) or not isinstance(ledger_state.get("reservations"), list):
                    return False
                reservations = ledger_state["reservations"]
                if any(not isinstance(row, dict) or str(row.get("status", "")).upper() not in terminal for row in reservations):
                    logger.warning("Environment switch blocked: %s has active risk reservations", name)
                    return False
            return True
        except Exception:
            logger.exception("Binance environment switch verification failed closed")
            return False

    runtime.environment_switch_guard = verify_binance_environment_switch

    if operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE":
        if runtime.live_execution_router_ready is True:
            try:
                await runtime.restore_market_data_environment("BINANCE_FUTURES_LIVE")
            except RuntimeError:
                logger.exception("Persisted Live environment could not be restored safely; falling back to Demo")
                operator_control_state["config"].update({"execution_environment":"BINANCE_FUTURES_DEMO","entry_mode":"AUTONOMOUS_DEMO","live_auto_execution_enabled":False})
                operator_control_state["mode"] = "BINANCE_FUTURES_DEMO_ONLY"
                runtime.apply_config(operator_control_state["config"])
        else:
            logger.warning("Persisted Live environment is locked because the Live router or schema isolation is not certified; using Demo")
            operator_control_state["config"].update({"execution_environment":"BINANCE_FUTURES_DEMO","entry_mode":"AUTONOMOUS_DEMO","live_auto_execution_enabled":False})
            operator_control_state["mode"] = "BINANCE_FUTURES_DEMO_ONLY"
            runtime.apply_config(operator_control_state["config"])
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

        # Restore only an unexpired operator-started session. Demo can restore
        # after its durable-ledger check; Live waits for the separate account,
        # private-stream and authoritative-ledger recovery below.
        app.state.pending_live_runtime_session = None
        app.state.runtime_recovery = {"attempted": False, "restored": False, "reason": "NO_ACTIVE_PERSISTED_SESSION"}
        try:
            saved_session = await repository.load_runtime_session()
            if isinstance(saved_session, dict) and saved_session.get("active") is True:
                session_mode = str(saved_session.get("mode") or "").upper()
                if session_mode == "BINANCE_FUTURES_LIVE":
                    app.state.pending_live_runtime_session = saved_session
                    app.state.runtime_recovery = {
                        "attempted": True, "restored": False,
                        "reason": "WAITING_FOR_LIVE_STARTUP_RECOVERY",
                        "mode": "BINANCE_FUTURES_LIVE",
                    }
                elif session_mode == "BINANCE_FUTURES_DEMO_ONLY":
                    app.state.runtime_recovery = {"attempted": True, "restored": False, "reason": "DURABLE_LEDGER_AND_SESSION_VALIDATION"}
                    if not app.state.demo_risk_storage_ready or app.state.demo_risk_storage_provider != "supabase_postgres":
                        raise RuntimeError("VERIFIED_POSTGRES_RISK_LEDGER_REQUIRED")
                    restored = await runtime.restore_session(saved_session)
                    if restored:
                        app.state.runtime_recovery = {
                            "attempted": True, "restored": True, "reason": None,
                            "mode": "BINANCE_FUTURES_DEMO_ONLY",
                            "expires_at": runtime.status().get("run_expires_at"),
                        }
                        await repository.save_runtime_session(runtime.session_snapshot(), status="running")
                        logger.info("Automatically restored the operator-authorized Demo runtime session after backend restart")
                    else:
                        app.state.runtime_recovery = {"attempted": True, "restored": False, "reason": "SESSION_EXPIRED_OR_INVALID", "mode": session_mode}
                        await repository.save_runtime_session({
                            "active": False, "state": "STOPPED",
                            "reason": "SESSION_EXPIRED_OR_INVALID", "mode": session_mode,
                        }, status="stopped")
                else:
                    app.state.runtime_recovery = {
                        "attempted": True, "restored": False,
                        "reason": "SESSION_MODE_UNSUPPORTED",
                        "mode": session_mode or None,
                    }
        except Exception as recovery_exc:
            # Never clear a kill switch or bypass durable-ledger, account-risk,
            # order-idempotency or protection checks to resume. A blocked
            # recovery is visible in logs and stays stopped.
            app.state.runtime_recovery = {"attempted": True, "restored": False, "reason": str(recovery_exc)[:180]}
            logger.error("Automatic runtime recovery blocked; scanner remains stopped: %s", str(recovery_exc)[:180])
            # Preserve the original active intent on transient storage failures.


        async def run_consecutive_loss_cooldown_watchdog():
            # Run independently of the scanner so a stopped runtime still
            # releases an expired, verified two-hour loss cooldown.
            while True:
                await asyncio.sleep(10)
                if app.state.demo_risk_storage_ready and app.state.demo_risk_storage_provider == "supabase_postgres":
                    try:
                        await asyncio.to_thread(runtime._demo_risk_status)
                    except Exception:
                        logger.exception("Consecutive-loss cooldown watchdog check failed; persistent lock remains fail-closed")
        cooldown_watchdog_task=asyncio.create_task(run_consecutive_loss_cooldown_watchdog())
        absorption_probe_task=asyncio.create_task(run_absorption_probe())
        app.state.monitoring_service.record('INFO','startup_complete',{'exchange_adapters':0,'primary_market_data':'BINANCE_FUTURES_DEMO','supabase_connected':database.connected})
        # Recover the Live account, ledger and private stream after restart whenever
        # schema isolation is certified. Preserve any existing halt; this path never
        # clears the kill switch or submits a new entry.
        app.state.live_startup_recovery = {"attempted": False, "complete": False, "reason": "LIVE_SCHEMA_ROUTER_OR_LEDGER_UNAVAILABLE"}
        live_kill_state = {"active": True, "reason": "LIVE_KILL_SWITCH_STATUS_UNAVAILABLE"}
        if app.state.live_risk_ledger is not None and app.state.live_risk_storage_ready:
            try:
                live_kill_state = app.state.live_risk_ledger.kill_switch_status()
            except Exception:
                logger.exception("Live startup recovery could not read the persistent kill switch; recovery remains blocked")
        if (
            operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
            and runtime.live_execution_router_ready is True
            and app.state.live_schema_isolation_certified_flag
            and app.state.live_risk_storage_ready
            and app.state.live_credentials_configured
            and app.state.live_order_service is not None
            and app.state.live_user_data_monitor is not None
            and live_kill_state.get("reason") != "LIVE_KILL_SWITCH_STATUS_UNAVAILABLE"
        ):
            app.state.live_startup_recovery = {"attempted":True,"complete":False,"reason":"RECOVERY_IN_PROGRESS"}
            try:
                live_service = app.state.live_order_service
                account, mode, position_rows, open_orders = await asyncio.wait_for(
                    asyncio.gather(
                        live_service.client.get_account(),
                        live_service.client.get_position_mode(),
                        live_service.client.get_position_risk(),
                        live_service.client.get_all_open_orders(),
                    ),
                    timeout=12.0,
                )
                if not isinstance(account, dict) or account.get("canTrade") is not True:
                    raise RuntimeError("LIVE_ACCOUNT_TRADE_PERMISSION_NOT_VERIFIED")
                wallet = float(account.get("totalWalletBalance", 0))
                available = float(account.get("availableBalance", 0))
                if not math.isfinite(wallet) or wallet <= 0 or not math.isfinite(available) or available < 0:
                    raise RuntimeError("LIVE_ACCOUNT_BALANCE_NOT_VERIFIED")
                if not isinstance(mode, dict) or mode.get("dualSidePosition") is not False:
                    raise RuntimeError("LIVE_ONE_WAY_POSITION_MODE_NOT_VERIFIED")
                if not isinstance(position_rows, list) or any(not isinstance(row, dict) for row in position_rows):
                    raise RuntimeError("LIVE_POSITION_SNAPSHOT_MALFORMED")
                if not isinstance(open_orders, list) or any(not isinstance(row, dict) for row in open_orders):
                    raise RuntimeError("LIVE_OPEN_ORDER_SNAPSHOT_MALFORMED")
                positions = []
                for row in position_rows:
                    amount = float(row.get("positionAmt", 0))
                    if not math.isfinite(amount):
                        raise RuntimeError("LIVE_POSITION_AMOUNT_NOT_FINITE")
                    if abs(amount) > 1e-12:
                        positions.append({"symbol":str(row.get("symbol","")).upper(),"position_amount":amount})
                preflight = {
                    "attempted":True,"read_only_preflight_passed":True,
                    "environment":"BINANCE_FUTURES_LIVE","endpoint_verified":True,
                    "account_can_trade":True,"wallet_balance_usdt":wallet,
                    "available_balance_usdt":available,
                    "position_mode":"ONE_WAY","open_position_count":len(positions),
                    "open_positions":positions,"open_order_count":len(open_orders),
                    "live_risk_ledger_ready":True,"live_kill_switch_active":bool(live_kill_state.get("active") is True),
                    "server_order_execution_enabled":bool(app.state.live_server_execution_enabled),
                    "execution_router_ready":True,"arm_eligible":False,
                    "orders_submitted":0,"orders_cancelled":0,
                    "startup_recovery":True,"observed_at_ms":int(time.time()*1000),
                }
                app.state.live_read_only_preflight = preflight
                runtime.live_read_only_preflight = preflight
                reconciliation = await live_service.reconcile_persisted_state()
                app.state.live_risk_reconciliation = reconciliation
                runtime.live_risk_reconciliation = reconciliation
                if reconciliation.get("complete") is not True:
                    app.state.live_risk_ledger.set_kill_switch(True, "LIVE_STARTUP_RECONCILIATION_INCOMPLETE")
                    raise RuntimeError("LIVE_STARTUP_RECONCILIATION_INCOMPLETE")
                await app.state.live_user_data_monitor.start()
                for _ in range(50):
                    if app.state.live_user_data_monitor.connected:
                        break
                    await asyncio.sleep(0.1)
                if not app.state.live_user_data_monitor.connected:
                    app.state.live_risk_ledger.set_kill_switch(True, "LIVE_STARTUP_PRIVATE_STREAM_NOT_CONNECTED")
                    raise RuntimeError("LIVE_STARTUP_PRIVATE_STREAM_NOT_CONNECTED")
                current_reconciliation = app.state.live_risk_reconciliation or {}
                current_kill = app.state.live_risk_ledger.kill_switch_status()
                initial_kill_active = live_kill_state.get("active") is True
                if current_reconciliation.get("complete") is not True:
                    app.state.live_risk_ledger.set_kill_switch(True, "LIVE_STARTUP_RECONCILIATION_INCOMPLETE")
                    raise RuntimeError("LIVE_STARTUP_RECONCILIATION_INCOMPLETE")
                if (current_kill.get("active") is True) != initial_kill_active:
                    app.state.live_risk_ledger.set_kill_switch(True, "LIVE_STARTUP_KILL_SWITCH_STATE_CHANGED")
                    raise RuntimeError("LIVE_STARTUP_KILL_SWITCH_STATE_CHANGED")
                app.state.live_startup_recovery = {
                    "attempted":True,"complete":True,"reason":"RECOVERED",
                    "private_stream_connected":True,"reconciliation_complete":True,
                    "kill_switch_active":initial_kill_active,
                    "open_position_count":len(positions),"open_order_count":len(open_orders),
                }
                logger.info("Binance Live startup recovery completed; prior explicit arm state preserved")
            except Exception as exc:
                try:
                    app.state.live_risk_ledger.set_kill_switch(True, "LIVE_STARTUP_RECOVERY_FAILED")
                except Exception:
                    logger.exception("Could not persist Live startup recovery halt")
                app.state.live_startup_recovery = {
                    "attempted":True,"complete":False,"reason":type(exc).__name__,
                    "private_stream_connected":bool(app.state.live_user_data_monitor and app.state.live_user_data_monitor.connected),
                }
                logger.exception("Binance Live startup recovery failed closed")
        runtime.live_startup_recovery_status = app.state.live_startup_recovery
        pending_live_session = app.state.pending_live_runtime_session
        if isinstance(pending_live_session, dict):
            if app.state.live_startup_recovery.get("complete") is True:
                try:
                    restored_live = await runtime.restore_session(pending_live_session)
                    if restored_live:
                        app.state.runtime_recovery = {
                            "attempted": True, "restored": True, "reason": None,
                            "mode": "BINANCE_FUTURES_LIVE",
                            "expires_at": runtime.status().get("run_expires_at"),
                        }
                        await repository.save_runtime_session(runtime.session_snapshot(), status="running")
                        logger.info("Automatically restored the operator-authorized Live autonomous session after full account and stream recovery")
                    else:
                        app.state.runtime_recovery = {
                            "attempted": True, "restored": False,
                            "reason": "LIVE_SESSION_EXPIRED_OR_GATES_NOT_SATISFIED",
                            "mode": "BINANCE_FUTURES_LIVE",
                        }
                except Exception as live_restore_exc:
                    app.state.runtime_recovery = {
                        "attempted": True, "restored": False,
                        "reason": str(live_restore_exc)[:180],
                        "mode": "BINANCE_FUTURES_LIVE",
                    }
                    logger.exception("Live autonomous session restore failed closed")
            else:
                app.state.runtime_recovery = {
                    "attempted": True, "restored": False,
                    "reason": "LIVE_STARTUP_RECOVERY_NOT_COMPLETE",
                    "mode": "BINANCE_FUTURES_LIVE",
                }
        runtime.restart_recovery_status = app.state.runtime_recovery
        selected_live = operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
        selected_mode = "BINANCE_FUTURES_LIVE" if selected_live else "BINANCE_FUTURES_DEMO_ONLY"
        selected_execution_enabled = bool(app.state.live_server_execution_enabled) if selected_live else bool(settings.execution_enabled)
        selected_runtime_status = runtime.status()
        await repository.engine_state(
            mode=selected_mode,
            status=str(selected_runtime_status.get("state", "STOPPED")).lower(),
            execution_enabled=selected_execution_enabled,
            state={
                "server_demo_execution_enabled": bool(settings.execution_enabled),
                "operator_demo_auto_execution_enabled": bool(
                    operator_control_state["config"].get("demo_auto_execution_enabled") is True
                    and operator_control_state["config"].get("entry_mode") == "AUTONOMOUS_DEMO"
                ),
                "server_live_execution_enabled": bool(app.state.live_server_execution_enabled),
                "operator_live_auto_execution_enabled": bool(
                    operator_control_state["config"].get("live_auto_execution_enabled") is True
                    and operator_control_state["config"].get("entry_mode") == "AUTONOMOUS_LIVE"
                ),
                "live_execution_enabled": bool(
                    selected_live and selected_runtime_status.get("automatic_exchange_order_execution") is True
                ),
                "runtime_recovery": app.state.runtime_recovery,
            },
        )
        await repository.system_log('INFO','Backend startup completed','lifecycle',{'database_connected':database.connected,'mode':operator_control_state['config'].get('execution_environment','BINANCE_FUTURES_DEMO'),'live_startup_recovery_complete':bool((app.state.live_startup_recovery or {}).get('complete'))})
        yield
    except Exception as exc:
        app.state.monitoring_service.record('ERROR','startup_or_runtime_error',{'error_type':type(exc).__name__})
        logger.exception('Application lifecycle error')
        raise
    finally:
        try:
            if app.state.live_user_data_monitor is not None:
                await app.state.live_user_data_monitor.stop()
        except Exception: logger.exception("Binance Live User Data Stream shutdown error")
        try: await app.state.binance_user_data_monitor.stop()
        except Exception: logger.exception("Binance Demo User Data Stream shutdown error")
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
        try:
            shutdown_live = operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
            await repository.engine_state(
                mode="BINANCE_FUTURES_LIVE" if shutdown_live else "BINANCE_FUTURES_DEMO_ONLY",
                status="stopped",
                execution_enabled=bool(app.state.live_server_execution_enabled) if shutdown_live else bool(settings.execution_enabled),
                state={
                    "server_demo_execution_enabled": bool(settings.execution_enabled),
                    "operator_demo_auto_execution_enabled": bool(operator_control_state["config"].get("demo_auto_execution_enabled") is True and operator_control_state["config"].get("entry_mode") == "AUTONOMOUS_DEMO"),
                    "server_live_execution_enabled": bool(app.state.live_server_execution_enabled),
                    "operator_live_auto_execution_enabled": bool(operator_control_state["config"].get("live_auto_execution_enabled") is True and operator_control_state["config"].get("entry_mode") == "AUTONOMOUS_LIVE"),
                    "live_execution_enabled": False,
                },
            )
        except Exception: logger.exception('Supabase engine-state shutdown update error')
        try: await repository.system_log('INFO','Backend shutdown initiated','lifecycle',{'mode':operator_control_state['config'].get('execution_environment','BINANCE_FUTURES_DEMO')})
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
            if app.state.live_binance_client is not None:
                await app.state.live_binance_client.aclose()
        except Exception: logger.exception("Binance Live HTTP connection-pool shutdown error")
        try:
            if app.state.live_risk_ledger is not None:
                app.state.live_risk_ledger.close()
        except Exception: logger.exception("Live risk ledger shutdown error")
        try:
            await app.state.demo_order_service.client.aclose()
        except Exception: logger.exception("Binance Demo HTTP connection-pool shutdown error")
        try: await manager.stop()
        except Exception: logger.exception('Exchange manager shutdown error')
        try: await feeder.stop()
        except Exception: logger.exception('Multi-symbol feeder shutdown error')

app=FastAPI(title="OrderFlow Scalper API",description="Multi-exchange public market-data and Binance demo execution backend",version="0.5.0",lifespan=lifespan)
allowed_origins=[origin.strip() for origin in os.getenv("FRONTEND_ORIGINS","https://orderflow-scalper-ivory.vercel.app").split(",") if origin.strip()]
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
    confirm_live: bool = False
    enforce_single_position_notional: bool = False
    enforce_total_exposure: bool = False

class ManualDemoExecutionBatchRequest(BaseModel):
    # Orders are submitted sequentially through the same guarded route as the Test panel.
    orders: list[ManualDemoExecutionRequest] = Field(min_length=1, max_length=10)

class Phase6DemoCloseRequest(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=128)
    close_client_order_id: str | None = Field(default=None, min_length=1, max_length=36)
    confirm_live: bool = False

class LiveArmRequest(BaseModel):
    confirm_live: bool = False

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

@app.get("/api/execution-environments/status")
async def execution_environments_status():
    """Read-only environment and safety diagnostics; never returns credentials."""
    try:
        demo_kill = app.state.demo_risk_ledger.kill_switch_status()
    except Exception:
        demo_kill = {"active": True, "reason": "DEMO_RISK_LEDGER_UNAVAILABLE"}
    try:
        live_kill = app.state.live_risk_ledger.kill_switch_status() if app.state.live_risk_ledger is not None else {"active": True, "reason": "LIVE_RISK_LEDGER_UNAVAILABLE"}
    except Exception:
        live_kill = {"active": True, "reason": "LIVE_RISK_LEDGER_UNAVAILABLE"}
    monitor = getattr(app.state, "live_user_data_monitor", None)
    runtime = getattr(app.state, "autonomous_paper_runtime", None)
    return {
        "selected_environment": operator_control_state["config"].get("execution_environment", "BINANCE_FUTURES_DEMO"),
        "demo": {
            "risk_storage_ready": bool(getattr(app.state, "demo_risk_storage_ready", False)),
            "server_execution_enabled": bool(settings.execution_enabled),
            "kill_switch": demo_kill,
        },
        "live": {
            "risk_storage_ready": bool(getattr(app.state, "live_risk_storage_ready", False)),
            "risk_storage_provider": getattr(app.state, "live_risk_storage_provider", "unavailable"),
            "credentials_configured": bool(getattr(app.state, "live_credentials_configured", False)),
            "server_execution_enabled": bool(getattr(app.state, "live_server_execution_enabled", False)),
            "server_execution_flag_requested": bool(getattr(app.state, "live_server_execution_requested", False)),
            "router_certified_flag": bool(getattr(app.state, "live_router_certified_flag", False)),
            "schema_isolation_certified_flag": bool(getattr(app.state, "live_schema_isolation_certified_flag", False)),
            "kill_switch": live_kill,
            "private_stream": monitor.status() if monitor is not None else {"connected": False, "mode": "BINANCE_FUTURES_LIVE"},
            "reconciliation": getattr(app.state, "live_risk_reconciliation", None),
            "execution_router_ready": bool(getattr(runtime, "live_execution_router_ready", False)),
            "execution_armed": operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE" and live_kill.get("active") is False and bool(getattr(app.state, "live_server_execution_enabled", False)) and bool(getattr(app.state, "live_schema_isolation_certified_flag", False)) and bool(getattr(runtime, "live_execution_router_ready", False)) and (getattr(app.state, "live_risk_reconciliation", {}) or {}).get("complete") is True and bool(monitor and monitor.connected) and (getattr(app.state, "live_read_only_preflight", None) or {}).get("read_only_preflight_passed") is True,
            "last_read_only_preflight": getattr(app.state, "live_read_only_preflight", None),
        "startup_recovery": getattr(app.state, "live_startup_recovery", {"attempted":False,"complete":False,"reason":"NOT_AVAILABLE"}),
        },
    }


@app.post("/api/execution/live/preflight")
async def binance_live_read_only_preflight(x_control_token: str | None = Header(default=None)):
    """Verify Live Futures API access using reads only. This route never places or cancels orders."""
    control_auth(x_control_token)
    if not getattr(app.state, "live_risk_storage_ready", False) or app.state.live_risk_ledger is None:
        raise HTTPException(status_code=503, detail="Isolated Live PostgreSQL risk ledger is unavailable.")
    service = getattr(app.state, "live_order_service", None)
    if service is None or not getattr(app.state, "live_credentials_configured", False):
        raise HTTPException(status_code=423, detail="Separate Binance Live API credentials are not configured on the backend.")
    client = service.client
    if getattr(client, "base_url", None) != "https://fapi.binance.com":
        raise HTTPException(status_code=423, detail="Live preflight rejected an unexpected Binance endpoint.")
    timeout = max(1.0, min(15.0, float(operator_control_state["config"].get("live_preflight_timeout_seconds", 8.0))))
    try:
        account, position_mode, position_rows, open_orders = await asyncio.wait_for(
            asyncio.gather(
                client.get_account(),
                client.get_position_mode(),
                client.get_position_risk(),
                client.get_all_open_orders(),
            ),
            timeout=timeout,
        )
        if not isinstance(account, dict) or not isinstance(position_mode, dict):
            raise RuntimeError("Malformed Binance Live account or position-mode response.")
        if not isinstance(position_rows, list) or any(not isinstance(row, dict) for row in position_rows):
            raise RuntimeError("Malformed Binance Live position response.")
        if not isinstance(open_orders, list) or any(not isinstance(row, dict) for row in open_orders):
            raise RuntimeError("Malformed Binance Live open-order response.")
        wallet = float(account.get("totalWalletBalance", 0))
        available = float(account.get("availableBalance", 0))
        if not math.isfinite(wallet) or wallet < 0 or not math.isfinite(available) or available < 0:
            raise RuntimeError("Binance Live returned invalid wallet balances.")
        positions = []
        for row in position_rows:
            amount = float(row.get("positionAmt", 0))
            if not math.isfinite(amount):
                raise RuntimeError("Binance Live returned a non-finite position amount.")
            if abs(amount) > 1e-12:
                positions.append({"symbol": str(row.get("symbol", "")).upper(), "position_amount": amount})
        kill = app.state.live_risk_ledger.kill_switch_status()
        can_trade = account.get("canTrade") is True
        one_way = position_mode.get("dualSidePosition") is False
        read_only_passed = can_trade and wallet > 0
        runtime = getattr(app.state, "autonomous_paper_runtime", None)
        router_ready = bool(runtime is not None and getattr(runtime, "live_execution_router_ready", False))
        monitor = getattr(app.state, "live_user_data_monitor", None)
        reconciliation = getattr(app.state, "live_risk_reconciliation", {}) or {}
        ledger_state = app.state.live_risk_ledger.status()
        reservations = ledger_state.get("reservations") if isinstance(ledger_state, dict) else None
        if not isinstance(reservations, list):
            raise RuntimeError("Live reservation ledger response is malformed.")
        terminal = {"CLOSED", "CANCELLED", "RELEASED", "EXPIRED", "REJECTED"}
        active_reservations = [row for row in reservations if not isinstance(row, dict) or str(row.get("status", "")).upper() not in terminal]
        arm_eligible = bool(
            read_only_passed and router_ready and app.state.live_server_execution_enabled
            and one_way and not positions and not open_orders and not active_reservations
            and monitor is not None and monitor.connected and reconciliation.get("complete") is True
            and operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
            and kill.get("active") is not False
        )
        result = {
            "attempted": True,
            "read_only_preflight_passed": read_only_passed,
            "environment": "BINANCE_FUTURES_LIVE",
            "endpoint_verified": True,
            "account_can_trade": can_trade,
            "wallet_balance_usdt": wallet,
            "available_balance_usdt": available,
            "position_mode": "HEDGE" if position_mode.get("dualSidePosition") is True else "ONE_WAY" if one_way else "UNKNOWN",
            "open_position_count": len(positions),
            "open_positions": positions,
            "open_order_count": len(open_orders),
            "live_risk_ledger_ready": True,
            "live_kill_switch_active": kill.get("active") is not False,
            "server_order_execution_enabled": bool(app.state.live_server_execution_enabled),
            "execution_router_ready": router_ready,
            "arm_eligible": arm_eligible,
            "active_reservation_count": len(active_reservations),
            "orders_submitted": 0,
            "orders_cancelled": 0,
            "withdrawal_permission_note": "Verify in Binance API key settings that withdrawals are disabled; this read-only Futures preflight does not verify API-key withdrawal permissions.",
            "observed_at_ms": int(time.time() * 1000),
        }
        app.state.live_read_only_preflight = result
        if runtime is not None:
            runtime.live_read_only_preflight = result
        return result
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=504, detail="Binance Live read-only preflight timed out; no order action was attempted.") from exc
    except Exception as exc:
        logger.exception("Binance Live read-only preflight failed")
        result = {"attempted": True, "read_only_preflight_passed": False, "reason": type(exc).__name__, "orders_submitted": 0, "orders_cancelled": 0}
        app.state.live_read_only_preflight = result
        raise HTTPException(status_code=502, detail=result) from exc


@app.post("/api/execution/live/connect")
async def connect_binance_live_private_stream(confirm_live: bool = Query(default=False), x_control_token: str | None = Header(default=None)):
    """Reconcile the isolated Live account, then connect its private stream. No orders are submitted."""
    control_auth(x_control_token)
    if confirm_live is not True:
        raise HTTPException(status_code=422, detail="Explicit Live reconciliation and private-stream connection confirmation is required.")
    if not getattr(app.state, "live_schema_isolation_certified_flag", False):
        raise HTTPException(status_code=423, detail="Live database trigger/function isolation is not certified. Apply and independently audit the corrective Live migration before reconciliation or private-stream connection.")
    if operator_control_state["config"].get("execution_environment") != "BINANCE_FUTURES_LIVE":
        raise HTTPException(status_code=423, detail="Select the certified Binance Live environment before connecting its private stream.")
    live_preflight = getattr(app.state, "live_read_only_preflight", None) or {}
    if live_preflight.get("read_only_preflight_passed") is not True:
        raise HTTPException(status_code=423, detail="Run and pass the read-only Live account preflight first.")
    if live_preflight.get("position_mode") != "ONE_WAY":
        raise HTTPException(status_code=423, detail="Binance Live must be in one-way position mode before private-stream reconciliation.")
    service = getattr(app.state, "live_order_service", None)
    ledger = getattr(app.state, "live_risk_ledger", None)
    monitor = getattr(app.state, "live_user_data_monitor", None)
    if service is None or ledger is None or monitor is None or not getattr(app.state, "live_risk_storage_ready", False):
        raise HTTPException(status_code=503, detail="Live client, private stream monitor or isolated risk ledger is unavailable.")
    runtime = getattr(app.state, "autonomous_paper_runtime", None)
    if runtime is None or getattr(runtime, "live_execution_router_ready", False) is not True:
        raise HTTPException(status_code=423, detail="Live reconciliation and private-stream connection are locked until router certification.")
    try:
        result = await service.reconcile_persisted_state()
        app.state.live_risk_reconciliation = result
        runtime = getattr(app.state, "autonomous_paper_runtime", None)
        if runtime is not None:
            runtime.live_risk_reconciliation = result
        if result.get("complete") is not True:
            ledger.set_kill_switch(True, "LIVE_CONNECT_RECONCILIATION_INCOMPLETE")
            return {"connected": False, "reconciliation": result, "kill_switch_active": True, "orders_submitted": 0}
        await monitor.start()
        for _ in range(30):
            if monitor.connected:
                break
            await asyncio.sleep(0.1)
        latest_reconciliation = getattr(app.state, "live_risk_reconciliation", None) or result
        return {
            "connected": bool(monitor.connected and latest_reconciliation.get("complete") is True),
            "private_stream_connected": bool(monitor.connected),
            "private_stream": monitor.status(),
            "reconciliation": latest_reconciliation,
            "kill_switch_active": ledger.kill_switch_status().get("active") is not False,
            "orders_submitted": 0,
        }
    except Exception as exc:
        try:
            ledger.set_kill_switch(True, "LIVE_CONNECT_OR_RECONCILIATION_FAILED")
        except Exception:
            pass
        raise HTTPException(status_code=503, detail="Live reconciliation or private-stream connection failed; Live remains halted.") from exc


@app.post("/api/execution/live/arm")
async def arm_binance_live_execution(request: LiveArmRequest, x_control_token: str | None = Header(default=None)):
    """Arm Live only after explicit confirmation and every independent safety gate passes."""
    control_auth(x_control_token)
    if request.confirm_live is not True:
        raise HTTPException(status_code=422, detail="Explicit real-money Binance Live arming confirmation is required.")
    if operator_control_state["config"].get("execution_environment") != "BINANCE_FUTURES_LIVE":
        raise HTTPException(status_code=423, detail="Select the certified Binance Live environment before arming.")
    runtime = getattr(app.state, "autonomous_paper_runtime", None)
    ledger = getattr(app.state, "live_risk_ledger", None)
    service = getattr(app.state, "live_order_service", None)
    monitor = getattr(app.state, "live_user_data_monitor", None)
    reconciliation = getattr(app.state, "live_risk_reconciliation", {}) or {}
    if not getattr(app.state, "live_schema_isolation_certified_flag", False):
        raise HTTPException(status_code=423, detail="Live database trigger/function isolation is not certified.")
    if not getattr(app.state, "live_server_execution_enabled", False):
        raise HTTPException(status_code=423, detail="Live execution, router-certification and schema-isolation server flags must all be enabled.")
    if runtime is None or getattr(runtime, "live_execution_router_ready", False) is not True:
        raise HTTPException(status_code=423, detail="Live execution router is not certified.")
    if ledger is None or service is None or not getattr(app.state, "live_risk_storage_ready", False):
        raise HTTPException(status_code=503, detail="Isolated Live client and risk ledger are unavailable.")
    if monitor is None or monitor.connected is not True or reconciliation.get("complete") is not True:
        raise HTTPException(status_code=423, detail="Live private stream and exchange reconciliation are not verified.")
    if (getattr(app.state, "live_read_only_preflight", None) or {}).get("read_only_preflight_passed") is not True:
        raise HTTPException(status_code=423, detail="A successful read-only Live account preflight is required before arming.")
    try:
        account, mode, positions, orders = await asyncio.wait_for(
            asyncio.gather(
                service.client.get_account(),
                service.client.get_position_mode(),
                service.client.get_position_risk(),
                service.client.get_all_open_orders(),
            ),
            timeout=10.0,
        )
        wallet = float(account.get("totalWalletBalance", 0))
        if account.get("canTrade") is not True:
            raise HTTPException(status_code=423, detail="Binance Live account does not report Futures trading permission.")
        if not math.isfinite(wallet) or wallet <= 0:
            raise HTTPException(status_code=423, detail="Live Futures wallet equity is unavailable.")
        if mode.get("dualSidePosition") is not False:
            raise HTTPException(status_code=423, detail="Live account must be in one-way position mode.")
        if not isinstance(positions, list) or any(not isinstance(row, dict) for row in positions):
            raise HTTPException(status_code=423, detail="Live position snapshot is malformed.")
        if any(abs(float(row.get("positionAmt", 0))) > 1e-12 for row in positions):
            raise HTTPException(status_code=423, detail="Close all Live Futures positions before arming.")
        if not isinstance(orders, list) or orders:
            raise HTTPException(status_code=423, detail="Resolve all Live standard and Algo open orders before arming.")
        ledger_state = await asyncio.to_thread(ledger.status)
        if not isinstance(ledger_state, dict) or not isinstance(ledger_state.get("reservations"), list):
            raise HTTPException(status_code=423, detail="Live reservation ledger state is malformed; arming fails closed.")
        reservations = ledger_state["reservations"]
        terminal = {"CLOSED", "CANCELLED", "RELEASED", "EXPIRED", "REJECTED"}
        if any(isinstance(row, dict) and str(row.get("status", "")).upper() not in terminal for row in reservations):
            raise HTTPException(status_code=423, detail="Resolve all Live risk reservations before arming.")
        ledger.set_kill_switch(False, "OPERATOR_LIVE_ARMED")
        return {"armed": True, "environment": "BINANCE_FUTURES_LIVE", "kill_switch_active": False}
    except HTTPException:
        raise
    except Exception as exc:
        try:
            ledger.set_kill_switch(True, "LIVE_ARM_PREFLIGHT_FAILED")
        except Exception:
            pass
        raise HTTPException(status_code=503, detail="Live arming preflight failed; Live remains halted.") from exc


@app.post("/api/execution/live/disarm")
async def disarm_binance_live_execution(x_control_token: str | None = Header(default=None)):
    """Persistently halt all new Live entries without disabling protective exits."""
    control_auth(x_control_token)
    if not getattr(app.state, "live_schema_isolation_certified_flag", False):
        raise HTTPException(status_code=423, detail="Live database trigger/function isolation is not certified; Live ledger writes remain blocked.")
    ledger = getattr(app.state, "live_risk_ledger", None)
    if ledger is None:
        raise HTTPException(status_code=503, detail="Isolated Live risk ledger is unavailable.")
    try:
        result = ledger.set_kill_switch(True, "OPERATOR_LIVE_DISARMED")
        return {"armed": False, "environment": "BINANCE_FUTURES_LIVE", "kill_switch": result}
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Could not persist Live disarm; verify the Live ledger immediately.") from exc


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
    selected_environment=operator_control_state["config"].get("execution_environment","BINANCE_FUTURES_DEMO")
    is_live=selected_environment=="BINANCE_FUTURES_LIVE"
    mode_label="BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO_ONLY"
    market_data_mode="BINANCE_FUTURES_LIVE_PUBLIC_READ_ONLY" if is_live else "BINANCE_FUTURES_DEMO_PUBLIC_READ_ONLY"
    live_execution_armed=False
    if is_live:
        try:
            live_execution_armed=bool(getattr(app.state,"live_server_execution_enabled",False) and getattr(app.state,"live_schema_isolation_certified_flag",False) and getattr(getattr(app.state,"autonomous_paper_runtime",None),"live_execution_router_ready",False) and (getattr(app.state,"live_risk_reconciliation",{}) or {}).get("complete") is True and getattr(app.state,"live_user_data_monitor",None) is not None and app.state.live_user_data_monitor.connected and (getattr(app.state,"live_read_only_preflight",None) or {}).get("read_only_preflight_passed") is True and (getattr(app.state,"live_read_only_preflight",None) or {}).get("position_mode") == "ONE_WAY" and app.state.live_risk_ledger is not None and app.state.live_risk_ledger.kill_switch_status().get("active") is False)
        except Exception:
            live_execution_armed=False
    return {"timestamp":time.time(),"mode":mode_label,"market_data_mode":market_data_mode,
        "market_data_venue":"BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO","live_execution_enabled":live_execution_armed,
        "primary_binance_stream":primary,"primary_binance_demo_stream":primary,"primary_binance_demo_feeder":primary,
        "unified_market_data":unified,"exchange_connections":{"mode":mode_label,"exchanges":[]},
        "absorption_live_probe":absorption_probe,
        "summary":{"exchange_adapter_count":0,"unified_book_count":len(unified.get("books",{})),
          "synchronized_book_count":healthy_primary,"healthy_feed_count":healthy_primary,
          "feed_errors":primary_errors,"active_stream_count":len(primary_symbols),
          "active_demo_stream_count":0 if is_live else len(primary_symbols),
          "unhealthy_demo_stream_count":0 if is_live else max(0,len(primary_symbols)-healthy_primary),
          "safety":mode_label+"; LIVE_ENTRIES_REQUIRE_EXPLICIT_ARM_AND_ALL_SERVER_GATES; OTHER_EXCHANGE_FEEDS_DISABLED"}}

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
    runtime_status = app.state.autonomous_paper_runtime.status()
    is_live = runtime_status.get("mode") == "BINANCE_FUTURES_LIVE"
    return {"engine":"nine_layer_decision_engine","mode":"BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO_ONLY","live_exchange_execution":bool(is_live and runtime_status.get("automatic_exchange_order_execution") is True),"decision_engine_config":app.state.nine_layer_decision_engine.config,"runtime":runtime_status}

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
    client = app.state.demo_order_service.client
    if client.base_url != "https://demo-fapi.binance.com":
        raise HTTPException(status_code=423, detail="Contract validation is restricted to Binance Futures Demo.")
    sym = symbol.strip().upper()
    try:
        filters = await app.state.demo_order_service.get_symbol_filters(sym)
        book = await client.get_book_ticker(sym)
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
        bracket = await client.get_leverage_bracket_for_notional(symbol=sym, notional=rounded_notional) if rounded_notional > 0 else None
        max_lev = int(bracket.get("max_leverage") or 0) if bracket else None
        if max_lev and leverage > max_lev:
            issues.append({"code":"LEVERAGE_EXCEEDED","message":f"Requested {leverage}x exceeds Binance maximum {max_lev}x for this notional tier.","maximum_leverage":max_lev})
        return {"symbol":sym,"tradable":True,"status":filters.get("symbol_status"),"reference_price":price,"min_notional":minimum,"max_notional":maximum,"min_quantity":filters.get("min_quantity"),"max_quantity":filters.get("max_quantity"),"quantity_step":step,"price_tick":filters.get("price_tick"),"requested_margin_usdt":amount_usdt,"requested_leverage":leverage,"estimated_notional":rounded_notional,"maximum_leverage":max_lev,"valid":not issues,"issues":issues}
    except OrderRejected as exc:
        return {"symbol":sym,"tradable":False,"valid":False,"issues":[{"code":"SYMBOL_UNAVAILABLE","message":str(exc)}]}
    except BinanceDemoError as exc:
        raise HTTPException(status_code=502, detail=str(exc))

@app.get("/api/execution/contract-rules")
async def selected_execution_contract_rules(symbol: str = Query(..., min_length=3, max_length=20), amount_usdt: float = Query(0, ge=0), leverage: int = Query(1, ge=1, le=20), x_control_token: str | None = Header(default=None)):
    """Read-only contract validation for whichever Binance environment is selected."""
    control_auth(x_control_token)
    is_live = operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
    selected = "LIVE" if is_live else "DEMO"
    service = getattr(app.state, "live_order_service" if is_live else "demo_order_service", None)
    if service is None:
        raise HTTPException(status_code=423, detail=f"Binance Futures {selected} client is unavailable.")
    client = service.client
    expected_host = "https://fapi.binance.com" if is_live else "https://demo-fapi.binance.com"
    if getattr(client, "base_url", expected_host) != expected_host:
        raise HTTPException(status_code=423, detail=f"Contract validation is restricted to the Binance Futures {selected} host.")
    sym = symbol.strip().upper()
    try:
        filters = await service.get_symbol_filters(sym)
        book = await client.get_book_ticker(sym)
        price = float(book.get("askPrice") or 0)
        if not math.isfinite(price) or price <= 0:
            raise HTTPException(status_code=503, detail=f"Fresh Binance {selected} quote unavailable.")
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
        max_leverage = 5 if is_live else 20
        if is_live and leverage > max_leverage:
            issues.append({"code":"LIVE_INITIAL_LEVERAGE_CAP","message":"Initial Binance Live rollout is limited to 5x leverage.","maximum_leverage":max_leverage})
        bracket = await client.get_leverage_bracket_for_notional(symbol=sym, notional=rounded_notional) if rounded_notional > 0 else None
        bracket_max = int(bracket.get("max_leverage") or 0) if bracket else None
        if bracket_max and leverage > bracket_max:
            issues.append({"code":"LEVERAGE_EXCEEDED","message":f"Requested {leverage}x exceeds Binance maximum {bracket_max}x for this notional tier.","maximum_leverage":bracket_max})
        return {"symbol":sym,"mode":"BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO_ONLY","tradable":True,"status":filters.get("symbol_status"),"reference_price":price,"min_notional":minimum,"max_notional":maximum,"min_quantity":filters.get("min_quantity"),"max_quantity":filters.get("max_quantity"),"quantity_step":step,"price_tick":filters.get("price_tick"),"requested_margin_usdt":amount_usdt,"requested_leverage":leverage,"estimated_notional":rounded_notional,"maximum_leverage":min([value for value in (max_leverage, bracket_max) if value] or [max_leverage]),"valid":not issues,"issues":issues}
    except OrderRejected as exc:
        return {"symbol":sym,"mode":"BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO_ONLY","tradable":False,"valid":False,"issues":[{"code":"SYMBOL_UNAVAILABLE","message":str(exc)}]}
    except BinanceDemoError as exc:
        raise HTTPException(status_code=502, detail=str(exc))


async def _manual_execution_for_environment(request: ManualDemoExecutionRequest, x_control_token: str | None, environment: str):
    """Manual market-entry path; bypasses signals but retains isolated environment risk/protection gates."""
    control_auth(x_control_token)
    selected = str(environment or "").strip().upper()
    if selected not in {"DEMO", "LIVE"}:
        raise HTTPException(status_code=422, detail="Unsupported Binance execution environment.")
    is_live = selected == "LIVE"
    mode_label = "BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO_ONLY"
    execution_mode = "MANUAL_LIVE" if is_live else "MANUAL_DEMO"
    service = app.state.live_order_service if is_live else app.state.demo_order_service
    risk_ledger = app.state.live_risk_ledger if is_live else app.state.demo_risk_ledger
    risk_engine = app.state.live_phase6_risk_engine if is_live else app.state.phase6_risk_engine
    storage_ready = app.state.live_risk_storage_ready if is_live else app.state.demo_risk_storage_ready
    storage_provider = app.state.live_risk_storage_provider if is_live else app.state.demo_risk_storage_provider
    expected_provider = "supabase_live_prefixed_postgres" if is_live else "supabase_postgres"
    feature_enabled = app.state.live_server_execution_enabled if is_live else settings.execution_enabled
    expected_base_url = "https://fapi.binance.com" if is_live else "https://demo-fapi.binance.com"
    if is_live:
        if request.confirm_live is not True:
            raise HTTPException(status_code=422, detail="Explicit Binance Futures Live confirmation is required.")
        runtime = getattr(app.state, "autonomous_paper_runtime", None)
        monitor = getattr(app.state, "live_user_data_monitor", None)
        reconciliation = getattr(app.state, "live_risk_reconciliation", {}) or {}
        if runtime is None or getattr(runtime, "live_execution_router_ready", False) is not True:
            raise HTTPException(status_code=423, detail="Binance Live execution router is not certified.")
        if monitor is None or monitor.connected is not True or reconciliation.get("complete") is not True:
            raise HTTPException(status_code=423, detail="Binance Live private stream and reconciliation must be verified.")
        if (getattr(app.state, "live_read_only_preflight", None) or {}).get("read_only_preflight_passed") is not True:
            raise HTTPException(status_code=423, detail="A successful read-only Binance Live account preflight is required.")
        try:
            if risk_ledger.kill_switch_status().get("active") is not False:
                raise HTTPException(status_code=423, detail="Live persistent kill switch is active; manual Live execution is blocked.")
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=503, detail="Live persistent risk ledger is unavailable; execution fails closed.") from exc
    elif request.confirm_demo_only is not True:
        raise HTTPException(status_code=422, detail="Explicit Binance Futures Demo confirmation is required.")
    if request.side.upper() not in {"BUY", "SELL"}:
        raise HTTPException(status_code=422, detail="side must be BUY (LONG) or SELL (SHORT).")
    if request.order_type.upper() != "MARKET":
        raise HTTPException(status_code=422, detail="Only MARKET entry is currently supported by the protected manual test route.")
    if not feature_enabled:
        raise HTTPException(status_code=423, detail=f"Server Binance {selected} execution feature flag is disabled.")
    # Manual Demo orders are operator-initiated and are deliberately independent
    # of the autonomous engine's in-memory/persistent global kill switches and
    # startup reconciliation gate. Keep the durable per-order reservation,
    # authoritative exchange outcome checks, risk sizing, and SL/TP verification
    # inside DemoOrderService; these protect this individual manual test.
    if not storage_ready or storage_provider != expected_provider or risk_ledger is None or service is None or risk_engine is None:
        raise HTTPException(status_code=423, detail=f"Verified isolated Binance {selected} PostgreSQL risk ledger, risk engine and client are required.")
    config = operator_control_state.get("config", {})
    client = service.client
    if getattr(client, "base_url", expected_base_url) != expected_base_url:
        raise HTTPException(status_code=423, detail=f"Manual execution is restricted to the exact Binance Futures {selected} host.")
    if is_live:
        try:
            position_mode = await client.get_position_mode()
        except Exception as exc:
            risk_ledger.set_kill_switch(True, "LIVE_POSITION_MODE_CHECK_FAILED")
            raise HTTPException(status_code=503, detail="Live position mode could not be verified; Live remains halted.") from exc
        if not isinstance(position_mode, dict) or position_mode.get("dualSidePosition") is not False:
            risk_ledger.set_kill_switch(True, "LIVE_POSITION_MODE_NOT_ONE_WAY")
            raise HTTPException(status_code=423, detail="Binance Live account must remain in one-way position mode.")
    symbol = request.symbol.upper()
    side = request.side.upper()
    try:
        timeout = max(1.0, min(15.0, float(config.get("live_preflight_timeout_seconds" if is_live else "demo_preflight_timeout_seconds", 8.0))))
        book, filters, account = await asyncio.wait_for(asyncio.gather(
            client.get_book_ticker(symbol),
            service.get_symbol_filters(symbol),
            client.get_account(),
        ), timeout=timeout)
        equity = float(account.get("totalWalletBalance", 0))
        if not math.isfinite(equity) or equity <= 0:
            raise HTTPException(status_code=503, detail=f"Binance {selected} wallet equity is unavailable.")
        entry = float(book.get("askPrice" if side == "BUY" else "bidPrice", 0))
        available_balance = float(account.get("availableBalance", 0))
        if not math.isfinite(available_balance) or available_balance <= 0:
            raise HTTPException(status_code=503, detail=f"Binance {selected} available balance is unavailable.")
        if request.amount_usdt > available_balance:
            raise HTTPException(status_code=422, detail=f"Requested margin budget {request.amount_usdt:.4f} USDT exceeds available {selected} balance {available_balance:.4f} USDT.")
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
        stop_pct = abs(entry - stop) / entry * 100
        risk_cash = abs(entry - stop)
        reward_cash = abs(take - entry)
        rr = reward_cash / risk_cash if risk_cash > 0 else 0
        min_rr = float(config.get("min_risk_reward", 1.0))
        if not math.isfinite(rr) or rr < min_rr:
            raise HTTPException(status_code=422, detail=f"Risk/reward {rr:.3f} is below configured minimum {min_rr:.3f}.")
        max_leverage = min(5, max(1, int(config.get("max_leverage", 5)))) if is_live else 20  # Live starts with a 5x ceiling.
        if is_live and int(request.leverage) > max_leverage:
            raise HTTPException(status_code=422, detail=f"Live leverage is limited to {max_leverage}x during initial rollout.")
        requested_leverage = min(int(request.leverage), max_leverage, int(bracket.get("max_leverage", 1)))
        if requested_leverage < 1:
            raise HTTPException(status_code=422, detail="No valid leverage is available for this symbol/notional tier.")
        limits = RiskLimits(
            max_daily_loss_pct=float(config.get("max_daily_loss_pct", 2.0)),
            max_total_exposure_pct=float(config.get("max_total_exposure_pct", 25.0)),
            max_position_notional_pct=float(config.get("max_position_notional_pct", 25.0)),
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
        risk_engine.limits = limits
        now_ms = int(time.time() * 1000)
        candidate = {
            "candidate_id": "manual_" + hashlib.sha256(f"{symbol}:{side}:{now_ms}".encode()).hexdigest()[:24],
            "symbol": symbol, "side": side, "exchange": "binance",
            "status": "ELIGIBLE_DEMO_CANDIDATE", "mode": mode_label + "_CANDIDATE",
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
        digest = hashlib.sha256((candidate["candidate_id"] + ":" + execution_mode).encode()).hexdigest()
        idempotency_key = "manual_" + digest[:48]
        client_order_id = "mtest_" + digest[:24]
        result = await service.execute_protected_demo_order(
            idempotency_key=idempotency_key, client_order_id=client_order_id,
            execution_mode=execution_mode,
            symbol=symbol, side=side, quantity=float(sizing["sizing"]["quantity"]),
            entry_price=entry, stop_loss_price=stop, take_profit_price=take,
            stop_loss_pct=request.stop_loss_pct, take_profit_pct=request.take_profit_pct,
            leverage=requested_leverage, equity=equity, limits=limits,
            max_slippage_pct=float(config.get("max_adverse_slippage_pct", 0.25)),
        )
        audit_ok = False
        if result.get("status") == "PROTECTED":
            audit_writer = repository.live_trade_audit if is_live else repository.demo_trade_audit
            audit_ok = await audit_writer(
                idempotency_key=idempotency_key, symbol=symbol, side=side,
                candidate_id=candidate["candidate_id"], execution_status="PROTECTED",
                config_version=operator_control_module.config_version,
                decision_snapshot={"manual_test":True,"request":request.model_dump(),"risk_sizing":sizing,
                    "effective_leverage":requested_leverage,"execution":result,
                    "mode":mode_label,"captured_at":datetime.now(timezone.utc).isoformat()},
            )
        if result.get("status") != "PROTECTED":
            raise HTTPException(status_code=409, detail={"message":f"Manual Binance {selected} execution did not achieve verified protection.", "execution":result})
        return {
            "status":"PROTECTED", "mode":mode_label,
            "scanner_bypassed":True, "nine_layer_engine_bypassed":True,
            "requested_margin_usdt":request.amount_usdt, "risk_approved_quantity":sizing["sizing"]["quantity"],
            "entry_reference_price":entry, "requested_stop_loss_pct":request.stop_loss_pct, "requested_take_profit_pct":request.take_profit_pct,
            "risk_sizing":sizing, "effective_leverage":requested_leverage,
            "execution":result, "trade_audit_persisted":audit_ok,
            "protection_verified":bool(result.get("protection",{}).get("protected")),
            "live_execution_enabled":is_live,
        }
    except HTTPException:
        raise
    except (OrderRejected, BinanceDemoError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=504, detail=f"Binance {selected} preflight timed out; no order should be assumed submitted.") from exc
    except Exception as exc:
        logger.exception("Manual Binance %s execution failed; per-order outcome remains subject to reconciliation", selected)
        raise HTTPException(status_code=503, detail=f"Manual Binance {selected} execution failed; inspect the exchange outcome before retrying.") from exc

@app.post("/api/demo/manual-execution")
async def manual_demo_execution(request: ManualDemoExecutionRequest, x_control_token: str | None = Header(default=None)):
    """Backward-compatible Demo-only manual route."""
    return await _manual_execution_for_environment(request, x_control_token, "DEMO")


@app.post("/api/execution/manual")
async def manual_execution(request: ManualDemoExecutionRequest, x_control_token: str | None = Header(default=None)):
    """Shared manual route; destination follows the backend-selected environment."""
    selected = "LIVE" if operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE" else "DEMO"
    return await _manual_execution_for_environment(request, x_control_token, selected)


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
    client=app.state.demo_order_service.client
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
        filters=await app.state.demo_order_service.get_symbol_filters(symbol)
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

@app.get("/api/execution/positions")
async def selected_execution_positions(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    is_live = operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
    selected = "LIVE" if is_live else "DEMO"
    service = getattr(app.state, "live_order_service" if is_live else "demo_order_service", None)
    ledger = getattr(app.state, "live_risk_ledger" if is_live else "demo_risk_ledger", None)
    storage_ready = getattr(app.state, "live_risk_storage_ready" if is_live else "demo_risk_storage_ready", False)
    if not storage_ready or service is None or ledger is None:
        raise HTTPException(status_code=503, detail=f"Selected Binance {selected} account or risk ledger is unavailable.")
    try:
        account, rows = await asyncio.gather(service.client.get_account(), service.client.get_position_risk())
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise RuntimeError("Malformed Binance position response.")
        positions = []
        for row in rows:
            amount = float(row.get("positionAmt", 0))
            if not math.isfinite(amount):
                raise RuntimeError("Non-finite Binance position amount.")
            if abs(amount) > 1e-12:
                positions.append(row)
        ledger_state = await asyncio.to_thread(ledger.status)
        if not isinstance(ledger_state, dict) or not isinstance(ledger_state.get("reservations"), list):
            raise RuntimeError("Malformed selected-environment risk ledger response.")
        active_reservations = [
            {key: row.get(key) for key in ("idempotency_key","symbol","side","status","quantity","entry_price","stop_loss_price","take_profit_price","notional","execution_mode","created_ms")}
            for row in ledger_state["reservations"]
            if isinstance(row, dict) and str(row.get("status", "")).upper() in {"OPEN","PARTIAL"}
        ]
        return {
            "mode": "BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO_ONLY",
            "account": {
                "total_wallet_balance": account.get("totalWalletBalance"),
                "available_balance": account.get("availableBalance"),
                "total_unrealized_profit": account.get("totalUnrealizedProfit"),
                "assets": account.get("assets", []),
            },
            "positions": positions,
            "position_count": len(positions),
            "active_reservations": active_reservations,
            "closed_trades": (ledger_state.get("closed_trades", [])[-50:] if isinstance(ledger_state, dict) and isinstance(ledger_state.get("closed_trades"), list) else []),
            "realized_pnl": sum(float(row.get("net_pnl") or 0) for row in ledger_state.get("closed_trades", []) if isinstance(row, dict)) if isinstance(ledger_state, dict) else 0.0,
            "unrealized_pnl": account.get("totalUnrealizedProfit", 0),
            "live_execution_enabled": bool(is_live and app.state.live_server_execution_enabled),
            "observed_at_ms": int(time.time() * 1000),
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Binance Futures {selected} position read failed: {type(exc).__name__}") from exc


@app.post("/api/execution/close-position")
async def close_selected_execution_position(request: Phase6DemoCloseRequest, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    is_live = operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
    selected = "LIVE" if is_live else "DEMO"
    service = getattr(app.state, "live_order_service" if is_live else "demo_order_service", None)
    ledger = getattr(app.state, "live_risk_ledger" if is_live else "demo_risk_ledger", None)
    storage_ready = getattr(app.state, "live_risk_storage_ready" if is_live else "demo_risk_storage_ready", False)
    if not storage_ready or service is None or ledger is None:
        raise HTTPException(status_code=423, detail=f"Verified isolated Binance {selected} risk ledger and client are required.")
    if is_live:
        if not getattr(app.state, "live_schema_isolation_certified_flag", False):
            raise HTTPException(status_code=423, detail="Live database trigger/function isolation is not certified; app-managed Live closes remain blocked.")
        if request.confirm_live is not True:
            raise HTTPException(status_code=422, detail="Explicit Live close confirmation is required.")
        runtime = getattr(app.state, "autonomous_paper_runtime", None)
        monitor = getattr(app.state, "live_user_data_monitor", None)
        reconciliation = getattr(app.state, "live_risk_reconciliation", {}) or {}
        if runtime is None or getattr(runtime, "live_execution_router_ready", False) is not True:
            raise HTTPException(status_code=423, detail="Live close route is not certified.")
        if monitor is None or monitor.connected is not True or reconciliation.get("complete") is not True:
            raise HTTPException(status_code=423, detail="Live private stream and reconciliation are not verified.")
        if (getattr(app.state, "live_read_only_preflight", None) or {}).get("read_only_preflight_passed") is not True:
            raise HTTPException(status_code=423, detail="A successful Live read-only preflight is required before closing through the app.")
        try:
            position_mode = await service.client.get_position_mode()
        except Exception as exc:
            ledger.set_kill_switch(True, "LIVE_POSITION_MODE_CHECK_FAILED")
            raise HTTPException(status_code=503, detail="Live position mode could not be verified; use Binance directly for a safe close.") from exc
        if not isinstance(position_mode, dict) or position_mode.get("dualSidePosition") is not False:
            ledger.set_kill_switch(True, "LIVE_POSITION_MODE_NOT_ONE_WAY")
            raise HTTPException(status_code=423, detail="Live account is not in one-way position mode; close the position directly in Binance.")
    close_id = request.close_client_order_id or ("close_" + hashlib.sha256(request.idempotency_key.encode()).hexdigest()[:24])
    try:
        # A persistent entry halt does not block a verified protective exit.
        return await service.close_protected_demo_position(request.idempotency_key, close_client_order_id=close_id)
    except OrderRejected as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except BinanceDemoError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except Exception as exc:
        try:
            ledger.set_kill_switch(True, f"{selected}_POSITION_CLOSE_FAILURE")
        except Exception:
            pass
        logger.exception("Binance %s protected position closure failed", selected)
        raise HTTPException(status_code=503, detail=f"Protected Binance {selected} close failed; durable safety halt requested.") from exc


@app.get("/api/execution/risk-ledger/status")
async def selected_execution_risk_ledger_status(x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    is_live = operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
    ledger = getattr(app.state, "live_risk_ledger" if is_live else "demo_risk_ledger", None)
    if ledger is None:
        raise HTTPException(status_code=503, detail="Selected environment risk ledger unavailable.")
    try:
        return await asyncio.to_thread(ledger.status)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Selected environment risk ledger unavailable.") from exc


@app.post("/api/execution/risk-ledger/reconcile")
async def reconcile_selected_execution_risk_ledger(confirm_live: bool = Query(default=False), x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    is_live = operator_control_state["config"].get("execution_environment") == "BINANCE_FUTURES_LIVE"
    selected = "LIVE" if is_live else "DEMO"
    if is_live and not getattr(app.state, "live_schema_isolation_certified_flag", False):
        raise HTTPException(status_code=423, detail="Live database trigger/function isolation is not certified; Live reconciliation writes remain blocked.")
    if is_live and confirm_live is not True:
        raise HTTPException(status_code=422, detail="Explicit Live reconciliation confirmation is required; this operation may cancel stale exchange orders.")
    service = getattr(app.state, "live_order_service" if is_live else "demo_order_service", None)
    ledger = getattr(app.state, "live_risk_ledger" if is_live else "demo_risk_ledger", None)
    storage_ready = getattr(app.state, "live_risk_storage_ready" if is_live else "demo_risk_storage_ready", False)
    if not storage_ready or service is None or ledger is None:
        raise HTTPException(status_code=423, detail=f"Verified Binance {selected} client and risk ledger are required.")
    try:
        result = await service.reconcile_persisted_state()
        if is_live:
            app.state.live_risk_reconciliation = result
            runtime = getattr(app.state, "autonomous_paper_runtime", None)
            if runtime is not None:
                runtime.live_risk_reconciliation = result
        return {**result, "kill_switch_reset_performed": False, "execution_enabled": False,
                "mode": "BINANCE_FUTURES_LIVE" if is_live else "BINANCE_FUTURES_DEMO_ONLY"}
    except Exception as exc:
        try:
            ledger.set_kill_switch(True, f"{selected}_RECONCILIATION_FAILED")
        except Exception:
            pass
        raise HTTPException(status_code=503, detail=f"Binance {selected} reconciliation failed; execution remains halted.") from exc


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
    config=operator_control_state["config"]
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

# Operator controls (API-only state; autonomous engine integration is not yet enabled)
app.include_router(operator_control_router)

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
