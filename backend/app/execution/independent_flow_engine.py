"""Independent multi-pair order-flow Demo execution engine.

Flow owns opportunity detection, entry risk checks and market entry only.
Confirmed Flow fills are handed to the process-scoped percentage bracket executor.
Five-Equation retains its separate model-derived bracket path.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import math
import os
import time
import uuid

import httpx
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from typing import Any

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.market_data.order_flow_monitor import OrderFlowMonitor
from app.execution.momentum_exit import MomentumExitState, calculate_emergency_stop
from app.execution.five_equation_engine import FiveEquationEngine, FiveEquationFeatureBuilder
from app.execution.binance_user_data_monitor import BinanceDemoUserDataMonitor
from app.execution.five_equation_research_ledger import FiveEquationResearchLedger
from app.execution.five_equation_execution_ledger import FiveEquationExecutionLedger
from app.execution.exchange_timer_executor import ExchangeTimerExecutor
from app.services.decision_history_store import record_decision, update_decision_execution
from app.execution.independent_percentage_bracket_executor import IndependentPercentageBracketExecutor
from app.execution.flow_entry_quality import FlowEntryQualityPredictor, flow_five_second_quality_gate_enabled
from app.services.flow_entry_audit_store import record_flow_entry_audit

logger = logging.getLogger(__name__)


def _flow_quality_decision_layers(quality: dict[str, Any] | None) -> dict[str, Any]:
    """Return detailed quality layers only when the predictor actually ran.

    Demo lifecycle bypass intentionally supplies a compact marker object. It
    must not be treated as a fully evaluated predictor result by decision
    snapshot serialization.
    """
    if not isinstance(quality, dict):
        return {}
    required = ("directional_survival", "adverse_movement", "hazard_entry", "volatility_filter")
    if not all(isinstance(quality.get(key), dict) for key in required):
        return {}
    return {
        "five_second_directional_survival": {
            "status": quality["directional_survival"].get("status"),
            "score": quality["directional_survival"].get("probability_net_favourable_after_costs"),
            "data": quality["directional_survival"],
        },
        "adverse_movement_prediction": {
            "status": quality["adverse_movement"].get("status"),
            "score": quality["adverse_movement"].get("adverse_to_favourable_ratio"),
            "data": quality["adverse_movement"],
        },
        "hazard_entry_prediction": {
            "status": quality["hazard_entry"].get("status"),
            "score": quality["hazard_entry"].get("probability_adverse_event_within_5s"),
            "data": quality["hazard_entry"],
        },
        "high_volatility_no_entry": {
            "status": quality["volatility_filter"].get("status"),
            "score": quality["volatility_filter"].get("current_realized_volatility_5s_bps"),
            "data": quality["volatility_filter"],
        },
    }


class _FlowPositionFlatDuringProtectionRecovery(Exception):
    """Binance reports the managed position is flat; do not retry protection repair."""


class IndependentFlowExecutionEngine:
    def __init__(self, client: BinanceDemoClient, order_service: Any, persistence: Any = None, percentage_bracket_executor: IndependentPercentageBracketExecutor | None = None):
        self.client = client
        self.order_service = order_service
        self.percentage_bracket_executor = percentage_bracket_executor or IndependentPercentageBracketExecutor(client)
        self.exchange_timer_executor = ExchangeTimerExecutor(client)
        # `persistence` is accepted only for backward-compatible test/caller construction.
        # Flow lifecycle/configuration never reads or writes Supabase.
        self.research_ledger = FiveEquationResearchLedger()
        self.execution_ledger = FiveEquationExecutionLedger()
        self.research_trade_ids: dict[str, str] = {}
        self.five_equation_engine = FiveEquationEngine()
        self.five_equation_features = FiveEquationFeatureBuilder()
        self.entry_quality_predictor = FlowEntryQualityPredictor()
        try:
            configured_fee_rate = float(os.getenv("FLOW_TAKER_FEE_RATE", "0.001"))
        except (TypeError, ValueError, OverflowError):
            configured_fee_rate = 0.001
        self.flow_taker_fee_rate = (
            configured_fee_rate if math.isfinite(configured_fee_rate) and 0.0 <= configured_fee_rate <= 0.01
            else 0.001
        )
        self.selected_strategy_id = "INDEPENDENT_FLOW"
        self.owned_positions: dict[str, dict[str, Any]] = {}
        self.metrics_24h = {"identified": 0, "taken": 0, "closed": 0, "active": 0, "window": "24h"}
        self._last_identified_bucket: dict[str, int] = {}
        self._metrics_refreshed_at = 0.0
        self.persistence_error: str | None = None
        self.config_source = "DEFAULTS"
        self.monitors: dict[str, OrderFlowMonitor] = {}
        self.watchlist: list[str] = []
        self.margin_usdt = 10.0
        self.leverage = 5
        # Legacy model bracket permission remains enabled only for Five-Equation.
        self.protective_orders_enabled = True
        self.running = False
        self.shadow_only = False
        self.task: asyncio.Task | None = None
        self.lock = asyncio.Lock()
        self.symbol_state: dict[str, dict[str, Any]] = {}
        self.open_positions: dict[str, dict[str, Any]] = {}
        self.last_execution_ms: dict[str, int] = {}
        self.last_error: str | None = None
        self.last_cycle_ms: int | None = None
        self.execution_count = 0
        self._inflight_symbols: set[str] = set()
        self.exit_states: dict[str, MomentumExitState] = {}
        self.exit_count = 0
        self.user_stream: BinanceDemoUserDataMonitor | None = None
        self._positions_initialized = False
        self.exchange_recovery_status: dict[str, Any] = {"source": "BINANCE_DEMO", "ready": False, "recovered_symbols": [], "blocked_positions": []}
        self.reconciliation_lock = asyncio.Lock()
        # Concurrent loop/private-stream requests share one Binance snapshot.
        # Requests arriving during a snapshot mark one trailing refresh as needed.
        self._reconciliation_task: asyncio.Task | None = None
        self._reconciliation_requested = False
        self._reconciliation_request_sources: set[str] = set()
        self._reconciliation_coalesced_requests = 0
        # Keep the ownership/exit state briefly after Binance first reports flat.
        # Binance emits the closing ORDER_TRADE_UPDATE/ACCOUNT_UPDATE before the
        # corresponding ALGO_UPDATE, so immediate cleanup loses TP/SL attribution.
        self._flat_since_monotonic: dict[str, float] = {}
        self._metrics_day = time.strftime('%Y-%m-%d', time.gmtime(time.time() + 19800))
        self.positions_taken_today = 0
        self.positions_closed_today = 0
        # Deliberate research switch. Default preserves normal protective-stop behaviour.
        self.no_protective_stops_test = os.getenv("INDEPENDENT_FLOW_NO_PROTECTIVE_STOPS", "false").strip().lower() in {"1", "true", "yes", "on"}
        # Safe first-run compatibility gate: probe Binance pre-entry reduce-only
        # conditional orders, cancel them, and NEVER submit an entry in this mode.
        self.pre_entry_protection_probe_only = os.getenv("FLOW_PRE_ENTRY_PROTECTION_PROBE_ONLY", "false").strip().lower() in {"1", "true", "yes", "on"}
        self._pre_entry_probed_symbols: set[str] = set()
        # The worker is queried only by detached refresh tasks. The trading loop
        # consumes a short-lived cache and never waits for research HTTP.
        self.momentum_worker_url = os.getenv("MOMENTUM_SURVIVAL_WORKER_URL", "").rstrip("/")
        self.momentum_worker_token = os.getenv("MOMENTUM_SURVIVAL_WORKER_TOKEN", "")
        self.momentum_gate_enabled = os.getenv("FLOW_MOMENTUM_SURVIVAL_GATE_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}
        self.momentum_cache: dict[tuple[str, str], dict[str, Any]] = {}
        self.momentum_refresh_pending: set[tuple[str, str]] = set()
        self.momentum_last_refresh_monotonic: dict[tuple[str, str], float] = {}
        self.momentum_refresh_tasks: set[asyncio.Task] = set()
        self.momentum_worker_requests = 0
        self.momentum_worker_successes = 0
        self.momentum_worker_failures = 0

    def select_strategy(self, strategy_id: str) -> dict[str, Any]:
        normalized = str(strategy_id or "").strip().upper()
        if normalized not in {"INDEPENDENT_FLOW", "FIVE_EQUATION"}:
            raise ValueError("Strategy must be INDEPENDENT_FLOW or FIVE_EQUATION.")
        # Selection applies only to future entries. Existing positions keep their
        # already-submitted exchange-side protection and current exit lifecycle.
        self.selected_strategy_id = normalized
        return self.status()

    async def initialize_persistence(self):
        """Wait for operator-selected Flow settings; never inject trading defaults."""
        self.config_source = "APP_SELECTION_REQUIRED"
        self.watchlist = []
        self.margin_usdt = 0.0
        self.leverage = 0
        logger.info("FLOW_STARTUP_CONFIG source=APP_SELECTION_REQUIRED; no hard-coded trading defaults applied.")

        # Independent Flow state is exchange-primary. Do not restore active
        # positions, exit protection, fills, or metrics from Supabase. Binance
        # positionRisk + open Algo orders reconstruct exchange-owned state below.
        # Volatile strategy-only fields (peak/trough/samples) intentionally reset
        # after restart; no new entries are allowed until exchange recovery passes.
        await self._restore_local_five_equation_positions()

    async def _restore_local_five_equation_positions(self):
        # Restore Five-Equation-owned state from the local SQLite journal
        # even when Supabase is unavailable. Exchange reconciliation remains
        # authoritative for whether an order is currently open/protected.
        from collections import deque
        for row in self.execution_ledger.load_positions():
            symbol = str(row.get("symbol") or "").upper()
            saved = row.get("state") if isinstance(row.get("state"), dict) else {}
            if not symbol or symbol in self.exit_states or saved.get("strategy_id") != "FIVE_EQUATION":
                continue
            try:
                restored = MomentumExitState(
                    symbol=symbol, side=str(saved.get("side") or "").upper(),
                    entry_price=float(saved.get("entry_price") or 0),
                    quantity=float(saved.get("quantity") or 0),
                    peak_price=float(saved.get("peak_price") or saved.get("entry_price") or 0),
                    trough_price=float(saved.get("trough_price") or saved.get("entry_price") or 0),
                    target_price=float(saved["target_price"]) if saved.get("target_price") is not None else None,
                    trailing_armed=bool(saved.get("trailing_armed")),
                    protective_order_id=saved.get("protective_order_id"),
                    protective_trigger=float(saved["protective_trigger"]) if saved.get("protective_trigger") is not None else None,
                    pending_client_algo_id=saved.get("pending_client_algo_id"),
                    take_profit_order_id=saved.get("take_profit_order_id"),
                    take_profit_trigger=float(saved["take_profit_trigger"]) if saved.get("take_profit_trigger") is not None else None,
                    pending_take_profit_client_algo_id=saved.get("pending_take_profit_client_algo_id"),
                    protection_status=str(saved.get("protection_status") or "UNVERIFIED_AFTER_RESTART"),
                    protection_error=saved.get("protection_error"),
                    pending_close_client_order_id=saved.get("pending_close_client_order_id"),
                    created_at_ms=int(saved.get("created_at_ms") or 0),
                    slippage_bps_per_side=float(saved.get("slippage_bps_per_side") or 2.0),
                    expected_funding_cost_usdt=float(saved.get("expected_funding_cost_usdt") or 0.0),
                    strategy_id="FIVE_EQUATION",
                )
                restored.samples = deque(saved.get("samples") or [], maxlen=40)
                if restored.side in {"BUY", "SELL"} and restored.entry_price > 0 and restored.quantity > 0:
                    self.exit_states[symbol] = restored
                    self.owned_positions.setdefault(symbol, {
                        "symbol": symbol, "order_id": str(row.get("order_id") or ""),
                        "side": restored.side, "quantity": restored.quantity,
                        "entry_price": restored.entry_price,
                    })
                    logger.warning("FIVE_EQUATION_SQLITE_STATE_RESTORED symbol=%s order_id=%s protection_status=UNVERIFIED_REQUIRES_BINANCE_RECONCILIATION", symbol, row.get("order_id"))
            except (TypeError, ValueError, KeyError):
                logger.exception("Ignoring invalid local Five-Equation ledger row symbol=%s", symbol)


    async def refresh_persisted_metrics(self, *, force: bool = False):
        """Refresh cheap process-local counters; historical results come from Binance APIs."""
        now = time.monotonic()
        if not force and now - self._metrics_refreshed_at < 1:
            return dict(self.metrics_24h)
        self.metrics_24h = {
            "identified": len(self._last_identified_bucket),
            "taken": int(self.positions_taken_today),
            "closed": int(self.positions_closed_today),
            "active": len(self.open_positions),
            "window": "process-local",
            "source": "LOCAL_RUNTIME_COUNTERS",
        }
        self._metrics_refreshed_at = now
        return dict(self.metrics_24h)

    async def _persist_exit_state_best_effort(self, symbol: str, state: MomentumExitState) -> bool:
        """Persist protection intent when storage is available, without blocking exchange safety orders."""
        try:
            await self._persist_exit_state(symbol, state)
            return True
        except Exception as exc:
            logger.error(
                "FLOW_PROTECTION_STATE_PERSIST_PENDING symbol=%s status=%s error=%s",
                symbol, state.protection_status, f"{type(exc).__name__}: {str(exc)[:180]}",
            )
            return False

    async def _persist_exit_state(self, symbol: str, state: MomentumExitState) -> None:
        owned = self.owned_positions.get(symbol) or {}
        order_id = str(owned.get("order_id") or "")
        if not order_id:
            return
        payload = {
            "side": state.side, "entry_price": state.entry_price, "quantity": state.quantity,
            "peak_price": state.peak_price, "trough_price": state.trough_price,
            "samples": list(state.samples), "target_price": state.target_price,
            "trailing_armed": state.trailing_armed,
            "protective_order_id": state.protective_order_id,
            "protective_trigger": state.protective_trigger,
            "pending_client_algo_id": state.pending_client_algo_id,
            "take_profit_order_id": state.take_profit_order_id,
            "take_profit_trigger": state.take_profit_trigger,
            "pending_take_profit_client_algo_id": state.pending_take_profit_client_algo_id,
            "protection_status": state.protection_status,
            "protection_error": state.protection_error,
            "pending_close_client_order_id": state.pending_close_client_order_id,
            "created_at_ms": state.created_at_ms,
            "slippage_bps_per_side": state.slippage_bps_per_side,
            "expected_funding_cost_usdt": state.expected_funding_cost_usdt,
            "strategy_id": getattr(state, "strategy_id", "INDEPENDENT_FLOW"),
        }
        if getattr(state, "strategy_id", "INDEPENDENT_FLOW") == "FIVE_EQUATION":
            # Local SQLite is the execution ledger of record for Five-Equation.
            # Checkpoint before any remote best-effort synchronization.
            self.execution_ledger.save_position(symbol=symbol, order_id=order_id, state=payload)
            self.execution_ledger.record_event(
                symbol=symbol, event_type=str(state.protection_status or "STATE_UPDATED"),
                payload={"order_id": order_id, "sl_client_algo_id": state.pending_client_algo_id,
                         "tp_client_algo_id": state.pending_take_profit_client_algo_id,
                         "sl_trigger": state.protective_trigger, "tp_trigger": state.take_profit_trigger},
            )
            logger.info("FIVE_EQUATION_SQLITE_CHECKPOINT symbol=%s order_id=%s path=%s", symbol, order_id, self.execution_ledger.path)
            return
        # Independent Flow's strategy-only exit state is volatile and rebuilt
        # from current Binance position + active Algo orders after a restart.
        # Exchange orders, not this cache, prove that protection exists.
        logger.debug("FLOW_EXIT_STATE_MEMORY_ONLY symbol=%s order_id=%s", symbol, order_id)
        return

    @staticmethod
    def normalize_symbols(symbols: list[str]) -> list[str]:
        result = []
        for raw in symbols:
            symbol = str(raw or "").strip().upper()
            if not symbol:
                continue
            if not symbol.isalnum() or not symbol.endswith("USDT") or len(symbol) > 24:
                raise ValueError(f"Invalid Binance USD-M USDT perpetual symbol: {symbol}")
            if symbol not in result:
                result.append(symbol)
        if len(result) > 30:
            raise ValueError("The Flow watchlist supports up to 30 currency pairs.")
        return result

    async def configure_watchlist(self, symbols: list[str], *, persist: bool = True) -> dict[str, Any]:
        normalized = self.normalize_symbols(symbols)
        async with self.lock:
            if self.running and normalized != self.watchlist:
                raise ValueError("Stop the Flow engine before changing its watchlist.")
            removed = set(self.watchlist) - set(normalized)
            blocked = removed.intersection(self.owned_positions)
            if blocked:
                raise ValueError("Cannot remove a pair while its Flow-managed Demo position is still open: " + ", ".join(sorted(blocked)))
            # Flow configuration is operator-selected and process-local; Binance
            # remains authoritative for all exchange execution state.
            added = set(normalized) - set(self.watchlist)
            for symbol in removed:
                monitor = self.monitors.pop(symbol, None)
                if monitor:
                    await monitor.stop()
                self.symbol_state.pop(symbol, None)
            for symbol in added:
                monitor = OrderFlowMonitor()
                self.monitors[symbol] = monitor
                self.symbol_state[symbol] = {
                    "symbol": symbol, "feed_status": "STARTING", "signal": "WAITING",
                    "reason": "Waiting for synchronized market data", "last_update_ms": None,
                }
                asyncio.create_task(self._start_monitor(symbol, monitor))
            self.watchlist = normalized
        if persist:
            self.persistence_error = None
        return self.status()

    async def _start_monitor(self, symbol: str, monitor: OrderFlowMonitor):
        try:
            await monitor.select("demo", symbol)
        except Exception as exc:
            self.symbol_state.setdefault(symbol, {})["feed_status"] = "ERROR"
            self.symbol_state.setdefault(symbol, {})["reason"] = str(exc)[:180]

    async def start_shadow_only(self) -> dict[str, Any]:
        """Start Five-Equation observation without private account reads or order submission."""
        if self.client.base_url != "https://demo-fapi.binance.com":
            raise BinanceDemoError("Observation mode is restricted to Binance Futures Demo public market data.")
        if not self.watchlist:
            await self.configure_watchlist(["BTCUSDT"], persist=False)
        if self.running:
            if not self.shadow_only:
                raise RuntimeError("Stop the execution engine before switching to observation-only mode.")
            return self.status()
        self.selected_strategy_id = "FIVE_EQUATION"
        self.shadow_only = True
        self.last_error = None
        self.running = True
        self.task = asyncio.create_task(self._run_loop(), name="independent-flow-five-equation-shadow")
        logger.warning("FIVE_EQUATION_SHADOW_STARTED symbols=%s order_submission_enabled=False supabase_required=False", self.watchlist)
        return self.status()

    async def start(self, *, margin_usdt: float, leverage: int) -> dict[str, Any]:
        margin = float(margin_usdt)
        if not math.isfinite(margin) or margin <= 0:
            raise ValueError("Margin amount must be a positive USDT value.")
        if isinstance(leverage, bool) or int(leverage) != leverage or not 1 <= int(leverage) <= 20:
            raise ValueError("Leverage must be an integer between 1x and 20x.")
        if not self.watchlist:
            raise ValueError("Add at least one USDT perpetual pair to the Flow watchlist.")
        if self.client.base_url != "https://demo-fapi.binance.com":
            raise BinanceDemoError("Independent Flow execution is restricted to Binance Futures Demo.")
        if self.no_protective_stops_test and self.client.base_url != "https://demo-fapi.binance.com":
            raise BinanceDemoError("No-protective-stop research mode is restricted to Binance Futures Demo.")
        mode = await self.client.get_position_mode()
        if mode.get("dualSidePosition") is not False:
            raise BinanceDemoError("V1 requires Binance One-way Mode. The engine will not change your account position mode.")
        self.margin_usdt = margin
        self.leverage = int(leverage)
        self.config_source = "APP_SELECTION"
        logger.info("FLOW_CONFIG_APPLIED_FROM_APP symbols=%s margin_usdt=%s leverage=%s", self.watchlist, self.margin_usdt, self.leverage)
        if self.running:
            return self.status()
        # Rebuild exchange-owned exposure before scanning. Any unresolved
        # protection gap is a hard start interlock: the strategy must not open
        # another position while an existing watched position lacks a verified
        # Binance SL/TP pair. Recovery remains read-only; a human/operator can
        # reconcile the existing exposure before restarting the engine.
        await self.recover_primary_state_from_exchange()
        self.last_error = None
        self.shadow_only = False
        self.running = True
        self.user_stream = BinanceDemoUserDataMonitor(
            client=self.client, on_event=self._on_private_order_event,
            on_algo_event=self._on_private_algo_event,
            on_disconnect=self._on_private_stream_disconnect,
        )
        await self.user_stream.start()
        self.task = asyncio.create_task(self._run_loop(), name="independent-flow-demo-execution")
        logger.info("INDEPENDENT_FLOW_ENGINE_STARTED symbols=%s margin=%s leverage=%s", self.watchlist, margin, leverage)
        return self.status()

    async def stop(self) -> dict[str, Any]:
        self.running = False
        self.shadow_only = False
        task, self.task = self.task, None
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if self.user_stream:
            await self.user_stream.stop()
            self.user_stream = None
        tasks = list(self.momentum_refresh_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.momentum_refresh_tasks.clear()
        self.momentum_refresh_pending.clear()
        return self.status()

    async def _run_loop(self):
        while self.running:
            started = time.perf_counter()
            try:
                # One account-position read reconciles all symbols, including manual
                # closes made directly on Binance Demo.
                exchange_positions = {} if self.shadow_only else await self.reconcile_exchange_positions(source="periodic_loop")
                for symbol in list(self.watchlist):
                    if not self.running:
                        break
                    await self._evaluate_symbol(symbol, exchange_positions.get(symbol))
                self.last_error = None
                self.last_cycle_ms = int(time.time() * 1000)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = f"{type(exc).__name__}: {str(exc)[:180]}"
                logger.exception("Independent Flow engine cycle failed")
            elapsed = time.perf_counter() - started
            await asyncio.sleep(max(0.15, 0.5 - elapsed))

    def record_market_tick(self, event: dict):
        """Record actual aggTrade ticks only for currently open Five-Equation predictions."""
        try:
            symbol = str(event.get("s") or "").upper()
            price = float(event.get("p") or 0)
            if not symbol or price <= 0:
                return
            self.research_ledger.record_tick(
                symbol=symbol, price=price,
                exchange_time_ms=int(event.get("T") or event.get("E") or time.time()*1000),
                received_time_ms=int(time.time()*1000),
                quantity=float(event.get("q") or 0),
                aggressor="SELL" if event.get("m") is True else "BUY",
                exchange_trade_id=str(event.get("a") or "") or None,
            )
        except Exception:
            logger.exception("Five-Equation research tick capture failed")

    async def _on_private_order_event(self, event: dict):
        """Process exact private order event, then reconcile exchange position state."""
        event_type = str(event.get("e") or "")
        if event_type == "ALGO_UPDATE":
            algo = event.get("o") if isinstance(event.get("o"), dict) else {}
            logger.info(
                "FLOW_ALGO_UPDATE symbol=%s client_algo_id=%s algo_id=%s status=%s type=%s trigger=%s",
                algo.get("s"), algo.get("caid") or algo.get("c"), algo.get("aid"),
                algo.get("X"), algo.get("o"), algo.get("sp"),
            )
        elif event_type == "ORDER_TRADE_UPDATE":
            order = event.get("o") if isinstance(event.get("o"), dict) else {}
            logger.info(
                "FLOW_ORDER_TRADE_UPDATE symbol=%s client_order_id=%s order_id=%s side=%s status=%s execution=%s last_fill_qty=%s cumulative_fill_qty=%s average_fill_price=%s position_side=%s",
                order.get("s"), order.get("c"), order.get("i"), order.get("S"),
                order.get("X"), order.get("x"), order.get("l"), order.get("z"),
                order.get("ap"), order.get("ps"),
            )
            # An entry can be acknowledged as NEW and fill later. The original
            # submission coroutine then exits before it can hand the fill to the
            # bracket executor. Recover that late fill directly from Binance's
            # private stream. The bracket executor is idempotent by exchange order
            # ID, so a concurrent/duplicate event cannot submit duplicate legs.
            client_order_id = str(order.get("c") or "")
            order_status = str(order.get("X") or "").upper()
            execution_type = str(order.get("x") or "").upper()
            symbol = str(order.get("s") or "").upper()
            if (client_order_id.startswith("flowv1")
                    and order_status == "FILLED"
                    and execution_type == "TRADE"
                    and symbol
                    and self.symbol_state.get(symbol, {}).get("strategy_id") == "INDEPENDENT_FLOW"):
                try:
                    side = str(order.get("S") or "").upper()
                    filled_quantity = float(order.get("z") or 0)
                    average_fill_price = float(order.get("ap") or 0)
                    order_id = str(order.get("i") or client_order_id)
                    if side not in {"BUY", "SELL"} or not math.isfinite(filled_quantity) or filled_quantity <= 0:
                        raise BinanceDemoError("Late Flow fill event omitted a valid side or cumulative fill quantity.")
                    if not math.isfinite(average_fill_price) or average_fill_price <= 0:
                        rows = await self.client.get_position_risk(symbol=symbol)
                        position = next((row for row in rows if str(row.get("symbol") or "").upper() == symbol), None)
                        if position is None:
                            raise BinanceDemoError("Late Flow fill has no authoritative Binance position row.")
                        average_fill_price = float(position.get("entryPrice") or 0)
                        actual_amount = float(position.get("positionAmt") or 0)
                        if not math.isfinite(actual_amount) or actual_amount == 0 or (actual_amount > 0) != (side == "BUY"):
                            raise BinanceDemoError("Late Flow fill does not match the authoritative Binance position.")
                        filled_quantity = abs(actual_amount)
                    if not math.isfinite(average_fill_price) or average_fill_price <= 0:
                        raise BinanceDemoError("Late Flow fill has no valid Binance average entry price.")
                    bracket_result = await self.percentage_bracket_executor.on_flow_fill(
                        symbol=symbol, side=side, average_fill_price=average_fill_price,
                        filled_quantity=filled_quantity, trade_id=order_id,
                        # The original entry attempt owns the pre-staged SL/TP pair.
                        # Late private-stream fills must adopt that exact pair rather
                        # than silently falling through to a second pxsl/pxtp bracket.
                        pair_id=client_order_id,
                    )
                    state = self.symbol_state.setdefault(symbol, {"symbol": symbol})
                    state.update({
                        "execution": "FILLED",
                        "protection_status": bracket_result.get("status"),
                        "pair_status": bracket_result.get("status"),
                        "protective_stop_verified": bool(bracket_result.get("sl_verified")),
                        "take_profit_verified": bool(bracket_result.get("tp_verified")),
                        "sl_tp_executor_result": bracket_result,
                        "reason": bracket_result.get("error") or "Late Binance fill handed to independent protection executor.",
                    })
                    if bracket_result.get("status") == "PROTECTION_INCOMPLETE":
                        emergency = bracket_result.get("emergency_close") or {}
                        confirmed_flat = emergency.get("confirmed_flat") is True
                        state.update({
                            "entry_blocked": not confirmed_flat,
                            "emergency_close_status": emergency.get("status", "CLOSE_OUTCOME_UNKNOWN"),
                            "emergency_close_pending": not confirmed_flat,
                            "exit_status": "EMERGENCY_CLOSED" if confirmed_flat else "EMERGENCY_CLOSE_PENDING",
                            "exit_reason": "PROTECTION_FAILURE_EMERGENCY_MARKET_CLOSE",
                            "exit_verified": confirmed_flat,
                        })
                    elif bracket_result.get("status") == "EMERGENCY_CLOSED":
                        state.update({
                            "entry_blocked": False, "emergency_close_status": "EMERGENCY_CLOSED",
                            "emergency_close_pending": False, "exit_status": "EMERGENCY_CLOSED",
                            "exit_reason": "PROTECTION_FAILURE_EMERGENCY_MARKET_CLOSE",
                            "exit_verified": True,
                        })
                    else:
                        state["entry_blocked"] = False
                    logger.info(
                        "FLOW_LATE_FILL_PROTECTION_HANDOFF symbol=%s order_id=%s status=%s",
                        symbol, order_id, bracket_result.get("status"),
                    )
                except Exception:
                    logger.exception(
                        "FLOW_LATE_FILL_PROTECTION_HANDOFF_FAILED symbol=%s order_id=%s",
                        symbol, order.get("i"),
                    )
                    state = self.symbol_state.setdefault(symbol, {"symbol": symbol})
                    state.update({
                        "entry_blocked": True, "protection_status": "PROTECTION_INCOMPLETE",
                        "pair_status": "LATE_FILL_HANDOFF_FAILED",
                        "reason": "A late Binance Flow fill could not be handed to protection; symbol entry is blocked pending reconciliation.",
                    })
        try:
            await self.reconcile_exchange_positions(source="private_order_event")
        except Exception:
            logger.exception("Flow private-stream position reconciliation failed")

    async def _on_private_algo_event(self, event: dict):
        """Record Binance Algo lifecycle events without re-verifying or modifying protections."""
        payload = event.get("ao") if isinstance(event.get("ao"), dict) else (
            event.get("o") if isinstance(event.get("o"), dict) else {}
        )
        symbol = str(payload.get("s") or "").upper()
        if not symbol:
            return
        client_algo_id = str(payload.get("caid") or payload.get("c") or "")
        algo_id = str(payload.get("aid") or payload.get("i") or "")
        event_status = str(payload.get("X") or payload.get("algoStatus") or "").upper()
        logger.info(
            "FLOW_ALGO_EVENT_RECORDED symbol=%s client_algo_id=%s algo_id=%s status=%s type=%s trigger=%s "
            "protection_action=NONE",
            symbol, client_algo_id, algo_id, event_status,
            payload.get("o") or payload.get("orderType"),
            payload.get("tp") or payload.get("sp") or payload.get("triggerPrice") or payload.get("trigger_price"),
        )
        # Backend owns the OCO relationship because Binance does not link these
        # two conditional orders atomically. Cancel and verify only the sibling
        # recorded against this exact entry attempt.
        if event_status in {"TRIGGERED", "FINISHED"}:
            try:
                recovered_exit = self.exit_states.get(symbol)
                recovered_sibling_id = None
                recovered_triggered_leg = None
                if recovered_exit is not None and algo_id:
                    sl_exchange_id = str(getattr(recovered_exit, "protective_order_id", "") or "")
                    tp_exchange_id = str(getattr(recovered_exit, "take_profit_order_id", "") or "")
                    if algo_id == sl_exchange_id:
                        recovered_sibling_id = tp_exchange_id or None
                        recovered_triggered_leg = "SL"
                    elif algo_id == tp_exchange_id:
                        recovered_sibling_id = sl_exchange_id or None
                        recovered_triggered_leg = "TP"
                lifecycle = await self.percentage_bracket_executor.on_algo_event(
                    symbol=symbol, client_algo_id=client_algo_id, status=event_status,
                    sibling_algo_id=recovered_sibling_id,
                    triggered_leg_hint=recovered_triggered_leg,
                )
                if lifecycle.get("status") == "EXIT_RECONCILIATION_REQUIRED":
                    state = self.symbol_state.setdefault(symbol, {"symbol": symbol})
                    state.update({
                        "entry_blocked": True,
                        "protection_status": "EXIT_RECONCILIATION_REQUIRED",
                        "sibling_cancel_verified": lifecycle.get("sibling_cancel_verified") is True,
                        "protection_exit_lifecycle": lifecycle,
                    })
            except Exception:
                logger.exception("Backend protection sibling lifecycle failed symbol=%s client_algo_id=%s",
                                 symbol, client_algo_id)
                state = self.symbol_state.setdefault(symbol, {"symbol": symbol})
                state.update({"entry_blocked": True,
                              "protection_status": "EXIT_RECONCILIATION_REQUIRED"})
        # Position reconciliation below remains authoritative before the symbol
        # can be unlocked after a protection trigger.
        if event_status in {"TRIGGERING", "TRIGGERED"}:
            self._flat_since_monotonic[symbol] = time.monotonic() - 1.5
        if event_status in {"TRIGGERING", "TRIGGERED", "FINISHED", "EXPIRED", "CANCELED", "CANCELLED"}:
            try:
                await self.reconcile_exchange_positions(source="algo_lifecycle_event")
            except Exception:
                logger.exception("Flow position-only refresh after Binance Algo event failed symbol=%s", symbol)


    async def _on_private_stream_disconnect(self):
        # The 500 ms REST reconciliation loop remains the fallback while the
        # private stream reconnects.
        logger.warning("Flow private stream disconnected; REST reconciliation fallback remains active")

    def _roll_metrics_day(self):
        today = time.strftime('%Y-%m-%d', time.gmtime(time.time() + 19800))
        if today != self._metrics_day:
            self._metrics_day = today
            self.positions_taken_today = 0
            self.positions_closed_today = 0

    async def _classify_exchange_flattened_position(self, symbol: str, owned: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        """Identify an exchange-side Flow stop only from authoritative Algo order history."""
        state = self.exit_states.get(symbol)
        algo_id = str(state.protective_order_id) if state and state.protective_order_id else ""
        tp_algo_id = str(state.take_profit_order_id) if state and state.take_profit_order_id else ""
        for candidate_id, expected_type, reason in (
            (algo_id, "STOP_MARKET", "STOP_LOSS"),
            (tp_algo_id, "TAKE_PROFIT_MARKET", "TAKE_PROFIT"),
        ):
            if not candidate_id:
                continue
            try:
                order = await self.client.get_algo_order(symbol=symbol, algo_id=candidate_id)
                status = str(order.get("status") or "").upper()
                if str(order.get("type") or "").upper() == expected_type and status in {"TRIGGERING", "TRIGGERED", "FINISHED", "EXECUTED"}:
                    return reason, {"algo_order_id": candidate_id, "algo_status": status,
                                    "algo_type": expected_type, "trigger_price": order.get("stopPrice")}
            except Exception as exc:
                logger.warning("Flow protective algo classification lookup failed symbol=%s id=%s error=%s",
                               symbol, candidate_id, type(exc).__name__)
        if algo_id:
            try:
                order = await self.client.get_algo_order(symbol=symbol, algo_id=algo_id)
                status = str(order.get("status") or "").upper()
                evidence = {"algo_order_id": algo_id, "algo_status": status,
                            "algo_type": order.get("type"), "trigger_price": order.get("stopPrice")}
                if str(order.get("type") or "").upper() == "STOP_MARKET" and status in {"TRIGGERING", "TRIGGERED", "FINISHED", "EXECUTED"}:
                    return "STOP_LOSS", evidence
            except Exception as exc:
                return "EXCHANGE_EXTERNAL_CLOSE_UNKNOWN", {"algo_order_id": algo_id,
                    "lookup_error": type(exc).__name__}
        opened_at = owned.get("opened_at")
        try:
            from datetime import datetime, timezone
            if opened_at:
                opened = datetime.fromisoformat(str(opened_at).replace("Z", "+00:00"))
                start_ms = max(int((time.time() - 7 * 24 * 3600) * 1000),
                               max(0, int(opened.timestamp() * 1000) - 60_000))
            else:
                start_ms = int((time.time() - 7 * 24 * 3600) * 1000)
            end_ms = int(time.time() * 1000)
            history = await self.client.get_all_algo_orders(
                symbol=symbol, start_time_ms=start_ms, end_time_ms=end_ms, limit=1000)
            opened_ms = int(opened.timestamp() * 1000) if opened_at else start_ms
            candidates = [row for row in history
                          if str(row.get("clientOrderId") or "").startswith("flowx")
                          and str(row.get("type") or "").upper() == "STOP_MARKET"
                          and str(row.get("status") or "").upper() in {"TRIGGERED", "FINISHED", "EXECUTED"}
                          and int(row.get("createTime") or row.get("time") or 0) >= opened_ms]
            if candidates:
                order = max(candidates, key=lambda row: int(row.get("updateTime") or row.get("createTime") or 0))
                return "STOP_LOSS", {"algo_order_id": str(order.get("orderId") or ""),
                    "algo_status": order.get("status"), "algo_type": order.get("type"),
                    "trigger_price": order.get("stopPrice"), "matched_by": "FLOW_STOP_ALGO_HISTORY"}
            return "EXCHANGE_EXTERNAL_CLOSE_UNKNOWN", {
                "algo_history_checked": True, "flow_stop_trigger_found": False}
        except Exception as exc:
            return "EXCHANGE_EXTERNAL_CLOSE_UNKNOWN", {
                "algo_history_checked": False, "lookup_error": type(exc).__name__}

    async def recover_primary_state_from_exchange(self) -> dict[str, Any]:
        """Rebuild this strategy runtime's live positions from Binance before entries.

        Binance is authoritative for exposure and open Algo orders. New Flow
        brackets use the independent pxsl/pxtp namespace; legacy Five-Equation
        brackets retain flowxsl/flowxtp. No orders are created or repaired here.
        """
        if self.client.base_url != "https://demo-fapi.binance.com":
            raise BinanceDemoError("Exchange-primary recovery is restricted to Binance Futures Demo.")
        positions, algo_orders = await asyncio.gather(
            self.client.get_position_risk(),
            self.client.get_open_algo_orders(),
        )
        active_by_symbol = {}
        for row in positions:
            symbol = str(row.get("symbol") or "").upper()
            try:
                amount = float(row.get("positionAmt") or 0)
                entry = float(row.get("entryPrice") or 0)
            except (TypeError, ValueError, OverflowError):
                continue
            if symbol and math.isfinite(amount) and amount and math.isfinite(entry) and entry > 0:
                active_by_symbol[symbol] = (row, amount, entry)

        flow_orders: dict[str, dict[str, list[dict]]] = {}
        for order in algo_orders:
            symbol = str(order.get("symbol") or "").upper()
            client_id = str(order.get("clientOrderId") or order.get("clientAlgoId") or "")
            kind = str(order.get("type") or "").upper()
            if not symbol or not client_id.startswith(("flowxsl", "flowxtp", "pxsl", "pxtp")):
                continue
            leg = "SL" if client_id.startswith(("flowxsl", "pxsl")) else "TP"
            if kind != ("STOP_MARKET" if leg == "SL" else "TAKE_PROFIT_MARKET"):
                continue
            flow_orders.setdefault(symbol, {"SL": [], "TP": []})[leg].append(order)

        recovered, blocked = [], []
        from collections import deque
        for symbol, (position, amount, entry) in active_by_symbol.items():
            if symbol not in self.watchlist and symbol not in flow_orders:
                continue
            legs = flow_orders.get(symbol, {"SL": [], "TP": []})
            side = "BUY" if amount > 0 else "SELL"
            close_side = "SELL" if amount > 0 else "BUY"
            valid = {}
            for leg in ("SL", "TP"):
                matches = [
                    item for item in legs[leg]
                    if str(item.get("side") or "").upper() == close_side
                    and (
                        str(item.get("closePosition", "")).lower() in {"true", "1"}
                        or str(item.get("reduceOnly", "")).lower() in {"true", "1"}
                    )
                    and (
                        str(item.get("reduceOnly", "")).lower() not in {"true", "1"}
                        or math.isclose(float(item.get("quantity") or item.get("origQty") or 0), abs(amount), rel_tol=1e-9, abs_tol=1e-12)
                    )
                    and str(item.get("status") or "").upper() in {"NEW", "ACCEPTED", "WORKING"}
                ]
                if len(matches) == 1:
                    valid[leg] = matches[0]
            if len(valid) != 2:
                # A missing bracket is acceptable only when the operator has
                # explicitly disabled the independent percentage executor.
                # In that mode Momentum Survival / other enabled exit managers
                # own the position; do not classify it as failed protection.
                if not self.percentage_bracket_executor.enabled and not valid:
                    state = MomentumExitState(
                        symbol=symbol, side=side, entry_price=entry, quantity=abs(amount),
                        peak_price=entry, trough_price=entry,
                        protection_status="DISABLED_BY_OPERATOR",
                        created_at_ms=int(position.get("updateTime") or time.time() * 1000),
                        strategy_id="INDEPENDENT_FLOW",
                    )
                    self.exit_states[symbol] = state
                    self.owned_positions[symbol] = {
                        "symbol": symbol, "order_id": None, "side": side,
                        "quantity": abs(amount), "entry_price": entry,
                        "recovered_from_exchange": True,
                        "protection_mode": "OPERATOR_DISABLED",
                    }
                    self.open_positions[symbol] = {
                        "symbol": symbol, "side": side, "quantity": abs(amount),
                        "entry_price": entry, "mark_price": float(position.get("markPrice") or entry),
                    }
                    recovered.append(symbol)
                    continue
                blocked.append({
                    "symbol": symbol, "side": side, "quantity": abs(amount),
                    "missing_or_ambiguous": [leg for leg in ("SL", "TP") if leg not in valid],
                })
                continue
            sl, tp = valid["SL"], valid["TP"]
            try:
                sl_trigger = float(sl.get("stopPrice") or 0)
                tp_trigger = float(tp.get("stopPrice") or 0)
            except (TypeError, ValueError, OverflowError):
                blocked.append({"symbol": symbol, "missing_or_ambiguous": ["INVALID_TRIGGER"]})
                continue
            if not all(math.isfinite(x) and x > 0 for x in (sl_trigger, tp_trigger)):
                blocked.append({"symbol": symbol, "missing_or_ambiguous": ["INVALID_TRIGGER"]})
                continue
            state = MomentumExitState(
                symbol=symbol, side=side, entry_price=entry, quantity=abs(amount),
                peak_price=entry, trough_price=entry,
                protective_order_id=str(sl.get("orderId") or ""),
                protective_trigger=sl_trigger,
                take_profit_order_id=str(tp.get("orderId") or ""),
                take_profit_trigger=tp_trigger,
                protection_status="PROTECTED_FROM_EXCHANGE",
                created_at_ms=int(position.get("updateTime") or time.time() * 1000),
                strategy_id="INDEPENDENT_FLOW",
            )
            self.exit_states[symbol] = state
            self.owned_positions[symbol] = {
                "symbol": symbol, "order_id": None, "side": side,
                "quantity": abs(amount), "entry_price": entry,
                "recovered_from_exchange": True,
            }
            self.open_positions[symbol] = {
                "symbol": symbol, "side": side, "quantity": abs(amount),
                "entry_price": entry, "mark_price": float(position.get("markPrice") or entry),
            }
            recovered.append(symbol)

        # A watched live position without exactly one valid Flow SL and TP is
        # unresolved. Do not start the scanner or permit fresh entries.
        self.exchange_recovery_status = {
            "source": "BINANCE_DEMO", "ready": not blocked,
            "recovered_symbols": sorted(recovered), "blocked_positions": blocked,
            "checked_at_ms": int(time.time() * 1000),
        }
        self._positions_initialized = not blocked
        logger.info(
            "FLOW_EXCHANGE_PRIMARY_RECOVERY ready=%s recovered=%s blocked=%s",
            not blocked, sorted(recovered), blocked,
        )
        if blocked:
            raise BinanceDemoError(
                "Exchange recovery blocked: open positions lack one unambiguous active Flow SL and TP: "
                + ", ".join(item["symbol"] for item in blocked)
            )
        return dict(self.exchange_recovery_status)

    async def reconcile_exchange_positions(self, *, source: str = "unspecified"):
        """Coalesce concurrent callers into one snapshot plus at most one trailing refresh."""
        normalized_source = str(source or "unspecified")[:48]
        task = self._reconciliation_task
        if task is not None and not task.done():
            self._reconciliation_requested = True
            self._reconciliation_request_sources.add(normalized_source)
            self._reconciliation_coalesced_requests += 1
            logger.debug(
                "FLOW_RECONCILIATION_REQUEST_COALESCED source=%s coalesced_total=%s",
                normalized_source, self._reconciliation_coalesced_requests,
            )
            return await asyncio.shield(task)

        self._reconciliation_requested = False
        self._reconciliation_request_sources = {normalized_source}
        task = asyncio.create_task(
            self._run_coalesced_position_reconciliation(normalized_source),
            name="flow-binance-position-reconciliation",
        )
        self._reconciliation_task = task
        try:
            return await asyncio.shield(task)
        finally:
            if task.done() and self._reconciliation_task is task:
                self._reconciliation_task = None

    async def _run_coalesced_position_reconciliation(self, initial_source: str):
        started = time.perf_counter()
        refreshes = 0
        result = {}
        try:
            # First snapshot covers the original request. Any overlapping caller,
            # including one arriving before this coroutine first gets scheduled,
            # marks one trailing refresh so a newer exchange state is not missed.
            sources = sorted(self._reconciliation_request_sources)
            self._reconciliation_request_sources.clear()
            snapshot_started = time.perf_counter()
            result = await self._reconcile_exchange_positions_snapshot()
            refreshes += 1
            snapshot_ms = (time.perf_counter() - snapshot_started) * 1000
            logger.info(
                "FLOW_RECONCILIATION_SNAPSHOT source=%s refresh=%s snapshot_ms=%.1f "
                "positions=%s symbols=%s coalesced_requests=%s",
                ",".join(sources) or initial_source, refreshes, snapshot_ms,
                len(result), ",".join(sorted(result)) or "none",
                self._reconciliation_coalesced_requests,
            )

            # Collapse all requests received during the first read into exactly
            # one trailing Binance snapshot. Requests during that trailing read
            # are included in its result and do not create an unbounded loop.
            if self._reconciliation_requested:
                trailing_sources = sorted(self._reconciliation_request_sources)
                self._reconciliation_requested = False
                self._reconciliation_request_sources.clear()
                snapshot_started = time.perf_counter()
                result = await self._reconcile_exchange_positions_snapshot()
                refreshes += 1
                snapshot_ms = (time.perf_counter() - snapshot_started) * 1000
                logger.info(
                    "FLOW_RECONCILIATION_SNAPSHOT source=%s refresh=%s snapshot_ms=%.1f "
                    "positions=%s symbols=%s coalesced_requests=%s",
                    ",".join(trailing_sources) or initial_source, refreshes, snapshot_ms,
                    len(result), ",".join(sorted(result)) or "none",
                    self._reconciliation_coalesced_requests,
                )

            logger.info(
                "FLOW_RECONCILIATION_BATCH_COMPLETED source=%s refreshes=%s total_ms=%.1f "
                "coalesced_requests=%s",
                initial_source, refreshes, (time.perf_counter() - started) * 1000,
                self._reconciliation_coalesced_requests,
            )
            return result
        finally:
            self._reconciliation_requested = False
            self._reconciliation_request_sources.clear()

    async def _reconcile_exchange_positions_snapshot(self):
        """Refresh watched open positions from one Binance snapshot; count confirmed flat transitions."""
        async with self.reconciliation_lock:
            self._roll_metrics_day()
            rows = await self.client.get_position_risk()
            exchange_positions = {}
            for row in rows:
                try:
                    amount = float(row.get("positionAmt", 0) or 0)
                except (TypeError, ValueError):
                    continue
                symbol = str(row.get("symbol", "")).upper()
                if amount and (symbol in self.watchlist or symbol in self.owned_positions):
                    exchange_positions[symbol] = row

            previous = set(self.open_positions)
            current = set(exchange_positions)
            for symbol in current:
                self._flat_since_monotonic.pop(symbol, None)
            # Retain the legacy in-process reconciliation counter for compatibility;
            # only the durable Flow-owned events feed the new 24h performance cards.
            self.positions_closed_today += len(previous - current)
            for symbol in list(self.owned_positions):
                if symbol not in current:
                    flat_since = self._flat_since_monotonic.setdefault(symbol, time.monotonic())
                    if time.monotonic() - flat_since < 1.5:
                        logger.debug(
                            "FLOW_FLAT_RECONCILIATION_GRACE symbol=%s elapsed_ms=%.1f; "
                            "retaining protective state for Binance Algo event",
                            symbol, (time.monotonic() - flat_since) * 1000,
                        )
                        continue
                    owned = self.owned_positions.pop(symbol)
                    self.exchange_timer_executor.disarm(str(owned.get("order_id") or ""))
                    self._flat_since_monotonic.pop(symbol, None)
                    order_id = str(owned.get("order_id") or "")
                    reason, evidence = await self._classify_exchange_flattened_position(symbol, owned)
                    state = self.exit_states.get(symbol)
                    if state:
                        # Both Flow protections are Binance closePosition=True Algo
                        # orders. Once Binance confirms the position is flat, Binance
                        # owns their terminal lifecycle and expires/cancels the sibling.
                        # Do not issue a redundant DELETE: it races exchange-side
                        # cleanup and commonly returns -2011 for an already-terminal ID.
                        triggered_id = str(evidence.get("algo_order_id") or "")
                        sibling_ids = [str(value) for value in
                                       (state.protective_order_id, state.take_profit_order_id)
                                       if value and str(value) != triggered_id]
                        if symbol in self.symbol_state:
                            self.symbol_state[symbol].update({
                                "entry_blocked": False,
                                "stale_protective_algo_ids": [],
                                "protection_cleanup_status": "EXCHANGE_MANAGED_POSITION_FLAT",
                                "protection_cleanup_triggered_algo_id": triggered_id or None,
                                "protection_cleanup_sibling_ids": sibling_ids,
                            })
                    if order_id:
                        exit_at_ms = int(time.time() * 1000)
                        exit_metadata = {
                            "exit_reason": reason,
                            "exit_reason_source": "BINANCE_RECONCILIATION",
                            "exit_evidence": evidence,
                            "exit_at_ms": exit_at_ms,
                            "exit_trade_fills_reconciled": False,
                            "exit_trade_fill_count": 0,
                        }
                        # Algo-triggered exits do not expose the closing trade order
                        # ID in the Algo event. Reconcile the symbol's user-trade
                        # history from this position's open time and accept it only
                        # when opposite-side fills exactly cover the owned quantity.
                        try:
                            from datetime import datetime, timezone
                            opened_at = owned.get("opened_at")
                            opened_ms = 0
                            if opened_at:
                                opened_dt = datetime.fromisoformat(str(opened_at).replace("Z", "+00:00"))
                                opened_ms = max(0, int(opened_dt.astimezone(timezone.utc).timestamp() * 1000) - 1000)
                            elif state and state.created_at_ms:
                                opened_ms = max(0, int(state.created_at_ms) - 1000)
                            fills = await self.client.get_user_trades(
                                symbol=symbol, start_time_ms=opened_ms or None,
                                end_time_ms=exit_at_ms, limit=1000)
                            expected_qty = abs(float(owned.get("quantity") or
                                (state.quantity if state else 0) or 0))
                            closing_side = "SELL" if str(owned.get("side") or "BUY").upper() == "BUY" else "BUY"
                            candidates = [
                                row for row in fills
                                if str(row.get("side") or ("BUY" if row.get("buyer") else "SELL")).upper() == closing_side
                                and str(row.get("positionSide") or "BOTH").upper() in {"BOTH", "LONG" if closing_side == "SELL" else "SHORT"}
                                and int(row.get("time") or 0) >= opened_ms
                                and int(row.get("time") or 0) <= exit_at_ms
                            ]
                            by_order = {}
                            for fill in candidates:
                                by_order.setdefault(str(fill.get("orderId") or ""), []).append(fill)
                            matched = []
                            for fill_order_id, order_fills in by_order.items():
                                filled_qty = sum(abs(float(row.get("qty") or 0)) for row in order_fills)
                                if fill_order_id and expected_qty > 0 and abs(filled_qty - expected_qty) <= max(1e-10, expected_qty * 1e-8):
                                    matched.append(order_fills)
                            if len(matched) == 1:
                                closing_fills = matched[0]
                                realized = sum(float(row.get("realizedPnl") or 0) for row in closing_fills)
                                commission_usdt = sum(
                                    float(row.get("commission") or 0) for row in closing_fills
                                    if str(row.get("commissionAsset") or "USDT").upper() == "USDT"
                                )
                                qty = sum(abs(float(row.get("qty") or 0)) for row in closing_fills)
                                exit_quote = sum(abs(float(row.get("qty") or 0) * float(row.get("price") or 0)) for row in closing_fills)
                                exit_metadata.update({
                                    "exit_order_id": str(closing_fills[0].get("orderId")),
                                    "exit_price": exit_quote / qty if qty else None,
                                    "actual_exit_realized_pnl_usdt": realized,
                                    "actual_exit_commission_usdt": commission_usdt,
                                    "exit_trade_fill_count": len(closing_fills),
                                    "exit_trade_fills_reconciled": True,
                                    "exit_trade_reconciliation_method": "EXACT_QUANTITY_SINGLE_CLOSING_ORDER",
                                })
                            else:
                                exit_metadata["exit_trade_reconciliation_status"] = (
                                    "AMBIGUOUS_MATCH" if len(matched) > 1 else "NO_EXACT_CLOSING_FILL_MATCH"
                                )
                        except Exception as trade_error:
                            exit_metadata["exit_trade_reconciliation_status"] = "PENDING"
                            exit_metadata["exit_trade_reconciliation_error"] = type(trade_error).__name__
                            logger.warning("FLOW_RECONCILED_EXIT_FILL_LOOKUP_PENDING symbol=%s order_id=%s error=%s",
                                           symbol, order_id, type(trade_error).__name__)
                        # Closing fills and realized P&L are exchange records.
                        # No Supabase close/event write is performed by Flow.
                    research_trade_id = self.research_trade_ids.pop(symbol, None)
                    if research_trade_id:
                        try:
                            snapshot = self.research_ledger.snapshot(research_trade_id) or {}
                            ticks = snapshot.get("ticks") or []
                            last_price = float(ticks[-1]["price"]) if ticks else float(owned.get("entry_price") or 0)
                            if last_price > 0:
                                self.research_ledger.close_prediction(
                                    research_trade_id, exit_time_ms=int(time.time()*1000),
                                    exit_price=last_price, exit_reason=reason,
                                )
                        except Exception:
                            logger.exception("Five-Equation research ledger close failed symbol=%s", symbol)
                    self.exit_states.pop(symbol, None)
                    if symbol in self.symbol_state:
                        self.symbol_state[symbol].update({
                            "exit_status": "POSITION_CLOSED_ON_EXCHANGE", "exit_reason": reason,
                            "exit_reason_source": "BINANCE_RECONCILIATION",
                            "exit_verified": True, "reconciled_at_ms": int(time.time() * 1000)})
                    logger.info("FLOW_OWNED_POSITION_RECONCILED_CLOSED symbol=%s reason=%s source=BINANCE", symbol, reason)

            self.open_positions = {
                symbol: {
                    "symbol": symbol,
                    "side": "BUY" if float(row.get("positionAmt", 0)) > 0 else "SELL",
                    "quantity": abs(float(row.get("positionAmt", 0))),
                    "entry_price": float(row.get("entryPrice", 0)),
                    "mark_price": float(row.get("markPrice", 0)),
                }
                for symbol, row in exchange_positions.items()
            }
            self._positions_initialized = True
            await self.refresh_persisted_metrics()
            return exchange_positions

    async def _record_opportunity_outcome(
        self, *, event_id: str, event_type: str, symbol: str, side: str,
        reason: str, metadata: dict[str, Any] | None = None,
        order_id: str | None = None,
    ):
        """Keep terminal opportunity telemetry in memory; fills remain Binance-owned."""
        details = dict(metadata or {})
        details["outcome_reason"] = reason[:240]
        self.symbol_state.setdefault(symbol, {}).setdefault("recent_outcomes", []).append({
            "event_id": event_id, "event_type": event_type, "side": side,
            "order_id": order_id, "metadata": details, "recorded_at_ms": int(time.time() * 1000),
        })
        self.symbol_state[symbol]["recent_outcomes"] = self.symbol_state[symbol]["recent_outcomes"][-100:]

    @staticmethod
    def _round_flow_trigger_to_tick(trigger: float, tick: float, *, side: str, order_type: str) -> float:
        """Round Flow triggers to exchange tick without requiring a concrete client implementation."""
        try:
            price = Decimal(str(trigger))
            step = Decimal(str(tick))
        except Exception as exc:
            raise BinanceDemoError("Invalid Flow protective trigger or symbol tick size.") from exc
        if not price.is_finite() or not step.is_finite() or price <= 0 or step <= 0:
            raise BinanceDemoError("Flow protective trigger and tick size must be positive and finite.")
        direction = str(side or "").upper()
        kind = str(order_type or "").upper()
        if direction not in {"BUY", "SELL"} or kind not in {"STOP_MARKET", "TAKE_PROFIT_MARKET"}:
            raise BinanceDemoError("Invalid Flow protective trigger direction or type.")
        round_up = (kind == "STOP_MARKET" and direction == "BUY") or (kind == "TAKE_PROFIT_MARKET" and direction == "SELL")
        units = (price / step).to_integral_value(rounding=ROUND_UP if round_up else ROUND_DOWN)
        rounded = units * step
        if rounded <= 0:
            raise BinanceDemoError("Flow protective trigger rounds to zero.")
        return float(rounded)

    async def _record_five_equation_decision(self, symbol: str, decision: dict[str, Any], *, side: str | None, timestamp_ms: int, status: str) -> None:
        """Persist every Five-Equation decision, including WAIT, without affecting execution."""
        evidence = decision.get("model_evidence") if isinstance(decision.get("model_evidence"), dict) else {}
        diagnostics = evidence.get("diagnostics") if isinstance(evidence.get("diagnostics"), dict) else {}
        queue_evidence = evidence.get("queue_depletion")
        if not isinstance(queue_evidence, dict):
            queue_evidence = {}
        telemetry = {
            "strategy_id": "FIVE_EQUATION",
            "decision_status": status,
            "decision_action": decision.get("action"),
            "decision_reason": decision.get("reason"),
            "derived_side": side,
            "direction_source": diagnostics.get("direction_source", "FIVE_EQUATION_OFI"),
            "queue_direction_source": diagnostics.get("queue_direction_source", queue_evidence.get("queue_direction_source")),
            "upstream_proposed_side_ignored": diagnostics.get("upstream_proposed_side_ignored"),
            "equation_votes": evidence.get("equation_votes"),
            "failed_equations": diagnostics.get("failed_equations", []),
            "failed_gates": diagnostics.get("failed_gates", []),
            "thresholds": evidence.get("thresholds"),
            "model_evidence": evidence,
            "timestamp_ms": timestamp_ms,
        }
        # In-memory status is updated synchronously so the API can expose the
        # latest WAIT even when the persistence service is temporarily offline.
        self.symbol_state.setdefault(symbol, {"symbol": symbol}).update({
            "strategy_id": "FIVE_EQUATION",
            "strategy_decision": decision,
            "five_equation_telemetry": telemetry,
            "five_equation_decision_at_ms": timestamp_ms,
            "execution": "FIVE_EQUATION_" + status,
        })
        logger.info("FIVE_EQUATION_DECISION %s", telemetry)
        # Five-Equation decisions are journaled locally even when Supabase is
        # unavailable. This is an audit trail, not a requirement for entry logic.
        try:
            self.execution_ledger.record_event(
                symbol=symbol,
                event_type="FIVE_EQUATION_DECISION",
                payload=telemetry,
            )
            logger.info(
                "FIVE_EQUATION_SQLITE_DECISION_CHECKPOINT symbol=%s timestamp_ms=%s path=%s",
                symbol, timestamp_ms, self.execution_ledger.path,
            )
        except Exception as sqlite_exc:
            self.symbol_state[symbol]["five_equation_telemetry_sqlite_error"] = type(sqlite_exc).__name__
            logger.exception(
                "FIVE_EQUATION_SQLITE_DECISION_CHECKPOINT_FAILED symbol=%s error=%s",
                symbol, type(sqlite_exc).__name__,
            )
        # Five-Equation decision telemetry is retained in its SQLite journal only.

    def _momentum_cached_assessment(self, symbol: str, side: str, *, max_age_ms: int = 2500) -> dict[str, Any] | None:
        cached = self.momentum_cache.get((symbol, side))
        if not cached:
            return None
        age_ms = max(0, int((time.monotonic() - cached["received_monotonic"]) * 1000))
        if age_ms > max_age_ms:
            return None
        return {**cached["payload"], "cache_age_ms": age_ms, "cache_status": "FRESH"}

    def _schedule_momentum_refresh(self, symbol: str, side: str) -> None:
        key = (symbol, side)
        if not self.momentum_worker_url or not self.momentum_worker_token or key in self.momentum_refresh_pending:
            return
        now = time.monotonic()
        if now - self.momentum_last_refresh_monotonic.get(key, 0.0) < 1.0:
            return
        self.momentum_last_refresh_monotonic[key] = now
        self.momentum_refresh_pending.add(key)
        task = asyncio.create_task(self._refresh_momentum_assessment(symbol, side),
                                   name=f"flow-momentum-refresh-{symbol}-{side.lower()}")
        self.momentum_refresh_tasks.add(task)
        task.add_done_callback(self.momentum_refresh_tasks.discard)

    async def _refresh_momentum_assessment(self, symbol: str, side: str) -> None:
        key = (symbol, side)
        self.momentum_worker_requests += 1
        try:
            timeout = httpx.Timeout(0.65, connect=0.25, read=0.65, write=0.25, pool=0.25)
            async with httpx.AsyncClient(timeout=timeout) as client:
                response = await client.post(
                    self.momentum_worker_url + "/api/momentum-survival/assess",
                    headers={"X-Momentum-Worker-Token": self.momentum_worker_token},
                    json={"symbol": symbol, "side": side},
                )
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise ValueError("Worker response was not an object")
            self.momentum_cache[key] = {
                "payload": payload,
                "received_monotonic": time.monotonic(),
            }
            self.momentum_worker_successes += 1
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.momentum_worker_failures += 1
            state = self.symbol_state.setdefault(symbol, {"symbol": symbol})
            state["momentum_worker_last_error"] = type(exc).__name__
            logger.debug("FLOW_MOMENTUM_WORKER_REFRESH_FAILED symbol=%s side=%s error=%s",
                         symbol, side, type(exc).__name__)
        finally:
            self.momentum_refresh_pending.discard(key)

    async def _evaluate_symbol(self, symbol: str, position_row: dict | None):
        monitor = self.monitors.get(symbol)
        if not monitor:
            return
        state = self.symbol_state.setdefault(symbol, {"symbol": symbol})
        # An emergency close with an unresolved exchange outcome is a per-symbol
        # safety latch. Do not let the strategy submit another entry until the
        # next authoritative Binance position snapshot proves the symbol flat.
        if state.get("emergency_close_pending"):
            if position_row is None:
                state.update({
                    "emergency_close_pending": False,
                    "entry_blocked": False,
                    "emergency_close_status": "FLAT_CONFIRMED_BY_RECONCILIATION",
                })
            else:
                state.update({
                    "entry_blocked": True,
                    "signal": "WAITING",
                    "reason": "Emergency protection close remains unresolved; Binance position reconciliation required.",
                })
                return
        # Protection reconciliation is position-scoped and must never set a
        # global/symbol entry-admission latch. Keep the legacy field false for
        # UI compatibility; protection failures remain separately visible.
        state["entry_blocked"] = False
        try:
            data = await monitor.snapshot("demo", symbol, include_price_samples=True)
            data["_strategy_id"] = self.selected_strategy_id
        except Exception as exc:
            state.update({"feed_status": "ERROR", "signal": "WAITING", "reason": str(exc)[:140]})
            return
        feed = data.get("feed", {})
        if data.get("book_ready") is not True or feed.get("healthy") is not True:
            feed_audit = {
                "evaluated_at_ms": int(data.get("captured_at_ms") or time.time() * 1000),
                "symbol": symbol, "strategy_id": self.selected_strategy_id,
                "stage": "FEED_REJECTED", "side": None,
                "rejection_reasons": ["ORDER_BOOK_NOT_READY" if data.get("book_ready") is not True else "MARKET_FEED_UNHEALTHY"],
                "feed": {"book_ready": data.get("book_ready"), "healthy": feed.get("healthy"),
                         "status": feed.get("status"), "details": feed},
                "final_admission": "BLOCKED_BY_MARKET_DATA",
            }
            try:
                await asyncio.to_thread(record_flow_entry_audit, feed_audit)
            except Exception as audit_exc:
                logger.warning("FLOW_ENTRY_AUDIT_WRITE_FAILED symbol=%s error=%s",
                               symbol, type(audit_exc).__name__)
            logger.info("FLOW_ENTRY_AUDIT %s", json.dumps(feed_audit, separators=(",", ":"), default=str))
            state.update({"feed_status": "SYNCING", "signal": "WAITING",
                          "reason": "Entry scanning paused: waiting for synchronized, fresh Demo order book"})
            if position_row is not None:
                mark = float(position_row.get("markPrice") or 0)
                if mark > 0:
                    safe_data = {"price": mark, "mid_price": mark,
                        "captured_at_ms": int(time.time() * 1000),
                        "trade_flow_15s": {"aggressive_buy_usdt": 0, "aggressive_sell_usdt": 0},
                        "depth": {"10": {"imbalance_pct": 0}}}
                    await self._manage_open_position(symbol, position_row, safe_data, state)
                    state["entry_feed_degraded"] = True
                else:
                    state.update({"exit_status": "DEGRADED_NO_FRESH_MARK_PRICE",
                                  "exit_error": "Order book unhealthy and Binance mark price unavailable"})
            return
        flow = data.get("trade_flow_15s", {})
        depth = data.get("depth", {}).get("10", {})
        buy = float(flow.get("aggressive_buy_usdt", 0) or 0)
        sell = float(flow.get("aggressive_sell_usdt", 0) or 0)
        gross = buy + sell
        delta_share = (buy - sell) / gross if gross > 0 else 0.0
        imbalance = float(depth.get("imbalance_pct", 0) or 0) / 100.0
        spread_bps = float(data.get("spread_bps") or 0)
        trade_count = int(flow.get("trade_count") or 0)
        side = None
        reason = "No aligned order-flow opportunity"
        # V1 transparent baseline: aggressive executed flow and near-touch
        # resting depth must agree. These are signal rules, not hidden risk layers.
        if trade_count >= 8 and gross > 0 and delta_share >= 0.30 and imbalance >= 0.08 and spread_bps <= 12:
            side, reason = "BUY", "Aggressive BUY flow and bid-side depth aligned"
        elif trade_count >= 8 and gross > 0 and delta_share <= -0.30 and imbalance <= -0.08 and spread_bps <= 12:
            side, reason = "SELL", "Aggressive SELL flow and ask-side depth aligned"
        strategy_decision = None
        if self.selected_strategy_id == "FIVE_EQUATION":
            try:
                # Five-Equation originates its own direction from its OFI feature
                # rather than borrowing the Independent Flow threshold signal.
                equation_snapshot = self.five_equation_features.build(data)
                equation_ofi = float(equation_snapshot.get("ofi") or 0.0)
                side = "BUY" if equation_ofi > 0 else "SELL" if equation_ofi < 0 else None
                if not side:
                    decision_payload = {
                        "action": "WAIT", "reason": "NO_DIRECTIONAL_OFI",
                        "symbol": symbol, "model_evidence": {
                            "ofi_price_impact": equation_snapshot,
                            "diagnostics": {"direction_source": "FIVE_EQUATION_OFI",
                                            "failed_equations": ["ofi_price_impact"],
                                            "queue_direction_source": equation_snapshot.get("queue_direction_source"),
                                            "upstream_proposed_side_ignored": True}}}
                    await self._record_five_equation_decision(
                        symbol, decision_payload, side=None,
                        timestamp_ms=int(data.get("captured_at_ms") or time.time() * 1000), status="WAIT")
                    state.update({"feed_status": "CONNECTED", "signal": "WAITING",
                                  "reason": "FIVE_EQUATION_WAIT: NO_DIRECTIONAL_OFI"})
                    return
                strategy_decision = self.five_equation_engine.evaluate(equation_snapshot)
                decision_payload = strategy_decision.to_dict()
                await self._record_five_equation_decision(
                    symbol, decision_payload, side=side,
                    timestamp_ms=int(data.get("captured_at_ms") or time.time() * 1000),
                    status="ENTER" if strategy_decision.action == "ENTER" else "WAIT")
                if strategy_decision.action != "ENTER":
                    reason = "FIVE_EQUATION_WAIT: " + strategy_decision.reason
                    state.update({"feed_status": "CONNECTED", "signal": side, "reason": reason})
                    return
                data["_five_equation_decision"] = decision_payload
                reason = "Five-Equation independently generated and confirmed " + side
            except (ValueError, TypeError, KeyError) as exc:
                error_payload = {"action": "WAIT", "reason": "FEATURE_ERROR: " + str(exc)[:120],
                                 "symbol": symbol, "model_evidence": {"diagnostics": {
                                     "direction_source": "FIVE_EQUATION_OFI",
                                     "failed_equations": ["feature_builder"]}}}
                await self._record_five_equation_decision(
                    symbol, error_payload, side=None,
                    timestamp_ms=int(data.get("captured_at_ms") or time.time() * 1000), status="WAIT")
                state.update({"signal": "WAITING", "reason": "FIVE_EQUATION_FEATURE_ERROR: " + str(exc)[:120]})
                return
        flow_entry_quality = None
        flow_entry_quality_blocked = False
        flow_five_second_quality_enabled = flow_five_second_quality_gate_enabled()
        if self.selected_strategy_id == "INDEPENDENT_FLOW":
            if flow_five_second_quality_enabled:
                price_samples = data.get("price_samples_250ms") or []
                data["_price_sample_count"] = len(price_samples)
                evaluation_ms = int(data.get("captured_at_ms") or time.time() * 1000)
                # Evaluate both directional hypotheses concurrently from the same
                # immutable market snapshot. Baseline admission selects the matching
                # side only after both independent quality paths have completed.
                buy_task = asyncio.to_thread(
                    self.entry_quality_predictor.evaluate, price_samples, "BUY",
                    spread_bps=spread_bps, taker_fee_rate=self.flow_taker_fee_rate,
                    now_ms=evaluation_ms, current_price_observed_at_ms=evaluation_ms,
                )
                sell_task = asyncio.to_thread(
                    self.entry_quality_predictor.evaluate, price_samples, "SELL",
                    spread_bps=spread_bps, taker_fee_rate=self.flow_taker_fee_rate,
                    now_ms=evaluation_ms, current_price_observed_at_ms=evaluation_ms,
                )
                buy_quality, sell_quality = await asyncio.gather(buy_task, sell_task)
                data["_flow_entry_quality_candidates"] = {"BUY": buy_quality, "SELL": sell_quality}
                if side in {"BUY", "SELL"}:
                    flow_entry_quality = buy_quality if side == "BUY" else sell_quality
                    data["_flow_entry_quality"] = flow_entry_quality
                    flow_entry_quality_blocked = flow_entry_quality.get("eligible") is not True
                    if flow_entry_quality_blocked:
                        failed = ", ".join(flow_entry_quality.get("rejection_reasons") or ["QUALITY_DATA_UNAVAILABLE"])
                        reason = "Flow entry quality rejected: " + failed
            else:
                # Temporary Demo lifecycle-test bypass. This disables only the
                # five-second statistical quality admission gate. Baseline order
                # flow alignment, feed health, risk limits, isolated margin,
                # pre-entry SL/TP verification and all fail-closed protection
                # controls remain mandatory.
                data["_flow_entry_quality_gate_mode"] = "TEMPORARILY_DISABLED_FOR_DEMO_LIFECYCLE_TEST"
                flow_entry_quality = {
                    "model": "FLOW_ENTRY_QUALITY_V1",
                    "eligible": True,
                    "status": "BYPASSED",
                    "rejection_reasons": [],
                    "bypass_reason": "FLOW_FIVE_SECOND_QUALITY_GATE_DISABLED_FOR_DEMO_TEST",
                }
            # Keep the full 5-minute tape out of execution payloads and logs;
            # only frozen model outputs and sample count travel downstream.
            data.pop("price_samples_250ms", None)
        # Diagnostic-only telemetry: capture baseline signal distance and every quality gate.
        # This write is deliberately isolated from all admission/execution decisions.
        audit_reasons = []
        if trade_count < 8: audit_reasons.append("BASELINE_TRADE_COUNT_BELOW_8")
        if gross <= 0: audit_reasons.append("BASELINE_GROSS_FLOW_NOT_POSITIVE")
        if delta_share < 0.30 and delta_share > -0.30: audit_reasons.append("BASELINE_DELTA_SHARE_BELOW_ABSOLUTE_30_PERCENT")
        if imbalance < 0.08 and imbalance > -0.08: audit_reasons.append("BASELINE_DEPTH_IMBALANCE_BELOW_ABSOLUTE_8_PERCENT")
        if spread_bps > 12: audit_reasons.append("BASELINE_SPREAD_ABOVE_12_BPS")
        if side is None and not audit_reasons: audit_reasons.append("BASELINE_ALIGNMENT_NOT_MET")
        if flow_entry_quality:
            audit_reasons.extend(flow_entry_quality.get("rejection_reasons") or [])
        audit_payload = {
            "evaluated_at_ms": int(data.get("captured_at_ms") or time.time() * 1000),
            "symbol": symbol, "strategy_id": self.selected_strategy_id,
            "stage": ("QUALITY_GATE_BLOCKED" if flow_entry_quality_blocked else
                      "QUALITY_GATE_BYPASSED_FOR_DEMO_TEST" if (
                          self.selected_strategy_id == "INDEPENDENT_FLOW" and
                          not flow_five_second_quality_enabled and side in {"BUY", "SELL"}
                      ) else
                      "QUALITY_GATE_PASSED" if flow_entry_quality else
                      "BASELINE_REJECTED" if side is None else "BASELINE_CANDIDATE"),
            "quality_gate_enabled": flow_five_second_quality_enabled,
            "quality_gate_mode": ("FIVE_SECOND_QUALITY_ENABLED" if flow_five_second_quality_enabled
                                  else "DEMO_TEST_BYPASS"),
            "side": side, "reason": reason, "rejection_reasons": audit_reasons,
            "feed": {"book_ready": data.get("book_ready"), "healthy": feed.get("healthy"),
                     "status": feed.get("status"), "captured_at_ms": data.get("captured_at_ms")},
            "baseline": {
                "trade_count": trade_count, "minimum_trade_count": 8,
                "gross_flow_usdt": gross, "delta_share": delta_share,
                "delta_share_buy_threshold": 0.30, "delta_share_sell_threshold": -0.30,
                "depth_imbalance": imbalance, "imbalance_buy_threshold": 0.08,
                "imbalance_sell_threshold": -0.08, "spread_bps": spread_bps,
                "maximum_spread_bps": 12.0,
                "distance_to_buy_delta_threshold": round(delta_share - 0.30, 8),
                "distance_to_sell_delta_threshold": round(delta_share + 0.30, 8),
                "distance_to_buy_imbalance_threshold": round(imbalance - 0.08, 8),
                "distance_to_sell_imbalance_threshold": round(imbalance + 0.08, 8),
                "distance_to_spread_limit_bps": round(12.0 - spread_bps, 8),
            },
            "quality_gates": flow_entry_quality,
            "final_admission": "BLOCKED" if flow_entry_quality_blocked else
                               "PASS" if flow_entry_quality else "NO_DIRECTIONAL_CANDIDATE",
        }
        try:
            await asyncio.to_thread(record_flow_entry_audit, audit_payload)
        except Exception as audit_exc:
            logger.warning("FLOW_ENTRY_AUDIT_WRITE_FAILED symbol=%s error=%s",
                           symbol, type(audit_exc).__name__)
        logger.info("FLOW_ENTRY_AUDIT %s", json.dumps(audit_payload, separators=(",", ":"), default=str))
        state.update({
            "feed_status": "CONNECTED", "signal": side or "WAITING", "reason": reason,
            "strategy_id": self.selected_strategy_id,
            "strategy_decision": strategy_decision.to_dict() if strategy_decision else None,
            "price": data.get("price"), "delta_usdt": flow.get("delta_usdt"),
            "delta_share_pct": round(delta_share * 100, 2),
            "top10_imbalance_pct": depth.get("imbalance_pct"),
            "spread_bps": data.get("spread_bps"), "trade_count": trade_count,
            "absorption": data.get("absorption_watch"), "cvd": data.get("cvd_quantity"),
            "liquidity_wall_changes": data.get("liquidity_wall_changes", [])[:4],
            "last_update_ms": data.get("captured_at_ms"),
            "flow_entry_quality": flow_entry_quality,
            "entry_quality_status": (
                "BLOCKED" if flow_entry_quality_blocked else
                "PASS" if flow_entry_quality and flow_entry_quality.get("eligible") is True else
                "NOT_EVALUATED"
            ),
        })
        # Persist only actionable directional decisions. HOLD/REJECT and other
        # non-entry outcomes are intentionally omitted to keep the audit useful.
        # This audit is diagnostic-only and never participates in execution gates.
        if side not in {"BUY", "SELL"}:
            return
        decision_id = uuid.uuid4().hex
        decision_snapshot = {
            "decision_id": decision_id,
            "evaluated_at_ms": int(data.get("captured_at_ms") or time.time() * 1000),
            "symbol": symbol,
            "decision": side or "HOLD",
            "side": side,
            "score": round(delta_share * 100, 4),
            "strategy_id": self.selected_strategy_id,
            "reasons": [reason],
            "layers": {
                "aggressive_trade_flow": {
                    "status": "AVAILABLE" if trade_count > 0 else "UNAVAILABLE",
                    "score": round(delta_share * 100, 4),
                    "data": {"buy_usdt": buy, "sell_usdt": sell, "gross_usdt": gross,
                             "trade_count": trade_count, "delta_share": delta_share},
                },
                "order_book_depth": {
                    "status": "AVAILABLE" if depth else "UNAVAILABLE",
                    "score": round(imbalance * 100, 4),
                    "data": depth,
                },
                "spread": {
                    "status": "AVAILABLE",
                    "score": spread_bps,
                    "data": {"spread_bps": spread_bps},
                },
                **({"five_equation": {"status": "EVALUATED", "data": strategy_decision.to_dict()}}
                   if strategy_decision else {}),
                **_flow_quality_decision_layers(flow_entry_quality),
            },
            "flow_entry_quality": flow_entry_quality,
            "input_snapshot": {
                "price": data.get("price"), "trade_flow_15s": flow,
                "depth": depth, "spread_bps": spread_bps,
                "price_sample_count": data.get("_price_sample_count", 0),
                "price_sample_interval_ms": data.get("price_sample_interval_ms"),
                "strategy_id": self.selected_strategy_id,
            },
            "demo_execution": {
                "status": "BLOCKED_BY_FLOW_ENTRY_QUALITY" if flow_entry_quality_blocked else "PENDING" if side else "NOT_ATTEMPTED",
                "reason": reason if flow_entry_quality_blocked else "Awaiting entry outcome" if side else reason,
            },
        }
        try:
            await asyncio.to_thread(record_decision, decision_snapshot)
            data["_decision_id"] = decision_id
        except Exception as audit_exc:
            logger.warning("FLOW_DECISION_AUDIT_WRITE_FAILED symbol=%s error=%s",
                           symbol, type(audit_exc).__name__)
        if side and not flow_entry_quality_blocked:
            self._schedule_momentum_refresh(symbol, side)
            cached_assessment = self._momentum_cached_assessment(symbol, side)
            state.update({
                "momentum_worker_connected": bool(self.momentum_worker_url and self.momentum_worker_token),
                "momentum_worker_gate_enabled": self.momentum_gate_enabled,
                "momentum_survival_assessment": cached_assessment,
                "momentum_survival_cache_state": "FRESH" if cached_assessment else (
                    "REFRESH_PENDING" if (symbol, side) in self.momentum_refresh_pending else "UNAVAILABLE_OR_STALE"),
            })
        if self.shadow_only:
            state.update({"execution": "SHADOW_ONLY_NOT_SUBMITTED", "order_submission_enabled": False,
                          "shadow_observed_at_ms": int(time.time() * 1000)})
            return
        opportunity_id = None
        if side:
            bucket = int(time.time())
            opportunity_id = f"{symbol}:{side}:{bucket}"
            opportunity_key = f"{symbol}:{side}"
            if self._last_identified_bucket.get(opportunity_key) != bucket:
                # Opportunity identification is process-local; no Supabase write.
                self._last_identified_bucket[opportunity_key] = bucket
        if position_row is not None:
            await self._manage_open_position(symbol, position_row, data, state)
            if side:
                reason = "POSITION_ALREADY_OPEN"
                await self._record_opportunity_outcome(
                    event_id=opportunity_id, event_type="SKIPPED", symbol=symbol,
                    side=side, reason=reason,
                    metadata={"spread_bps": spread_bps, "delta_share_pct": round(delta_share * 100, 2)})
                state.update({"signal": side, "execution": reason,
                              "reason": "Signal identified, but this pair already has an open position."})
            return
        if not side:
            return
        if state.get("execution") in {"PAIR_ACK_UNCERTAIN", "PAIR_RECONCILIATION_REQUIRED"}:
            state.update({
                "pair_status": state.get("pair_status") or "RECONCILIATION_REQUIRED",
                "reason": "New entries for this symbol are blocked until the prior paired order is reconciled.",
            })
            return
        if symbol in self._inflight_symbols:
            await self._record_opportunity_outcome(
                event_id=opportunity_id, event_type="SKIPPED", symbol=symbol,
                side=side, reason="ORDER_SUBMISSION_IN_PROGRESS")
            state.update({"execution": "ORDER_SUBMISSION_IN_PROGRESS"})
            return
        # A short per-symbol duplicate window protects against a repeated market
        # signal being submitted twice while Binance's position endpoint catches up.
        if int(time.time() * 1000) - self.last_execution_ms.get(symbol, 0) < 1000:
            await self._record_opportunity_outcome(
                event_id=opportunity_id, event_type="SKIPPED", symbol=symbol,
                side=side, reason="DUPLICATE_SUBMISSION_COOLDOWN")
            state.update({"execution": "DUPLICATE_SUBMISSION_COOLDOWN"})
            return
        if flow_entry_quality_blocked:
            decision_id = str(data.get("_decision_id") or "")
            if decision_id:
                try:
                    await asyncio.to_thread(
                        update_decision_execution, decision_id,
                        {"status": "BLOCKED_BY_FLOW_ENTRY_QUALITY",
                         "reason": reason,
                         "flow_entry_quality": flow_entry_quality},
                    )
                except Exception as audit_exc:
                    logger.warning("FLOW_DECISION_QUALITY_BLOCK_UPDATE_FAILED symbol=%s error=%s",
                                   symbol, type(audit_exc).__name__)
            state.update({
                "signal": "WAITING",
                "execution": "ENTRY_QUALITY_REJECTED",
                "entry_quality_status": "BLOCKED",
                "reason": reason,
            })
            return
        self._inflight_symbols.add(symbol)
        # Mark the attempt before the network call. If the response times out
        # after Binance accepted the order, do not immediately submit a duplicate.
        self.last_execution_ms[symbol] = int(time.time() * 1000)
        try:
            await self._submit_entry(symbol, side, data, opportunity_id=opportunity_id)
        except Exception as exc:
            reason = str(exc)[:180]
            if state.get("execution") == "FILLED":
                # Binance has confirmed the fill. A later database write failure
                # must never relabel a real fill as a rejected order.
                state.update({"execution_persistence_error": reason})
                try:
                    await self._record_opportunity_outcome(
                        event_id=opportunity_id, event_type="EXECUTED", symbol=symbol,
                        side=side, reason="BINANCE_DEMO_FILL_CONFIRMED",
                        order_id=str(state.get("order_id") or ""),
                        metadata={"persistence_retry_error": reason})
                except Exception:
                    logger.exception("Could not persist confirmed Flow fill outcome symbol=%s side=%s", symbol, side)
                logger.exception("Flow fill confirmed but persistence needs reconciliation symbol=%s", symbol)
            elif state.get("execution") in {"PAIR_ACK_UNCERTAIN", "PAIR_RECONCILIATION_REQUIRED"}:
                # The exchange may have accepted the entry while its response was
                # lost. Keep the staged closePosition stop and do not label this
                # as rejected or submit another entry; reconciliation must resolve it.
                state.update({"pair_status": "ENTRY_ACK_UNCERTAIN_PROTECTION_RETAINED",
                              "execution_reason": reason})
                logger.error("Independent Flow paired entry remains acknowledgement-uncertain symbol=%s side=%s", symbol, side)
            else:
                try:
                    await self._record_opportunity_outcome(
                        event_id=opportunity_id, event_type="REJECTED", symbol=symbol,
                        side=side, reason=reason,
                        metadata={"error_type": type(exc).__name__})
                except Exception:
                    logger.exception("Could not persist Flow opportunity rejection symbol=%s side=%s", symbol, side)
                state.update({"execution": "REJECTED", "execution_reason": reason})
                logger.warning("Independent Flow Demo order rejected symbol=%s side=%s reason=%s", symbol, side, reason)
        finally:
            self._inflight_symbols.discard(symbol)

    async def _submit_entry(self, symbol: str, side: str, data: dict[str, Any], *, opportunity_id: str):
        """Submit a linked reduce-only protection+entry pair with compensating cleanup.

        Binance does not provide an atomic multi-order transaction. Stage exact-
        quantity reduce-only conditional legs while flat, verify both on the
        exchange, then submit the entry. Reduce-only prevents reverse exposure.
        After fill, independently verify that both staged legs remain active and
        match the authoritative filled quantity; otherwise emergency-close.
        """
        client = self.client
        entry_strategy_id = str(data.get("_strategy_id") or self.selected_strategy_id)
        if self.pre_entry_protection_probe_only and symbol in self._pre_entry_probed_symbols:
            self.symbol_state[symbol].update({
                "execution": "PROTECTION_COMPATIBILITY_PROBE_COMPLETE",
                "pair_status": "ENTRY_DISABLED_PROBE_ONLY",
                "protection_status": "PROBE_COMPLETE_ENTRY_DISABLED",
                "entry_blocked": True,
                "reason": "One compatibility probe has already run for this symbol; probe-only mode never submits entries.",
            })
            raise BinanceDemoError("Protection compatibility probe already completed for this symbol; entry remains disabled.")
        self.symbol_state.setdefault(symbol, {}).update({
            "execution": "PAIR_PREPARING",
            "pair_status": "PREPARING_PROTECTIVE_LEG",
            "protection_status": "PENDING",
            "protective_stop_verified": False,
        })
        if self.no_protective_stops_test:
            raise BinanceDemoError("Paired execution requires exchange protective stops; stop bypass mode blocks entries.")
        if entry_strategy_id == "INDEPENDENT_FLOW" and not getattr(self.percentage_bracket_executor, "enabled", True):
            raise BinanceDemoError("Independent Flow entry blocked: mandatory exchange SL and TP protection is disabled.")
        notional = self.margin_usdt * self.leverage
        # These pre-entry reads are independent. Run them concurrently to
        # remove avoidable serial REST latency without weakening any checks.
        account, bracket, filters = await asyncio.gather(
            client.get_account(),
            client.get_leverage_bracket_for_notional(symbol=symbol, notional=notional),
            self.order_service.get_symbol_filters(symbol),
        )
        available = float(account.get("availableBalance", 0) or 0)
        if not math.isfinite(available) or available < self.margin_usdt:
            raise BinanceDemoError(f"Insufficient available Demo margin: need {self.margin_usdt:.4f} USDT, available {available:.4f} USDT.")
        if self.leverage > int(bracket.get("max_leverage", 0)):
            raise BinanceDemoError(f"Requested {self.leverage}x exceeds Binance bracket maximum {bracket.get('max_leverage')}x.")
        price = float(data.get("best_ask" if side == "BUY" else "best_bid") or 0)
        step = Decimal(str(filters.get("quantity_step", 0)))
        if price <= 0 or step <= 0:
            raise BinanceDemoError("Valid price or market quantity step is unavailable.")
        raw_qty = Decimal(str(notional)) / Decimal(str(price))
        quantity = (raw_qty / step).to_integral_value(rounding=ROUND_DOWN) * step
        if quantity <= 0 or quantity < Decimal(str(filters.get("min_quantity", 0))):
            raise BinanceDemoError("Order quantity is below Binance Demo market minimum.")
        rounded_notional = quantity * Decimal(str(price))
        if rounded_notional < Decimal(str(filters.get("min_notional", 0))):
            raise BinanceDemoError("Order notional is below Binance Demo market minimum.")
        now_ms = int(time.time() * 1000)
        entry_client_id = f"flowv1{symbol[:8]}{now_ms % 1000000000}"
        staged_state = MomentumExitState(
            symbol=symbol, side=side, entry_price=price, quantity=float(quantity),
            peak_price=price, trough_price=price, created_at_ms=now_ms,
            strategy_id=entry_strategy_id,
        )
        staged_state.samples.append((now_ms, price))
        tick = Decimal(str(filters.get("price_tick", 0)))
        if tick <= 0:
            raise BinanceDemoError("Valid Binance price tick is unavailable for paired protection.")
        flow = data.get("trade_flow_15s", {})
        depth = data.get("depth", {}).get("10", {})
        five_decision = data.get("_five_equation_decision")
        bracket = None
        cost_inputs = None
        funding_events = 0.0
        slippage_bps_per_side = 0.0
        ensure_isolated = getattr(client, "ensure_isolated_margin", None)
        if not callable(ensure_isolated):
            raise BinanceDemoError("Isolated-margin verification is unavailable; Flow entry blocked.")
        await ensure_isolated(symbol=symbol)
        await client.set_leverage(symbol=symbol, leverage=self.leverage)

        # Both quantity+reduceOnly conditional legs must be live on Binance BEFORE
        # the market entry is submitted. A local preflight is not confirmation.
        if isinstance(five_decision, dict):
            reference = float(five_decision.get("reference_price") or 0)
            projected_target = float(five_decision.get("take_profit_price") or 0)
            projected_stop = float(five_decision.get("stop_loss_price") or 0)
            if min(reference, projected_target, projected_stop) <= 0:
                raise BinanceDemoError("Five-Equation returned an incomplete TP/SL plan; entry refused.")
            tp_bps = abs(projected_target-reference)/reference*10000.0
            sl_bps = abs(reference-projected_stop)/reference*10000.0
            if tp_bps <= 0 or sl_bps <= 0 or not math.isfinite(tp_bps+sl_bps):
                raise BinanceDemoError("Five-Equation returned invalid TP/SL distances; entry refused.")
            target_raw = price*(1+tp_bps/10000 if side=="BUY" else 1-tp_bps/10000)
            stop_raw = price*(1-sl_bps/10000 if side=="BUY" else 1+sl_bps/10000)
            target_trigger = float((Decimal(str(target_raw))/tick).to_integral_value(rounding=ROUND_UP if side=="BUY" else ROUND_DOWN)*tick)
            stop_trigger = float((Decimal(str(stop_raw))/tick).to_integral_value(rounding=ROUND_DOWN if side=="BUY" else ROUND_UP)*tick)
            five_decision["take_profit_price"], five_decision["stop_loss_price"] = target_trigger, stop_trigger
            five_decision["execution_tp_source"] = five_decision["execution_sl_source"] = "FIVE_EQUATION_MODEL"
            data["_five_equation_decision"] = five_decision
        else:
            stop_pct = float(getattr(self.percentage_bracket_executor, "stop_loss_pct", 0.25))
            target_pct = float(getattr(self.percentage_bracket_executor, "take_profit_pct", 0.5))
            if not (math.isfinite(stop_pct) and math.isfinite(target_pct) and stop_pct>0 and target_pct>0):
                raise BinanceDemoError("Mandatory SL/TP percentages are invalid; entry refused.")
            stop_trigger = price*(1-stop_pct/100 if side=="BUY" else 1+stop_pct/100)
            target_trigger = price*(1+target_pct/100 if side=="BUY" else 1-target_pct/100)
            stop_trigger = float((Decimal(str(stop_trigger))/tick).to_integral_value(rounding=ROUND_DOWN if side=="BUY" else ROUND_UP)*tick)
            target_trigger = float((Decimal(str(target_trigger))/tick).to_integral_value(rounding=ROUND_UP if side=="BUY" else ROUND_DOWN)*tick)

        close_side = "SELL" if side == "BUY" else "BUY"
        position_side = "LONG" if side == "BUY" else "SHORT"
        stop_client_id = f"flowxsl{symbol[:8]}{now_ms % 1000000000}"
        take_profit_client_id = f"flowxtp{symbol[:8]}{now_ms % 1000000000}"
        normalizer = getattr(client, "normalize_protective_trigger", None)
        stop_text = await normalizer(symbol=symbol, side=close_side, order_type="STOP_MARKET", stop_price=stop_trigger) if callable(normalizer) else str(stop_trigger)
        tp_text = await normalizer(symbol=symbol, side=close_side, order_type="TAKE_PROFIT_MARKET", stop_price=target_trigger) if callable(normalizer) else str(target_trigger)
        stop_trigger, target_trigger = float(stop_text), float(tp_text)
        validator = getattr(client, "validate_protective_order_params", None)
        if callable(validator):
            validator(symbol=symbol, side=close_side, position_side=position_side, order_type="STOP_MARKET", entry_price=price, stop_price=stop_trigger, client_order_id=stop_client_id)
            validator(symbol=symbol, side=close_side, position_side=position_side, order_type="TAKE_PROFIT_MARKET", entry_price=price, stop_price=target_trigger, client_order_id=take_profit_client_id)

        if self.pre_entry_protection_probe_only:
            # This mode tests only whether Binance accepts quantity+reduceOnly
            # conditional Algo orders while flat. It deliberately never enters.
            self._pre_entry_probed_symbols.add(symbol)
            probe_sl_id = f"flowpsl{symbol[:8]}{now_ms % 1000000000}"
            probe_tp_id = f"flowptp{symbol[:8]}{now_ms % 1000000000}"

            async def submit_probe(kind, trigger, client_id):
                return await client.place_pre_entry_protection_probe_order(
                    symbol=symbol, side=close_side, order_type=kind,
                    entry_price=price, stop_price=trigger, quantity=float(quantity),
                    client_algo_id=client_id,
                )

            outcomes = await asyncio.gather(
                submit_probe("STOP_MARKET", stop_trigger, probe_sl_id),
                submit_probe("TAKE_PROFIT_MARKET", target_trigger, probe_tp_id),
                return_exceptions=True,
            )
            cancel_errors = []
            for client_id in (probe_sl_id, probe_tp_id):
                try:
                    await client.cancel_algo_order(symbol=symbol, client_algo_id=client_id)
                except Exception as exc:
                    cancel_errors.append(f"{client_id}:{type(exc).__name__}:{str(exc)[:100]}")
            cleanup_errors = []
            try:
                live = await client.get_open_algo_orders(symbol=symbol)
                remaining = [
                    row for row in live
                    if str(row.get("clientOrderId") or row.get("clientAlgoId") or "") in {probe_sl_id, probe_tp_id}
                ]
                if remaining:
                    cleanup_errors.extend(f"still_open:{row.get('clientOrderId') or row.get('clientAlgoId')}" for row in remaining)
            except Exception as exc:
                remaining = ["UNKNOWN"]
                cleanup_errors.append(f"openAlgoOrders:{type(exc).__name__}:{str(exc)[:100]}")
            accepted = [not isinstance(item, Exception) for item in outcomes]
            errors = [
                f"{kind}:{type(item).__name__}:{str(item)[:180]}"
                for kind, item in zip(("SL", "TP"), outcomes)
                if isinstance(item, Exception)
            ]
            clean = not remaining and not cleanup_errors
            passed = all(accepted) and clean
            self.symbol_state[symbol].update({
                "execution": "PROTECTION_COMPATIBILITY_PROBE_PASSED" if passed else "PROTECTION_COMPATIBILITY_PROBE_FAILED",
                "pair_status": "PROBE_ORDERS_ACCEPTED_AND_CANCELLED" if passed else "PROBE_REJECTED_OR_CLEANUP_UNCERTAIN",
                "protection_status": "PROBE_COMPLETE_ENTRY_DISABLED",
                "protective_stop_verified": False,
                "take_profit_verified": False,
                "entry_blocked": True,
                "protection_probe_sl_accepted": accepted[0],
                "protection_probe_tp_accepted": accepted[1],
                "protection_probe_cleanup_verified": clean,
                "protection_probe_errors": errors + cleanup_errors,
                "reason": (
                    "Both reduce-only pre-entry Algo legs were accepted, verified and cancelled. "
                    "This was a compatibility probe only; no entry was submitted."
                    if passed else
                    "Pre-entry reduce-only Algo compatibility or cleanup failed. No entry was submitted."
                ),
            })
            logger.warning(
                "FLOW_PRE_ENTRY_PROTECTION_PROBE_RESULT symbol=%s sl_accepted=%s tp_accepted=%s cleanup_verified=%s passed=%s errors=%s",
                symbol, accepted[0], accepted[1], clean, passed, errors + cleanup_errors,
            )
            raise BinanceDemoError(
                "Protection compatibility probe completed; entry intentionally disabled. "
                + ("Both legs accepted and cleanup verified." if passed else "At least one leg was rejected or cleanup is uncertain.")
            )

        async def stage_leg(kind, trigger, client_id):
            # Use the exact quantity+reduceOnly contract already validated by
            # the manual Demo compatibility probe. closePosition=true is rejected
            # by Binance while flat (-4509), so it cannot protect a staged entry.
            ack = await client.place_pre_entry_protection_probe_order(
                symbol=symbol, side=close_side, order_type=kind,
                entry_price=price, stop_price=trigger, quantity=float(quantity),
                client_algo_id=client_id,
            )
            verified = await client.verify_protective_algo_order(
                symbol=symbol, algo_id=ack.get("orderId") or ack.get("algoId"),
                client_algo_id=client_id, expected_side=close_side,
                expected_type=kind, expected_trigger=trigger,
                expected_reduce_only=True, expected_quantity=float(quantity),
            )
            return {"order_id": str(verified.get("orderId") or ack.get("orderId") or ack.get("algoId") or ""),
                    "client_algo_id": client_id, "trigger": trigger}

        legs = await asyncio.gather(
            stage_leg("STOP_MARKET", stop_trigger, stop_client_id),
            stage_leg("TAKE_PROFIT_MARKET", target_trigger, take_profit_client_id),
            return_exceptions=True,
        )
        if any(isinstance(x, Exception) for x in legs):
            cleanup_errors = []
            for client_id in (stop_client_id, take_profit_client_id):
                try:
                    await client.cancel_algo_order(symbol=symbol, client_algo_id=client_id)
                except Exception as cancel_error:
                    cleanup_errors.append(f"{client_id}:{type(cancel_error).__name__}")
            try:
                open_algos = await client.get_open_algo_orders(symbol=symbol)
                remaining = [x for x in open_algos if str(x.get("clientOrderId") or "") in {stop_client_id,take_profit_client_id}]
            except Exception as reconcile_error:
                remaining = ["UNKNOWN"]
                cleanup_errors.append(f"reconcile:{type(reconcile_error).__name__}")
            self.symbol_state[symbol].update({"execution":"ENTRY_REJECTED_PROTECTION_STAGE_FAILED","pair_status":"PRE_ENTRY_SLTP_FAILED","protection_status":"PROTECTION_INCOMPLETE","protective_stop_verified":False,"take_profit_verified":False,"entry_blocked":bool(remaining or cleanup_errors),"reason":"Both SL and TP must verify before entry; staged leg failure. "+("Cleanup unresolved." if remaining or cleanup_errors else "Staged orders cancelled and verified absent.")})
            raise BinanceDemoError("Entry rejected: Binance did not verify both pre-entry SL and TP orders.")
        sl_leg, tp_leg = legs
        staged_state.protective_trigger, staged_state.take_profit_trigger = stop_trigger, target_trigger
        staged_state.pending_client_algo_id, staged_state.pending_take_profit_client_algo_id = stop_client_id, take_profit_client_id
        staged_state.protection_status = "PRE_ENTRY_BOTH_LEGS_VERIFIED"
        await self.percentage_bracket_executor.register_preverified_pair(
            symbol=symbol, side=side, pair_id=entry_client_id,
            sl_leg=sl_leg, tp_leg=tp_leg,
            stop_trigger=stop_trigger, target_trigger=target_trigger,
        )
        self.symbol_state[symbol].update({
            "pair_status":"PRE_ENTRY_SLTP_BOTH_VERIFIED",
            "protection_status":"PRE_ENTRY_BOTH_LEGS_VERIFIED",
            "protective_stop_verified":True,"take_profit_verified":True,
            "calculated_tp_distance_pct":round(abs(target_trigger-price)/price*100,6),
            "calculated_sl_distance_pct":round(abs(stop_trigger-price)/price*100,6),
            "strategy_decision":five_decision,
            "take_profit_source":"FIVE_EQUATION_MODEL" if isinstance(five_decision,dict) else "INDEPENDENT_PERCENTAGE_EXECUTOR",
            "stop_loss_source":"FIVE_EQUATION_MODEL" if isinstance(five_decision,dict) else "INDEPENDENT_PERCENTAGE_EXECUTOR",
            "five_equation_evidence":five_decision.get("model_evidence") if isinstance(five_decision,dict) else None,
            "price_awareness_cost_inputs":None,
        })

        entry_submission_started_ns = time.perf_counter_ns()
        try:
            response = await client.place_market_order(
                symbol=symbol, side=side, quantity=float(quantity),
                client_order_id=entry_client_id,
            )
        except Exception as entry_error:
            # POST acknowledgement can be lost after Binance accepted the entry.
            # Query the exact client ID before deciding whether to cancel the stop.
            try:
                response = await client.get_order(symbol=symbol, client_order_id=entry_client_id)
            except Exception as lookup_error:
                self.symbol_state[symbol].update({
                    "execution": "PAIR_ACK_UNCERTAIN",
                    "pair_status": "ENTRY_ACK_UNCERTAIN_AWAITING_BINANCE_RECONCILIATION",
                    "protection_status": "PROTECTION_INCOMPLETE",
                    "protective_stop_verified": False,
                    "take_profit_verified": False,
                    "entry_blocked": True,
                    "entry_client_order_id": entry_client_id,
                    "pair_error": f"{type(entry_error).__name__}: {str(entry_error)[:120]} | lookup: {type(lookup_error).__name__}: {str(lookup_error)[:120]}",
                })
                self.exit_states[symbol] = staged_state
                logger.error("FLOW_PAIRED_ENTRY_ACK_UNCERTAIN symbol=%s entry_client_id=%s; no protection submitted until Binance confirms fill", symbol, entry_client_id)
                raise BinanceDemoError("Entry acknowledgement is uncertain; no SL/TP was submitted. Binance position reconciliation is required before further entries.") from entry_error

        entry_status = str(response.get("status", "")).upper()
        if entry_status not in {"FILLED", "PARTIALLY_FILLED"}:
            # Both protections were staged before entry. Remove them only after
            # Binance definitively confirms that the entry did not fill.
            cleanup_errors = []
            for client_id in (stop_client_id, take_profit_client_id):
                try:
                    await client.cancel_algo_order(symbol=symbol, client_algo_id=client_id)
                except Exception as cancel_error:
                    cleanup_errors.append(f"{client_id}:{type(cancel_error).__name__}")
            try:
                open_algos = await client.get_open_algo_orders(symbol=symbol)
                remaining = [x for x in open_algos if str(x.get("clientOrderId") or x.get("clientAlgoId") or "") in {stop_client_id,take_profit_client_id}]
            except Exception as reconcile_error:
                remaining = ["UNKNOWN"]
                cleanup_errors.append(f"reconcile:{type(reconcile_error).__name__}")
            self.percentage_bracket_executor._preverified_by_entry.pop(entry_client_id, None)
            staged_state.protection_status = "ENTRY_NOT_FILLED_PROTECTIONS_CLEANED" if not remaining and not cleanup_errors else "PROTECTION_CLEANUP_UNCERTAIN"
            self.symbol_state[symbol].update({"pair_status":staged_state.protection_status,"entry_blocked":bool(remaining or cleanup_errors),"protection_status":staged_state.protection_status})
            raise BinanceDemoError(f"Entry was not filled ({entry_status or 'UNKNOWN'}); staged SL/TP cleanup {'verified' if not remaining and not cleanup_errors else 'uncertain; symbol blocked'}.")

        if entry_status == "PARTIALLY_FILLED":
            # Do not leave the unfilled remainder working outside the paired
            # lifecycle. Cancel it, then size protection to Binance's actual
            # net position quantity rather than the requested order quantity.
            try:
                await client.cancel_order(symbol=symbol, client_order_id=entry_client_id)
                position_rows = await client.get_position_risk(symbol=symbol)
                actual_position = next((row for row in position_rows
                    if str(row.get("symbol") or "").upper() == symbol), None)
                actual_amount = float((actual_position or {}).get("positionAmt") or 0)
                if not actual_amount:
                    staged_state.protection_status = "CANCELLED_NO_REMAINING_POSITION"
                    raise BinanceDemoError("Partial entry remainder cancelled and Binance reports no remaining position; no Algo protection was submitted.")
                if (actual_amount > 0) != (side == "BUY"):
                    raise BinanceDemoError("Partial entry reconciliation found an opposite-side position; refusing to continue.")
                executed_quantity = abs(actual_amount)
            except Exception as partial_error:
                self.exit_states[symbol] = staged_state
                staged_state.protection_status = "PARTIAL_ENTRY_RECONCILIATION_REQUIRED"
                staged_state.protection_error = f"{type(partial_error).__name__}: {str(partial_error)[:180]}"
                self.symbol_state[symbol].update({
                    "execution": "PAIR_RECONCILIATION_REQUIRED",
                    "pair_status": "PARTIAL_ENTRY_RECONCILIATION_REQUIRED",
                    "protection_status": "PROTECTION_INCOMPLETE",
                    "protective_stop_verified": False, "take_profit_verified": False,
                    "entry_blocked": True,
                    "reason": "Partial Binance fill could not be reconciled to an authoritative position; no SL/TP Algo pair was submitted.",
                })
                raise BinanceDemoError("Partial entry could not be fully reconciled; staged protection retained and new entries must stop for this symbol.") from partial_error
        else:
            executed_quantity = float(response.get("executedQty") or quantity)
        try:
            if not math.isfinite(executed_quantity) or executed_quantity <= 0:
                raise ValueError("invalid executed quantity")
            # Verify every confirmed fill against Binance's authoritative net position.
            position_rows = await client.get_position_risk(symbol=symbol)
            actual_position = next((row for row in position_rows if str(row.get("symbol") or "").upper() == symbol), None)
            actual_amount = float((actual_position or {}).get("positionAmt") or 0)
            if not math.isfinite(actual_amount) or actual_amount == 0 or (actual_amount > 0) != (side == "BUY"):
                raise BinanceDemoError(f"FLOW_DIRECTION_MISMATCH: requested={side}, Binance positionAmt={actual_amount}")
            authoritative_quantity = abs(actual_amount)
            tolerance = max(1e-10, executed_quantity * 1e-6)
            if abs(authoritative_quantity - executed_quantity) > tolerance:
                raise BinanceDemoError(f"FLOW_FILL_QUANTITY_MISMATCH: order={executed_quantity}, Binance position={authoritative_quantity}")
            executed_quantity = authoritative_quantity
            self.symbol_state[symbol].update({
                "requested_entry_side": side, "binance_order_side": str(response.get("side") or side).upper(),
                "binance_position_amount": actual_amount, "binance_direction_verified": True,
                "binance_fill_quantity_verified": True, "direction_verification_source": "BINANCE_POSITION_RISK",
            })
            logger.info("FLOW_ENTRY_DIRECTION_VERIFIED symbol=%s requested_side=%s response_side=%s position_amt=%s filled_quantity=%s order_id=%s", symbol, side, response.get("side"), actual_amount, executed_quantity, response.get("orderId") or entry_client_id)
        except (TypeError, ValueError, OverflowError, BinanceDemoError) as exc:
            self.symbol_state[symbol].update({
                "execution": "FILLED_DIRECTION_UNVERIFIED", "pair_status": "DIRECTION_OR_QUANTITY_MISMATCH",
                "protection_status": "PROTECTION_INCOMPLETE", "binance_direction_verified": False,
                "entry_blocked": True, "reason": str(exc)[:220],
            })
            try:
                emergency = await self.percentage_bracket_executor.emergency_controller.close_unprotected_position(
                    symbol=symbol, side=side, trade_id=str(response.get("orderId") or entry_client_id),
                )
            except Exception as close_error:
                emergency = {"status": "CLOSE_OUTCOME_UNKNOWN", "confirmed_flat": False, "error": type(close_error).__name__}
            self.symbol_state[symbol].update({
                "emergency_close_status": emergency.get("status"),
                "emergency_close_pending": emergency.get("confirmed_flat") is not True,
                "exit_verified": emergency.get("confirmed_flat") is True,
            })
            raise BinanceDemoError("Binance fill direction/quantity could not be verified; entry rejected and emergency flatten attempted.") from exc
        try:
            entry_price = float(response.get("avgPrice") or 0)
        except (TypeError, ValueError, OverflowError):
            entry_price = 0.0
        if not math.isfinite(entry_price) or entry_price <= 0:
            # Never substitute the pre-entry quote for a confirmed fill price.
            # Binance positionRisk is the only acceptable fallback authority.
            try:
                position_rows = await client.get_position_risk(symbol=symbol)
                actual_position = next((row for row in position_rows
                    if str(row.get("symbol") or "").upper() == symbol), None)
                actual_amount = float((actual_position or {}).get("positionAmt") or 0)
                entry_price = float((actual_position or {}).get("entryPrice") or 0)
                if not math.isfinite(actual_amount) or actual_amount == 0 or (actual_amount > 0) != (side == "BUY"):
                    raise ValueError("Binance position is absent or direction-mismatched")
                if not math.isfinite(entry_price) or entry_price <= 0:
                    raise ValueError("Binance average entry price is invalid")
                executed_quantity = abs(actual_amount)
            except Exception as fill_price_error:
                self.symbol_state[symbol].update({
                    "execution": "FILLED",
                    "pair_status": "CONFIRMED_FILL_AVERAGE_PRICE_UNAVAILABLE",
                    "protection_status": "PROTECTION_INCOMPLETE",
                    "protective_stop_verified": False,
                    "take_profit_verified": False,
                    "entry_blocked": True,
                    "reason": f"Binance confirmed the entry, but actual average fill price could not be established; no SL/TP was submitted: {type(fill_price_error).__name__}: {str(fill_price_error)[:160]}",
                })
                logger.critical("FLOW_FILL_PRICE_UNAVAILABLE_NO_PROTECTION symbol=%s order_id=%s",
                                symbol, response.get("orderId") or entry_client_id)
                raise BinanceDemoError("Entry filled, but Binance actual average fill price is unavailable. No percentage SL/TP was submitted.") from fill_price_error
        # Track the confirmed exchange position immediately, even if subsequent
        # cost-aware bracket construction needs reconciliation.
        staged_state.entry_price = entry_price
        staged_state.quantity = executed_quantity
        provisional_id = str(response.get("orderId") or entry_client_id)
        decision_id = str(data.get("_decision_id") or "")
        if decision_id:
            try:
                await asyncio.to_thread(
                    update_decision_execution, decision_id,
                    {"status": "FILLED", "entry_order_id": provisional_id,
                     "symbol": symbol, "side": side,
                     "executed_quantity": executed_quantity, "entry_price": entry_price},
                )
            except Exception as audit_exc:
                logger.warning("FLOW_DECISION_AUDIT_FILL_UPDATE_FAILED symbol=%s order_id=%s error=%s",
                               symbol, provisional_id, type(audit_exc).__name__)
        self.owned_positions[symbol] = {
            "order_id": provisional_id, "symbol": symbol, "side": side,
            "quantity": executed_quantity, "entry_price": entry_price,
        }
        self.open_positions[symbol] = {
            "symbol": symbol, "side": side, "quantity": executed_quantity,
            "entry_price": entry_price, "order_id": provisional_id, "status": entry_status,
        }
        self.exit_states[symbol] = staged_state
        # Five-Equation keeps its existing general time-based exit behaviour.
        # Flow registers the same opt-in executor only after its independent
        # SL/TP verifier reports incomplete protection (see fill handoff below).
        if entry_strategy_id == "FIVE_EQUATION":
            try:
                self.exchange_timer_executor.register_fill(
                    trade_id=provisional_id, symbol=symbol, side=side,
                    quantity=executed_quantity, entry_price=entry_price,
                    filled_at_ms=int(time.time() * 1000),
                )
            except Exception:
                logger.exception("EXCHANGE_TIMER_REGISTRATION_FAILED symbol=%s order_id=%s",
                                 symbol, provisional_id)

        # Freeze the model's single entry-time prediction. Subsequent market
        # observations are actual aggTrade ticks only; the prediction is never
        # recalculated tick-by-tick.
        if entry_strategy_id == "FIVE_EQUATION" and isinstance(five_decision, dict):
            research_trade_id = str(response.get("orderId") or entry_client_id)
            self.research_trade_ids[symbol] = research_trade_id
            predicted_duration_ms = five_decision.get("predicted_duration_ms") or five_decision.get("target_horizon_ms")
            predicted_reversal_ms = five_decision.get("predicted_reversal_ms") or five_decision.get("reversal_horizon_ms")
            try:
                self.research_ledger.open_prediction(
                    trade_id=research_trade_id, symbol=symbol, side=side,
                    entry_time_ms=now_ms, entry_price=entry_price,
                    predicted_target=float(five_decision.get("take_profit_price") or 0) or None,
                    predicted_duration_ms=int(predicted_duration_ms) if predicted_duration_ms is not None else None,
                    predicted_reversal_ms=int(predicted_reversal_ms) if predicted_reversal_ms is not None else None,
                    stop_loss=float(five_decision.get("stop_loss_price") or 0) or None,
                    take_profit=float(five_decision.get("take_profit_price") or 0) or None,
                    metadata={"strategy_id": entry_strategy_id, "entry_client_order_id": entry_client_id,
                              "prediction_frozen": True},
                )
            except Exception:
                logger.exception("Five-Equation prediction ledger open failed symbol=%s", symbol)

        if isinstance(five_decision, dict):
            # Preserve the Five-Equation model's existing bracket distances and
            # rebase them to the actual Binance average fill price.
            try:
                projected_reference = float(five_decision.get("reference_price") or 0)
                projected_target = float(five_decision.get("take_profit_price") or 0)
                projected_stop = float(five_decision.get("stop_loss_price") or 0)
                if min(projected_reference, projected_target, projected_stop) <= 0:
                    raise BinanceDemoError("Five-Equation post-fill TP/SL plan is incomplete.")
                tp_bps = abs(projected_target - projected_reference) / projected_reference * 10000.0
                sl_bps = abs(projected_reference - projected_stop) / projected_reference * 10000.0
                if tp_bps <= 0 or sl_bps <= 0 or not math.isfinite(tp_bps + sl_bps):
                    raise BinanceDemoError("Five-Equation post-fill TP/SL distances are invalid.")
                tp_raw = Decimal(str(entry_price)) * (Decimal("1") + Decimal(str(tp_bps)) / Decimal("10000") if side == "BUY" else Decimal("1") - Decimal(str(tp_bps)) / Decimal("10000"))
                sl_raw = Decimal(str(entry_price)) * (Decimal("1") - Decimal(str(sl_bps)) / Decimal("10000") if side == "BUY" else Decimal("1") + Decimal(str(sl_bps)) / Decimal("10000"))
                target_trigger = float((tp_raw / tick).to_integral_value(rounding=ROUND_UP if side == "BUY" else ROUND_DOWN) * tick)
                stop_trigger = float((sl_raw / tick).to_integral_value(rounding=ROUND_DOWN if side == "BUY" else ROUND_UP) * tick)
                five_decision["take_profit_price"] = target_trigger
                five_decision["stop_loss_price"] = stop_trigger
                five_decision["post_fill_entry_price"] = entry_price
                five_decision["execution_tp_source"] = "FIVE_EQUATION_MODEL"
                five_decision["execution_sl_source"] = "FIVE_EQUATION_MODEL"
                data["_five_equation_decision"] = five_decision
                staged_state.protective_trigger = stop_trigger
                staged_state.take_profit_trigger = target_trigger
                staged_state.target_price = target_trigger
                staged_state.pending_client_algo_id = stop_client_id
                staged_state.pending_take_profit_client_algo_id = take_profit_client_id
                staged_state.slippage_bps_per_side = slippage_bps_per_side
                staged_state.expected_funding_cost_usdt = 0.0
                staged_state.protection_status = "PAIR_INTENT_RETAINED"
                staged_state.protection_error = None
                client.validate_protective_order_params(
                    symbol=symbol, side=close_side, position_side=position_side,
                    order_type="STOP_MARKET", entry_price=entry_price,
                    stop_price=stop_trigger, client_order_id=stop_client_id,
                )
                client.validate_protective_order_params(
                    symbol=symbol, side=close_side, position_side=position_side,
                    order_type="TAKE_PROFIT_MARKET", entry_price=entry_price,
                    stop_price=target_trigger, client_order_id=take_profit_client_id,
                )
                self.symbol_state[symbol].update({
                    "calculated_tp_distance_pct": round(abs(target_trigger - entry_price) / entry_price * 100.0, 6),
                    "calculated_sl_distance_pct": abs(stop_trigger - entry_price) / entry_price * 100.0,
                    "strategy_decision": five_decision,
                    "price_awareness_rebased_after_fill": False,
                    "price_awareness_entry_fill_price": entry_price,
                    "price_awareness_cost_inputs": None,
                })
            except Exception as rebase_error:
                self.exit_states[symbol] = staged_state
                staged_state.protection_status = "PAIR_RECONCILIATION_REQUIRED"
                staged_state.protection_error = f"Five-Equation post-fill bracket rebase failed: {type(rebase_error).__name__}: {str(rebase_error)[:180]}"
                self.symbol_state[symbol].update({
                    "execution": "FILLED", "pair_status": "POST_FILL_PAIR_RECONCILIATION_REQUIRED",
                    "protection_status": staged_state.protection_status, "entry_blocked": False,
                })
                raise BinanceDemoError("Five-Equation entry filled but its bracket rebase failed.") from rebase_error
        staged_state.entry_price = entry_price
        staged_state.quantity = executed_quantity
        provisional_id = str(response.get("orderId") or entry_client_id)
        self.owned_positions[symbol] = {
            "order_id": provisional_id, "symbol": symbol, "side": side,
            "quantity": executed_quantity, "entry_price": entry_price,
        }
        self.open_positions[symbol] = {
            "symbol": symbol, "side": side, "quantity": executed_quantity,
            "entry_price": entry_price, "order_id": provisional_id, "status": entry_status,
        }
        self.exit_states[symbol] = staged_state
        if entry_strategy_id == "INDEPENDENT_FLOW":
            # Explicit confirmed-fill event: Flow sends Binance's actual fill
            # identity, average price and filled quantity to the independent owner.
            try:
                bracket_result = await self.percentage_bracket_executor.on_flow_fill(
                    symbol=symbol, side=side, average_fill_price=entry_price,
                    filled_quantity=executed_quantity, trade_id=provisional_id,
                    pair_id=entry_client_id,
                )
            except Exception as handoff_error:
                if not self.percentage_bracket_executor.enabled:
                    # Explicit operator opt-out must remain non-fatal even if
                    # the disabled executor's bookkeeping unexpectedly fails.
                    bracket_result = {
                        "status": "DISABLED_BY_OPERATOR", "symbol": symbol,
                        "trade_id": provisional_id, "sl_verified": False,
                        "tp_verified": False, "automatic_fallback_close": False,
                        "error": f"Disabled protection bookkeeping failed: {type(handoff_error).__name__}",
                    }
                else:
                    # Even an unexpected bracket-executor exception must not strand
                    # a confirmed fill. Invoke the independent safety controller
                    # directly; its stable client ID prevents duplicate close submits.
                    try:
                        emergency = await self.percentage_bracket_executor.emergency_controller.close_unprotected_position(
                            symbol=symbol, side=side, trade_id=provisional_id,
                        )
                    except Exception as emergency_error:
                        emergency = {
                            "status": "CLOSE_OUTCOME_UNKNOWN", "confirmed_flat": False,
                            "error": f"{type(emergency_error).__name__}: {str(emergency_error)[:180]}",
                        }
                    bracket_result = {
                        "status": "EMERGENCY_CLOSED" if emergency.get("confirmed_flat") is True else "PROTECTION_INCOMPLETE",
                        "symbol": symbol, "trade_id": provisional_id,
                        "sl_verified": False, "tp_verified": False,
                        "error": f"{type(handoff_error).__name__}: {str(handoff_error)[:220]}",
                        "emergency_close": emergency,
                    }
            self.symbol_state[symbol].update({
                "protection_status": bracket_result.get("status"),
                "pair_status": bracket_result.get("status"),
                "protective_stop_verified": bool(bracket_result.get("sl_verified")),
                "take_profit_verified": bool(bracket_result.get("tp_verified")),
                "protective_stop_price": bracket_result.get("sl_trigger"),
                "take_profit_price": bracket_result.get("tp_trigger"),
                "sl_tp_executor_result": bracket_result,
                "entry_blocked": False,
                "reason": bracket_result.get("error") or "Independent percentage executor result recorded.",
            })
            if bracket_result.get("status") == "PROTECTION_INCOMPLETE":
                # The independent Emergency Position Safety Controller has
                # already attempted the immediate market close. Never defer this
                # failure to the optional timer executor or submit a second close.
                emergency = bracket_result.get("emergency_close") or {}
                confirmed_flat = emergency.get("confirmed_flat") is True
                self.symbol_state[symbol].update({
                    "emergency_close_status": emergency.get("status", "CLOSE_OUTCOME_UNKNOWN"),
                    "emergency_close_pending": not confirmed_flat,
                    "entry_blocked": not confirmed_flat,
                    "exit_status": "EMERGENCY_CLOSE_PENDING" if not confirmed_flat else "EMERGENCY_CLOSED",
                    "exit_reason": "PROTECTION_FAILURE_EMERGENCY_MARKET_CLOSE",
                    "exit_verified": confirmed_flat,
                })
                logger.critical(
                    "FLOW_FILL_PROTECTION_INCOMPLETE symbol=%s order_id=%s emergency_close_status=%s result=%s",
                    symbol, provisional_id, emergency.get("status"), bracket_result,
                )
            elif bracket_result.get("status") == "EMERGENCY_CLOSED":
                self.exchange_timer_executor.disarm(
                    provisional_id, reason="EMERGENCY_PROTECTION_FAILURE_CLOSE_CONFIRMED"
                )
                self.symbol_state[symbol].update({
                    "protection_failure_timer": {"status": "NOT_REQUIRED", "reason": "EMERGENCY_CLOSE_CONFIRMED"},
                    "emergency_close_status": "EMERGENCY_CLOSED",
                    "emergency_close_pending": False,
                    "entry_blocked": False,
                    "exit_status": "EMERGENCY_CLOSED",
                    "exit_reason": "PROTECTION_FAILURE_EMERGENCY_MARKET_CLOSE",
                    "exit_verified": True,
                })
            elif bracket_result.get("status") == "PROTECTED":
                # Defensive cleanup: a previously registered timer for this
                # exact Binance entry must never close a fully protected trade.
                self.exchange_timer_executor.disarm(
                    provisional_id, reason="PROTECTION_VERIFIED"
                )
                self.symbol_state[symbol]["protection_failure_timer"] = {
                    "status": "NOT_REQUIRED", "reason": "BOTH_PROTECTION_LEGS_VERIFIED"
                }
        if isinstance(five_decision, dict):
            # Only Five-Equation retains the legacy in-engine bracket checkpoint.
            await self._persist_exit_state_best_effort(symbol, staged_state)
            logger.info(
                "FLOW_PROTECTION_INTENT_CHECKPOINT symbol=%s sl_client_id=%s tp_client_id=%s sl=%s tp=%s",
                symbol, staged_state.pending_client_algo_id,
                staged_state.pending_take_profit_client_algo_id,
                staged_state.protective_trigger, staged_state.take_profit_trigger,
            )

        async def persist_filled_position():
            # The Flow execution ledger is exchange-history based; no database write
            # is required. Keep the Five-Equation execution ledger isolated.
            if entry_strategy_id == "INDEPENDENT_FLOW":
                self.symbol_state[symbol].pop("execution_persistence_error", None)

        if isinstance(five_decision, dict):
            try:
                await self._submit_and_verify_protective_pair(staged_state, price_tick=float(tick))
            except Exception as protection_error:
                staged_state.protection_status = "PAIR_RECONCILIATION_REQUIRED"
                staged_state.protection_error = f"{type(protection_error).__name__}: {str(protection_error)[:220]}"
                self.symbol_state[symbol].update({
                    "execution": "FILLED", "pair_status": "POST_FILL_PAIR_RECONCILIATION_REQUIRED",
                    "protection_status": staged_state.protection_status,
                    "protective_stop_verified": bool(staged_state.protective_order_id),
                    "take_profit_verified": bool(staged_state.take_profit_order_id),
                    "entry_blocked": False,
                })
                await persist_filled_position()
                raise BinanceDemoError("Five-Equation entry filled; its model bracket is not fully verified.") from protection_error
            await persist_filled_position()
            self.symbol_state[symbol].update({
                "execution": "FILLED", "pair_status": "ENTRY_AND_PROTECTION_VERIFIED",
                "protection_status": "PROTECTED",
                "protective_stop_verified": True,
                "protective_stop_price": staged_state.protective_trigger,
                "take_profit_verified": True,
                "take_profit_price": staged_state.take_profit_trigger,
                "reason": "Five-Equation entry filled; both model-owned Algo orders verified.",
            })
            await self._persist_exit_state(symbol, staged_state)

        order_id = str(response.get("orderId") or entry_client_id)
        self.execution_count += 1
        self._roll_metrics_day()
        self.positions_taken_today += 1
        self.open_positions[symbol] = {
            "symbol": symbol, "side": side, "quantity": executed_quantity,
            "entry_price": entry_price, "order_id": order_id, "status": entry_status,
        }
        self.owned_positions[symbol] = {
            "order_id": order_id, "symbol": symbol, "side": side,
            "quantity": executed_quantity, "entry_price": entry_price,
        }
        self.exit_states[symbol] = staged_state
        if isinstance(five_decision, dict):
            await self.refresh_persisted_metrics(force=True)
            self.symbol_state[symbol].update({"execution_persisted": True})
            logger.info("FIVE_EQUATION_ENTRY_PROTECTED symbol=%s side=%s qty=%s sl=%s tp=%s order=%s",
                        symbol, side, executed_quantity, staged_state.protective_trigger,
                        staged_state.take_profit_trigger, order_id)
        else:
            await self.refresh_persisted_metrics(force=True)
            logger.info("FLOW_ENTRY_HANDED_TO_INDEPENDENT_SLTP symbol=%s side=%s qty=%s order=%s protection=%s",
                        symbol, side, executed_quantity, order_id,
                        self.symbol_state[symbol].get("protection_status"))

    async def _submit_and_verify_protective_pair(self, state: MomentumExitState, *, price_tick: float | None = None):
        """Submit distinct Binance SL/TP algos after fill and verify both legs."""
        pair_started_ns = time.perf_counter_ns()
        symbol, side, entry = state.symbol, state.side, state.entry_price
        close_side = "SELL" if side == "BUY" else "BUY"
        position_side = "LONG" if side == "BUY" else "SHORT"
        stop_id = state.pending_client_algo_id or f"flowxsl{symbol[:8]}{int(time.time()*1000)%1000000000}"
        tp_id = state.pending_take_profit_client_algo_id or f"flowxtp{symbol[:8]}{int(time.time()*1000)%1000000000}"
        tick = float(price_tick or 0)
        if tick <= 0:
            raise BinanceDemoError("Cannot submit paired protection without the already-validated Binance price tick.")
        stop_trigger = state.protective_trigger or calculate_emergency_stop(
            side=side, entry_price=entry, recent_prices=[entry], price_tick=tick)
        tp_trigger = state.take_profit_trigger
        if tp_trigger is None or (side == "BUY" and tp_trigger <= entry) or (side == "SELL" and tp_trigger >= entry):
            raise BinanceDemoError(
                "Cost-aware TP trigger is missing or on the wrong side of the confirmed entry; refusing a fee-blind fallback."
            )
        # One shared pair preflight: fetch mode and normalize both triggers
        # concurrently. Each Algo POST also performs the client's immediate
        # Mark Price validation; do not pass prevalidated text that bypasses it.
        preflight_started_ns = time.perf_counter_ns()
        mode, stop_text, tp_text = await asyncio.gather(
            self.client.get_position_mode(),
            self.client.normalize_protective_trigger(
                symbol=symbol, side=close_side, order_type="STOP_MARKET", stop_price=stop_trigger),
            self.client.normalize_protective_trigger(
                symbol=symbol, side=close_side, order_type="TAKE_PROFIT_MARKET", stop_price=tp_trigger),
        )
        if bool(mode.get("dualSidePosition")):
            raise BinanceDemoError("Hedge mode is unsupported for closePosition protective orders; execution fails closed.")
        stop_trigger = float(stop_text)
        tp_trigger = float(tp_text)
        # The exchange remains authoritative and can still reject with -2021
        # if the market moves between local validation and order acceptance.
        logger.info(
            "FLOW_PROTECTION_SHARED_PREFLIGHT symbol=%s elapsed_ms=%.3f mark_price_check=per_leg_client_preflight",
            symbol, (time.perf_counter_ns()-preflight_started_ns)/1_000_000,
        )
        self.client.validate_protective_order_params(
            symbol=symbol, side=close_side, position_side=position_side,
            order_type="STOP_MARKET", entry_price=entry, stop_price=stop_trigger,
            client_order_id=stop_id)
        self.client.validate_protective_order_params(
            symbol=symbol, side=close_side, position_side=position_side,
            order_type="TAKE_PROFIT_MARKET", entry_price=entry, stop_price=tp_trigger,
            client_order_id=tp_id)
        state.pending_client_algo_id = stop_id
        state.pending_take_profit_client_algo_id = tp_id
        state.protective_trigger = stop_trigger
        state.take_profit_trigger = tp_trigger
        state.protection_status = "PAIR_SUBMISSION_PENDING"

        async def submit_stop():
            return await self.client.place_stop_loss(
                symbol=symbol, side=close_side, position_side=position_side,
                entry_price=entry, stop_price=stop_trigger, client_order_id=stop_id)
        async def submit_target():
            return await self.client.place_take_profit(
                symbol=symbol, side=close_side, position_side=position_side,
                entry_price=entry, stop_price=tp_trigger, client_order_id=tp_id)
        async def submit_resolve_verify(submitter, client_id, kind, trigger):
            leg_started_ns = time.perf_counter_ns()
            submit_error = None
            try:
                acknowledged = await submitter()
                submit_ms = (time.perf_counter_ns() - leg_started_ns) / 1_000_000
                # Binance Algo Service returns algoId (not orderId).
                # Accept normalized orderId too, but never treat a missing ID as
                # a confirmed leg; resolve by the stable clientAlgoId below.
                algo_id = acknowledged.get("algoId") or acknowledged.get("orderId")
            except Exception as exc:
                submit_error = exc
                algo_id = None
            # A lost acknowledgement is not proof of rejection. Resolve by the
            # stable clientAlgoId before deciding whether a retry is safe.
            if not algo_id:
                try:
                    existing = await self.client.get_algo_order(symbol=symbol, client_algo_id=client_id)
                    algo_id = existing.get("orderId")
                except Exception as lookup_error:
                    if submit_error is not None:
                        raise BinanceDemoError(
                            f"{kind} acknowledgement and clientAlgoId lookup uncertain: "
                            f"{type(submit_error).__name__}; {type(lookup_error).__name__}"
                        ) from submit_error
                    raise
            if not algo_id:
                raise BinanceDemoError(f"{kind} submission has no resolvable Binance algo ID.")
            # Stable clientAlgoId is the primary lookup key. Binance Demo
            # has returned -2013 for valid Algo IDs while the same order was
            # immediately retrievable by clientAlgoId; avoid that extra failed
            # request and verify the exchange-returned ID from the client lookup.
            verified = await self.client.verify_protective_algo_order(
                symbol=symbol, client_algo_id=client_id,
                expected_side=close_side, expected_type=kind, expected_trigger=trigger)
            total_leg_ms = (time.perf_counter_ns() - leg_started_ns) / 1_000_000
            logger.info(
                "FLOW_PROTECTION_LEG_LATENCY symbol=%s type=%s submit_ms=%.3f total_ms=%.3f "
                "acknowledgement_recovered=%s verified=%s",
                symbol, kind, submit_ms if "submit_ms" in locals() else -1.0,
                total_leg_ms, submit_error is not None, bool(verified.get("verified", True)),
            )
            return verified

        # Keep both independent: a failure on one leg must not discard or
        # duplicate the acknowledged sibling.
        checks = await asyncio.gather(
            submit_resolve_verify(submit_stop, stop_id, "STOP_MARKET", stop_trigger),
            submit_resolve_verify(submit_target, tp_id, "TAKE_PROFIT_MARKET", tp_trigger),
            return_exceptions=True)
        errors = []
        if isinstance(checks[0], Exception):
            errors.append(f"SL: {type(checks[0]).__name__}: {checks[0]}")
        else:
            state.protective_order_id = str(checks[0].get("orderId"))
            state.pending_client_algo_id = None
        if isinstance(checks[1], Exception):
            errors.append(f"TP: {type(checks[1]).__name__}: {checks[1]}")
        else:
            state.take_profit_order_id = str(checks[1].get("orderId"))
            state.pending_take_profit_client_algo_id = None
        if errors:
            for leg_name, outcome in (("SL", checks[0]), ("TP", checks[1])):
                if isinstance(outcome, Exception):
                    error_text = f"{type(outcome).__name__}: {outcome}"
                    import re
                    code_match = re.search(r"(?<!\\d)-\\d{3,5}(?!\\d)", error_text)
                    logger.error(
                        "FLOW_PROTECTION_LEG_FAILURE symbol=%s leg=%s failure_class=%s "
                        "binance_error_code=%s error=%s",
                        symbol, leg_name,
                        "BINANCE_REJECTED" if code_match else "SUBMISSION_OR_VERIFICATION_UNRESOLVED",
                        code_match.group(0) if code_match else "NOT_RETURNED",
                        error_text[:500],
                    )
            # First-attempt-only policy: never resubmit a protective Algo order.
            # The stable clientAlgoId lookup above resolves an uncertain ACK;
            # confirmed failures are recorded for the 100-trade audit.
            state.protection_status = "FIRST_ATTEMPT_PROTECTION_FAILED"
            state.protection_error = " | ".join(errors)[:400]
            await self._persist_exit_state_best_effort(symbol, state)
            self.symbol_state.setdefault(symbol, {}).update({
                "pair_status": "FIRST_ATTEMPT_PROTECTION_FAILED",
                "protection_status": state.protection_status,
                "protective_stop_verified": bool(state.protective_order_id),
                "take_profit_verified": bool(state.take_profit_order_id),
                "entry_blocked": False,
                "protection_recovery": "DISABLED_BY_FIRST_ATTEMPT_POLICY",
            })
            logger.critical(
                "FLOW_PROTECTION_FIRST_ATTEMPT_FAILED symbol=%s errors=%s; no protective POST retry issued",
                symbol, state.protection_error,
            )
            raise BinanceDemoError(state.protection_error)
        if not state.protective_order_id or not state.take_profit_order_id:
            state.protection_status = "FIRST_ATTEMPT_PROTECTION_FAILED"
            state.protection_error = "Initial one-time Binance verification did not confirm both protective legs; no retry or order modification will occur."
            await self._persist_exit_state_best_effort(symbol, state)
            logger.critical(
                "FLOW_PROTECTION_ONE_TIME_VERIFICATION_FAILED symbol=%s sl_verified=%s tp_verified=%s action=NONE",
                symbol, bool(state.protective_order_id), bool(state.take_profit_order_id),
            )
            raise BinanceDemoError(state.protection_error)
        pair_total_ms = (time.perf_counter_ns() - pair_started_ns) / 1_000_000
        logger.info(
            "FLOW_PROTECTION_PAIR_LATENCY symbol=%s total_ms=%.3f sl_verified=%s tp_verified=%s",
            symbol, pair_total_ms, True, True,
        )
        state.protection_status = "PROTECTED"
        state.protection_error = None
        # Binance is authoritative for whether exchange-side protection is live.
        # A database outage must never downgrade two independently verified live
        # Algo orders or trigger blind resubmission of either leg. Keep the IDs
        # and triggers in process memory and retry persistence asynchronously on
        # later reconciliation cycles.
        persisted = await self._persist_exit_state_best_effort(symbol, state)
        logger.info(
            "FLOW_PAIRED_PROTECTION_VERIFIED symbol=%s sl=%s tp=%s durable_state=%s",
            symbol, state.protective_order_id, state.take_profit_order_id,
            "SAVED" if persisted else "PENDING",
        )

    async def _verify_exchange_paired_protection(self, state: MomentumExitState):
        """Verify both live protections from one authoritative Binance open-Algo snapshot.

        Local IDs are preferred, but are not mandatory: after restart or a lost
        acknowledgement, a unique exact semantic match (symbol, close side,
        order type, MARK_PRICE trigger, closePosition and trigger value) can
        safely re-associate the exchange order with this position.
        """
        symbol, side = state.symbol, state.side
        close_side = "SELL" if side == "BUY" else "BUY"
        positions, open_rows = await asyncio.gather(
            self.client.get_position_risk(symbol=symbol),
            self.client.get_open_algo_orders(symbol=symbol),
        )
        position = next((row for row in positions
                         if str(row.get("symbol") or "").upper() == symbol.upper()), None)
        try:
            amount = float((position or {}).get("positionAmt") or 0)
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError(
                f"Cannot determine Binance position quantity for {symbol}; protection status is unknown."
            ) from exc
        if not math.isfinite(amount):
            raise BinanceDemoError(f"Binance returned invalid position quantity for {symbol}.")
        if amount == 0:
            state.protection_status = "POSITION_FLAT"
            state.protection_error = None
            await self._persist_exit_state_best_effort(symbol, state)
            return
        if (amount > 0) != (side == "BUY"):
            state.protection_status = "EXCHANGE_POSITION_DIRECTION_MISMATCH"
            state.protection_error = "Binance position direction differs from the managed position."
            raise BinanceDemoError(state.protection_error)

        def truthy(value):
            return value is True or str(value).strip().lower() in {"true", "1"}

        def identify_leg(kind: str, order_id, client_id, expected_trigger):
            if expected_trigger is None:
                return None
            expected = float(expected_trigger)
            if not math.isfinite(expected) or expected <= 0:
                return None
            semantic = []
            for row in open_rows:
                row_symbol = str(row.get("symbol") or "").upper()
                row_type = str(row.get("type") or row.get("orderType") or "").upper()
                row_side = str(row.get("side") or "").upper()
                row_status = str(row.get("status") or row.get("algoStatus") or "").upper()
                row_working = str(row.get("workingType") or "").upper()
                row_id = str(row.get("orderId") or row.get("algoId") or "")
                row_client = str(row.get("clientOrderId") or row.get("clientAlgoId") or "")
                try:
                    trigger = float(row.get("stopPrice", row.get("triggerPrice", row.get("tp"))))
                except (TypeError, ValueError, OverflowError):
                    continue
                if not math.isfinite(trigger):
                    continue
                if not (
                    row_symbol == symbol.upper()
                    and row_type == kind
                    and row_side == close_side
                    and row_status in {"NEW", "ACTIVE", "WORKING"}
                    and row_working == "MARK_PRICE"
                    and truthy(row.get("closePosition"))
                    and math.isclose(trigger, expected, rel_tol=1e-9, abs_tol=1e-10)
                ):
                    continue
                semantic.append((row, row_id, row_client))

            wanted_id = str(order_id) if order_id is not None else ""
            wanted_client = str(client_id) if client_id else ""
            identity_matches = [
                item for item in semantic
                if (wanted_id and item[1] == wanted_id)
                or (wanted_client and item[2] == wanted_client)
            ]
            # A stale/missing local identifier must not hide a uniquely
            # identifiable live Binance order. Ambiguity is never guessed.
            candidates = identity_matches if identity_matches else semantic
            if len(candidates) != 1:
                return None
            row, exchange_id, exchange_client_id = candidates[0]
            if not exchange_id or not exchange_client_id:
                return None
            return row, exchange_id, exchange_client_id

        sl = identify_leg("STOP_MARKET", state.protective_order_id,
                          state.pending_client_algo_id, state.protective_trigger)
        tp = identify_leg("TAKE_PROFIT_MARKET", state.take_profit_order_id,
                          state.pending_take_profit_client_algo_id, state.take_profit_trigger)
        sl_id = sl[1] if sl else None
        tp_id = tp[1] if tp else None
        if sl:
            state.protective_order_id = sl[1]
            state.pending_client_algo_id = sl[2]
        if tp:
            state.take_profit_order_id = tp[1]
            state.pending_take_profit_client_algo_id = tp[2]

        if sl_id and tp_id:
            state.protection_status = "PROTECTED"
            state.protection_error = None
            status = "PROTECTED"
            logger.info(
                "FLOW_PROTECTION_REASSOCIATED_FROM_EXCHANGE symbol=%s sl_algo_id=%s sl_client_algo_id=%s "
                "tp_algo_id=%s tp_client_algo_id=%s source=openAlgoOrders",
                symbol, sl_id, sl[2], tp_id, tp[2],
            )
        else:
            missing = []
            if not sl_id:
                missing.append("SL")
            if not tp_id:
                missing.append("TP")
            state.protection_status = "EXCHANGE_PROTECTION_MISSING"
            state.protection_error = "Binance open Algo snapshot has no unique exact match for: " + ",".join(missing)
            status = state.protection_status
            logger.critical(
                "FLOW_PROTECTION_MISSING_NO_RETRY symbol=%s missing=%s; exchange snapshot did not contain "
                "a unique exact active MARK_PRICE closePosition order",
                symbol, ",".join(missing),
            )
        self.symbol_state.setdefault(symbol, {}).update({
            "pair_status": status,
            "protection_status": state.protection_status,
            "protective_stop_verified": bool(sl_id),
            "take_profit_verified": bool(tp_id),
            "protection_recovery": "DISABLED_BY_FIRST_ATTEMPT_POLICY",
            "entry_blocked": False,
            "reason": state.protection_error or "Both Binance Algo protection legs verified from one exchange snapshot.",
        })
        await self._persist_exit_state_best_effort(symbol, state)

    async def _ensure_exchange_paired_protection(self, state: MomentumExitState):
        """Reconcile SL and TP independently; preserve verified legs and repair only missing legs."""
        symbol, side, entry = state.symbol, state.side, state.entry_price
        close_side = "SELL" if side == "BUY" else "BUY"
        position_side = "LONG" if side == "BUY" else "SHORT"

        async def position_is_open() -> bool:
            # Binance positionRisk is authoritative for whether closePosition
            # protection still has a live position to protect. API uncertainty
            # must fail closed: never submit a replacement based on stale memory.
            rows = await self.client.get_position_risk(symbol=symbol)
            row = next((item for item in rows
                        if str(item.get("symbol", "")).upper() == symbol.upper()), None)
            try:
                amount = float((row or {}).get("positionAmt", 0) or 0)
            except (TypeError, ValueError, OverflowError) as exc:
                raise BinanceDemoError(
                    f"Cannot determine Binance position quantity for {symbol}; protection repair withheld."
                ) from exc
            if not math.isfinite(amount):
                raise BinanceDemoError(
                    f"Binance returned an invalid position quantity for {symbol}; protection repair withheld."
                )
            if amount == 0:
                return False
            if (amount > 0) != (side == "BUY"):
                raise BinanceDemoError(
                    f"Binance position direction changed for {symbol}; refusing stale protection repair."
                )
            return True

        # This also covers ALGO_UPDATE arriving after the sibling order has
        # already closed the position. In that case no replacement leg is valid.
        if not await position_is_open():
            state.protection_status = "POSITION_FLAT_NO_PROTECTION_REPAIR"
            state.protection_error = None
            self.symbol_state.setdefault(symbol, {}).update({
                "protection_status": state.protection_status,
                "protective_stop_verified": False,
                "take_profit_verified": False,
                "reason": "Binance position is flat; skipped protection recreation and awaiting exit reconciliation.",
            })
            logger.info("FLOW_PROTECTION_REPAIR_SKIPPED_POSITION_FLAT symbol=%s", symbol)
            await self._persist_exit_state_best_effort(symbol, state)
            return

        filters = await self.order_service.get_symbol_filters(symbol)
        tick = float(filters.get("price_tick", 0) or 0)
        if tick <= 0:
            raise BinanceDemoError("Cannot reconcile paired protection without a valid Binance price tick.")
        if not state.protective_trigger:
            state.protective_trigger = calculate_emergency_stop(
                side=side, entry_price=entry,
                recent_prices=[float(item[1]) for item in state.samples] or [entry],
                price_tick=tick)
        # A legacy position may have a live TP whose trigger was not persisted.
        # Never invent a replacement target: it could be below round-trip fees,
        # spread and slippage. Resolve an existing order by its stable identifiers
        # first; if none exists and no saved trigger is available, fail closed.

        async def ensure_leg(kind: str, trigger: float | None, order_id: str | None,
                             pending_id: str | None):
            is_stop = kind == "STOP_MARKET"
            client_id = pending_id or (
                f"flowxsl{symbol[:8]}{int(time.time()*1000)%1000000000}" if is_stop
                else f"flowxtp{symbol[:8]}{int(time.time()*1000)%1000000000}")
            # Quantize persisted and expected values to the exact exchange tick.
            # A missing TP remains missing; recovery must not invent a target.
            if trigger is not None:
                trigger = self._round_flow_trigger_to_tick(
                    trigger, tick, side=close_side, order_type=kind)
                if is_stop:
                    state.protective_trigger = trigger
                else:
                    state.take_profit_trigger = trigger
            # Persist the stable clientAlgoId before any POST so a lost ACK is resolvable.
            if is_stop:
                state.pending_client_algo_id = client_id
            else:
                state.pending_take_profit_client_algo_id = client_id
            # Do not put a database round-trip in front of an exchange protection
            # repair. The stable clientAlgoId is already held in memory; persist
            # the resulting pair state once both independent leg checks finish.
            # Discover live exchange-hosted Flow orders before considering a replacement.
            # This recovers orders whose Binance acknowledgement was received but whose
            # IDs were not durably persisted. Never infer ownership from symbol alone.
            candidate = None
            open_rows = await self.client.get_open_algo_orders(symbol=symbol)
            expected_prefix = "flowxsl" if is_stop else "flowxtp"
            expected_type = kind
            discovered = []
            for row in open_rows:
                row_id = str(row.get("orderId") or row.get("algoId") or "")
                row_client_id = str(row.get("clientOrderId") or row.get("clientAlgoId") or "")
                exact_saved_id = bool(order_id) and row_id == str(order_id)
                exact_pending_id = bool(pending_id) and row_client_id == str(pending_id)
                flow_owned = row_client_id.startswith(expected_prefix)
                # Binance -4130 means a closePosition conditional already exists
                # for this symbol/direction. It may have an older clientAlgoId
                # (including one created before a restart). Adopt it only when
                # the exchange confirms the exact symbol, close side, order type,
                # closePosition flag, and a valid trigger. Never create a second
                # competing stop/target merely because our locally staged ID differs.
                same_exchange_protection = (
                    str(row.get("symbol") or "").upper() == symbol.upper()
                    and str(row.get("side") or "").upper() == close_side
                    and str(row.get("type") or "").upper() == expected_type
                    and str(row.get("closePosition", "")).lower() in {"true", "1"}
                )
                same_flow_identity = (
                    flow_owned
                    and str(row.get("symbol") or "").upper() == symbol.upper()
                    and str(row.get("side") or "").upper() == close_side
                    and str(row.get("type") or "").upper() == expected_type
                )
                if not (exact_saved_id or exact_pending_id or same_flow_identity or same_exchange_protection):
                    continue
                if not (same_flow_identity or same_exchange_protection or exact_saved_id or exact_pending_id):
                    continue
                discovered.append(row)
            # Deduplicate rows returned under equivalent exchange/client identifiers.
            unique = {}
            for row in discovered:
                key = str(row.get("orderId") or row.get("algoId") or row.get("clientOrderId") or row.get("clientAlgoId") or "")
                if key:
                    unique[key] = row
            if len(unique) > 1:
                raise BinanceDemoError(
                    f"{kind} has multiple possible live Flow orders; refusing to choose or duplicate protection."
                )
            discovered_orphan = False
            if unique:
                candidate = next(iter(unique.values()))
                discovered_client_id = str(candidate.get("clientOrderId") or candidate.get("clientAlgoId") or "")
                discovered_orphan = not order_id and not pending_id and discovered_client_id.startswith(expected_prefix)
                if discovered_orphan:
                    try:
                        recovered_trigger = float(candidate.get("stopPrice") or candidate.get("triggerPrice"))
                    except (TypeError, ValueError, OverflowError) as exc:
                        raise BinanceDemoError(f"{kind} discovered but its live trigger is invalid.") from exc
                    if not math.isfinite(recovered_trigger) or recovered_trigger <= 0:
                        raise BinanceDemoError(f"{kind} discovered but its live trigger is invalid.")
                    trigger = recovered_trigger
                    if is_stop:
                        state.protective_trigger = recovered_trigger
                    else:
                        state.take_profit_trigger = recovered_trigger
                    if discovered_client_id:
                        client_id = discovered_client_id
                        if is_stop:
                            state.pending_client_algo_id = client_id
                        else:
                            state.pending_take_profit_client_algo_id = client_id
            # A matching openAlgoOrders row is already authoritative discovery.
            # Do not overwrite it with a stale stored-ID lookup: that can discard
            # a live sibling and cause an unnecessary duplicate submission.
            if candidate is None and order_id:
                try:
                    candidate = await self.client.get_algo_order(symbol=symbol, algo_id=order_id)
                except Exception as exc:
                    if "-2013" not in str(exc) and "Order does not exist" not in str(exc):
                        raise BinanceDemoError(f"{kind} ID lookup uncertain; refusing replacement.") from exc
            if candidate is None:
                try:
                    candidate = await self.client.get_algo_order(symbol=symbol, client_algo_id=client_id)
                except Exception as exc:
                    if "-2013" not in str(exc) and "Order does not exist" not in str(exc):
                        raise BinanceDemoError(f"{kind} client ID lookup uncertain; refusing duplicate.") from exc
            if candidate is not None:
                candidate_status = str(candidate.get("status") or candidate.get("algoStatus") or "").upper()
                if candidate_status in {"TRIGGERING", "TRIGGERED"}:
                    raise BinanceDemoError(
                        f"{kind} is {candidate_status} on Binance; waiting for position/exit reconciliation "
                        "instead of placing a competing protective order."
                    )
                if candidate_status in {"FINISHED", "CANCELED", "CANCELLED", "EXPIRED", "REJECTED"}:
                    # The old order is authoritatively terminal. Only now may
                    # recovery rotate the clientAlgoId and submit a replacement.
                    old_client_id = client_id
                    client_id = (
                        f"flowx{'sl' if is_stop else 'tp'}{symbol[:8]}"
                        f"{int(time.time()*1000)%1000000000}"
                    )
                    if is_stop:
                        state.pending_client_algo_id = client_id
                        state.protective_order_id = None
                    else:
                        state.pending_take_profit_client_algo_id = client_id
                        state.take_profit_order_id = None
                    logger.warning(
                        "FLOW_PROTECTION_TERMINAL_REPLACEMENT symbol=%s type=%s old_client_algo_id=%s "
                        "new_client_algo_id=%s terminal_status=%s",
                        symbol, kind, old_client_id, client_id, candidate_status,
                    )
                    candidate = None
            if candidate is None:
                if trigger is None:
                    raise BinanceDemoError(
                        "Saved TP trigger is unavailable and no existing TP was found; "
                        "refusing to invent a potentially fee-negative recovery target."
                    )
                # Recheck immediately before the exchange POST. Binance may
                # have filled the sibling conditional since the initial check.
                if not await position_is_open():
                    raise _FlowPositionFlatDuringProtectionRecovery(
                        f"{symbol} became flat before {kind} recovery submission."
                    )
                self.client.validate_protective_order_params(
                    symbol=symbol, side=close_side, position_side=position_side,
                    order_type=kind, entry_price=entry, stop_price=trigger,
                    client_order_id=client_id)
                try:
                    if is_stop:
                        candidate = await self.client.place_stop_loss(
                            symbol=symbol, side=close_side, position_side=position_side,
                            entry_price=entry, stop_price=trigger, client_order_id=client_id)
                    else:
                        candidate = await self.client.place_take_profit(
                            symbol=symbol, side=close_side, position_side=position_side,
                            entry_price=entry, stop_price=trigger, client_order_id=client_id)
                except Exception as submit_error:
                    # A lost ACK or Binance -4116 duplicate clientAlgoId is not
                    # permission to rotate the ID or submit a sibling duplicate.
                    # Resolve the exact stable clientAlgoId (single lookup itself
                    # falls back to bounded Binance Algo history) before retrying.
                    try:
                        candidate = await self.client.get_algo_order(
                            symbol=symbol, client_algo_id=client_id)
                    except Exception as lookup_error:
                        raise BinanceDemoError(
                            f"{kind} submit outcome is uncertain for clientAlgoId={client_id}; "
                            f"submit={type(submit_error).__name__}: {str(submit_error)[:180]}; "
                            f"lookup={type(lookup_error).__name__}: {str(lookup_error)[:180]}. "
                            "Stable ID retained; no replacement ID was generated."
                        ) from submit_error
            if trigger is None:
                try:
                    trigger = float(candidate.get("stopPrice"))
                except (TypeError, ValueError, OverflowError) as exc:
                    raise BinanceDemoError(
                        f"{kind} exists but its trigger price is unavailable; refusing to mark it verified."
                    ) from exc
                if not math.isfinite(trigger) or trigger <= 0:
                    raise BinanceDemoError(f"{kind} has an invalid recovered trigger price.")
                if is_stop:
                    state.protective_trigger = trigger
                else:
                    state.take_profit_trigger = trigger
            verified = await self.client.verify_protective_algo_order(
                symbol=symbol, algo_id=candidate.get("orderId"),
                client_algo_id=(candidate.get("clientAlgoId") or candidate.get("clientOrderId") or client_id),
                expected_side=close_side, expected_type=kind, expected_trigger=trigger)
            verified_id = str(verified.get("orderId") or "")
            if not verified_id:
                raise BinanceDemoError(f"{kind} did not return a verified Binance Algo ID.")
            return verified_id

        state.protection_status = "PAIR_RECONCILIATION_IN_PROGRESS"
        state.protection_error = None

        # SL and TP recovery must run concurrently. Sequential repair allowed a
        # fast WOOUSDT position to hit its stop before the SL request was sent,
        # while the TP request waited behind the SL lookup/verification path.
        sl_result, tp_result = await asyncio.gather(
            ensure_leg(
                "STOP_MARKET", float(state.protective_trigger),
                state.protective_order_id, state.pending_client_algo_id),
            ensure_leg(
                "TAKE_PROFIT_MARKET",
                (float(state.take_profit_trigger) if state.take_profit_trigger is not None else None),
                state.take_profit_order_id, state.pending_take_profit_client_algo_id),
            return_exceptions=True,
        )
        # A flat-position result is not a protection failure and must not
        # enter the bounded retry loop. Binance position reconciliation owns
        # exit attribution and sibling-order cleanup from this point.
        flat_result = next((result for result in (sl_result, tp_result)
                            if isinstance(result, _FlowPositionFlatDuringProtectionRecovery)), None)
        if flat_result is not None:
            state.protection_status = "POSITION_FLAT_NO_PROTECTION_REPAIR"
            state.protection_error = None
            self.symbol_state.setdefault(symbol, {}).update({
                "protection_status": state.protection_status,
                "reason": "Position became flat during recovery; no further protection legs will be submitted.",
            })
            logger.info("FLOW_PROTECTION_REPAIR_ABORTED_POSITION_FLAT symbol=%s detail=%s",
                        symbol, str(flat_result)[:160])
            await self._persist_exit_state_best_effort(symbol, state)
            return

        errors = []
        if isinstance(sl_result, Exception):
            errors.append(f"SL: {type(sl_result).__name__}: {str(sl_result)[:160]}")
        else:
            state.protective_order_id = str(sl_result)
            state.pending_client_algo_id = None
        if isinstance(tp_result, Exception):
            errors.append(f"TP: {type(tp_result).__name__}: {str(tp_result)[:160]}")
        else:
            state.take_profit_order_id = str(tp_result)
            state.pending_take_profit_client_algo_id = None
        if errors:
            state.protection_status = "PAIR_RECONCILIATION_REQUIRED"
            state.protection_error = " | ".join(errors)[:400]
            await self._persist_exit_state_best_effort(symbol, state)
            raise BinanceDemoError(state.protection_error)
        state.protection_status = "PROTECTED"
        state.protection_error = None
        await self._persist_exit_state(symbol, state)
        self.symbol_state.setdefault(symbol, {}).update({
            "pair_status": "ENTRY_AND_PROTECTION_VERIFIED",
            "protection_status": "PROTECTED",
            "protective_stop_verified": True,
            "take_profit_verified": True,
            "entry_blocked": False,
            "reason": "Both Binance protective Algo orders verified after reconciliation.",
        })
        logger.info("FLOW_PAIRED_PROTECTION_RECONCILED symbol=%s sl=%s tp=%s",
                    symbol, state.protective_order_id, state.take_profit_order_id)

    async def _manage_open_position(self, symbol: str, position_row: dict, data: dict, ui_state: dict):
        """Manage an open Demo position independently from entry-signal evaluation."""
        try:
            amount = float(position_row.get("positionAmt", 0))
            entry = float(position_row.get("entryPrice", 0))
            quantity = abs(amount)
            side = "BUY" if amount > 0 else "SELL"
            if not amount or entry <= 0 or quantity <= 0:
                return
            exit_state = self.exit_states.get(symbol)
            if exit_state is None or exit_state.side != side or not math.isclose(exit_state.entry_price, entry, rel_tol=1e-6):
                exit_state = MomentumExitState(
                    symbol=symbol, side=side, entry_price=entry, quantity=quantity,
                    peak_price=entry, trough_price=entry, created_at_ms=int(time.time()*1000),
                )
                self.exit_states[symbol] = exit_state
                exit_state.samples.append((int(data.get("captured_at_ms") or time.time()*1000), float(data.get("price") or data.get("mid_price") or entry)))
            else:
                exit_state.quantity = quantity
            if exit_state.strategy_id == "INDEPENDENT_FLOW":
                if self.no_protective_stops_test:
                    ui_state.update({
                        "exit_status": "PROTECTION_REQUIRED_ENGINE_MUST_STOP",
                        "protection_mode": "PROTECTION_REQUIRED",
                        "protection_status": "PROTECTION_REQUIRED",
                        "protective_stop_verified": False, "take_profit_verified": False,
                        "entry_blocked": False,
                    })
                    return
                result = self.percentage_bracket_executor.status()
                latest = next((item for item in reversed(result.get("recent_results", []))
                               if item.get("symbol") == symbol), None)
                if latest:
                    ui_state.update({
                        "exit_status": latest.get("status"),
                        "protection_status": latest.get("status"),
                        "protection_mode": "INDEPENDENT_PERCENTAGE_ALGO_EXECUTOR",
                        "protective_stop_enabled": bool(latest.get("sl_verified")),
                        "protective_stop_verified": bool(latest.get("sl_verified")),
                        "take_profit_enabled": bool(latest.get("tp_verified")),
                        "take_profit_verified": bool(latest.get("tp_verified")),
                        "protective_stop_price": latest.get("sl_trigger"),
                        "take_profit_price": latest.get("tp_trigger"),
                        "sl_tp_executor_result": latest,
                        "entry_blocked": False,
                        "exit_error": latest.get("error"),
                    })
                elif exit_state.protection_status in {"PROTECTED", "PROTECTED_FROM_EXCHANGE"}:
                    # Read-only compatibility for a legacy Flow pair recovered from
                    # Binance. New fills always have a result in the independent executor.
                    ui_state.update({
                        "exit_status": "MONITORING_PAIRED_BRACKET",
                        "protection_status": exit_state.protection_status,
                        "protection_mode": "EXCHANGE_PAIRED_TP_SL",
                        "protective_stop_verified": bool(exit_state.protective_order_id),
                        "take_profit_verified": bool(exit_state.take_profit_order_id),
                        "protective_stop_price": exit_state.protective_trigger,
                        "take_profit_price": exit_state.take_profit_trigger,
                        "entry_blocked": False,
                    })
                elif exit_state.protection_status not in {"UNPROTECTED", "PENDING"}:
                    ui_state.update({
                        "exit_status": "PROTECTION_VERIFICATION_FAILED_NO_RETRY",
                        "protection_status": exit_state.protection_status,
                        "protection_mode": "INDEPENDENT_PERCENTAGE_ALGO_EXECUTOR",
                        "protective_stop_verified": bool(exit_state.protective_order_id),
                        "take_profit_verified": bool(exit_state.take_profit_order_id),
                        "entry_blocked": False,
                        "exit_error": exit_state.protection_error,
                    })
                else:
                    ui_state.update({
                        "exit_status": "INDEPENDENT_SLTP_RESULT_NOT_AVAILABLE",
                        "protection_status": "UNVERIFIED",
                        "protection_mode": "INDEPENDENT_PERCENTAGE_ALGO_EXECUTOR",
                        "protective_stop_verified": False, "take_profit_verified": False,
                        "entry_blocked": False,
                    })
                return
            if not self.protective_orders_enabled:
                ui_state.update({
                    "exit_status": "PROTECTIVE_ORDERS_DISABLED_BY_OPERATOR",
                    "protection_mode": "OPERATOR_DISABLED",
                    "protection_status": "DISABLED_BY_OPERATOR",
                    "protective_stop_enabled": False,
                    "protective_stop_verified": False,
                    "take_profit_enabled": False,
                    "take_profit_verified": False,
                    "entry_blocked": False,
                })
                return
            if self.no_protective_stops_test:
                # Paired brackets are mandatory for this strategy. Research mode
                # cannot silently fall back to software-only exits.
                ui_state.update({
                    "protection_mode": "PROTECTION_REQUIRED",
                    "protective_stop_enabled": False,
                    "protective_stop_verified": False,
                    "take_profit_enabled": False,
                    "take_profit_verified": False,
                    "entry_blocked": False,
                    "exit_status": "PROTECTION_REQUIRED_ENGINE_MUST_STOP",
                })
                return
            else:
                # Protection verification is a one-time action performed by the
                # paired-entry submit path. Recovered positions are verified once
                # by startup exchange recovery. Position monitoring must never
                # query Algo orders again or attempt repair/replacement.
                verified_states = {"PROTECTED", "PROTECTED_FROM_EXCHANGE"}
                if (
                    exit_state.protection_status not in verified_states
                    or not exit_state.protective_order_id
                    or not exit_state.take_profit_order_id
                ):
                    ui_state.update({
                        "exit_status": "PROTECTION_VERIFICATION_FAILED_NO_RETRY",
                        "protection_status": exit_state.protection_status or "UNVERIFIED",
                        "protective_stop_enabled": True,
                        "protective_stop_verified": bool(exit_state.protective_order_id),
                        "take_profit_enabled": True,
                        "take_profit_verified": bool(exit_state.take_profit_order_id),
                        "entry_blocked": False,
                        "protection_recovery": "DISABLED_NO_RETRY",
                        "exit_error": exit_state.protection_error or "Initial one-time Binance protection verification did not confirm both legs; Flow will not retry or modify either order.",
                    })
                    return
            price = float(data.get("price") or data.get("mid_price") or position_row.get("markPrice") or 0)
            # Exits are now exchange-hosted fixed bracket orders only. Do not
            # run dynamic TP, trailing-profit, or momentum-weakening software exits.
            await self._persist_exit_state(symbol, exit_state)
            ui_state.update({
                "exit_status": "MONITORING_PAIRED_BRACKET",
                "protective_stop_price": exit_state.protective_trigger,
                "protective_stop_enabled": True,
                "protection_mode": "EXCHANGE_PAIRED_TP_SL",
                "protective_stop_verified": bool(exit_state.protective_order_id),
                "take_profit_enabled": True,
                "take_profit_verified": bool(exit_state.take_profit_order_id),
                "take_profit_price": exit_state.take_profit_trigger,
                "protection_status": exit_state.protection_status,
                "entry_blocked": False,
            })
        except Exception as exc:
            ui_state.update({"exit_status": "ERROR", "exit_error": str(exc)[:180]})
            logger.exception("Independent Flow exit management failed symbol=%s", symbol)

    async def _sync_exchange_trailing_stop(self, exit_state: MomentumExitState, current_price: float):
        """Tighten the exchange SL after fee-positive trailing arms; never widen it."""
        if not exit_state.trailing_armed or not exit_state.protective_order_id:
            return
        symbol, side = exit_state.symbol, exit_state.side
        filters = await self.order_service.get_symbol_filters(symbol)
        tick = Decimal(str(filters.get("price_tick", 0) or 0))
        if tick <= 0:
            raise BinanceDemoError("Cannot tighten Flow stop without a valid price tick.")
        # Use a fixed 0.10% giveback from the best favourable price, with a
        # 0.12% fee/buffer floor. The catastrophe stop can only move inward.
        if side == "BUY":
            raw = max(exit_state.entry_price * 1.0012, exit_state.peak_price * 0.999)
            trigger = float((Decimal(str(raw)) / tick).to_integral_value(rounding=ROUND_UP) * tick)
            improves = trigger > float(exit_state.protective_trigger or 0)
            valid_side = trigger < current_price
        else:
            raw = min(exit_state.entry_price * 0.9988, exit_state.trough_price * 1.001)
            trigger = float((Decimal(str(raw)) / tick).to_integral_value(rounding=ROUND_DOWN) * tick)
            improves = trigger < float(exit_state.protective_trigger or float("inf"))
            valid_side = trigger > current_price
        if not improves or not valid_side:
            return
        close_side = "SELL" if side == "BUY" else "BUY"
        position_side = "LONG" if side == "BUY" else "SHORT"
        client_id = exit_state.pending_client_algo_id or f"flowxsl{symbol[:8]}{int(time.time()*1000)%1000000000}"
        self.client.validate_protective_order_params(
            symbol=symbol, side=close_side, position_side=position_side,
            order_type="STOP_MARKET", entry_price=exit_state.entry_price,
            stop_price=trigger, client_order_id=client_id)
        exit_state.pending_client_algo_id = client_id
        await self._persist_exit_state(symbol, exit_state)
        try:
            placed = await self.client.get_algo_order(symbol=symbol, client_algo_id=client_id)
        except Exception as lookup_error:
            if "-2013" not in str(lookup_error) or "Order does not exist" not in str(lookup_error):
                raise BinanceDemoError("Trailing SL lookup uncertain; refusing duplicate submission.") from lookup_error
            placed = await self.client.place_stop_loss(
                symbol=symbol, side=close_side, position_side=position_side,
                entry_price=exit_state.entry_price, stop_price=trigger,
                client_order_id=client_id)
        verified = await self.client.verify_protective_algo_order(
            symbol=symbol, algo_id=placed.get("orderId"), client_algo_id=client_id,
            expected_side=close_side, expected_type="STOP_MARKET",
            expected_trigger=trigger)
        new_id = str(verified.get("orderId") or "")
        if not new_id:
            raise BinanceDemoError("Replacement trailing SL has no verifiable Algo ID.")
        old_id = exit_state.protective_order_id
        try:
            await self.client.cancel_algo_order(symbol=symbol, algo_id=old_id)
        except Exception:
            pass
        open_algos = await self.client.get_open_algo_orders(symbol=symbol)
        if any(str(row.get("orderId") or "") == str(old_id) for row in open_algos):
            exit_state.protection_status = "SL_REPLACEMENT_CLEANUP_REQUIRED"
            exit_state.protection_error = f"Previous SL {old_id} remains active."
            self.symbol_state.setdefault(symbol, {}).update({"entry_blocked": False,
                "pair_status": "SL_REPLACEMENT_CLEANUP_REQUIRED"})
            await self._persist_exit_state(symbol, exit_state)
            raise BinanceDemoError(exit_state.protection_error)
        exit_state.protective_order_id = new_id
        exit_state.protective_trigger = trigger
        exit_state.pending_client_algo_id = None
        exit_state.protection_status = "PROTECTED"
        exit_state.protection_error = None
        await self._persist_exit_state(symbol, exit_state)

    async def _sync_exchange_take_profit(self, exit_state: MomentumExitState):
        """Replace the exchange TP only after its successor is independently verified."""
        target = exit_state.target_price
        old_id = exit_state.take_profit_order_id
        old_trigger = exit_state.take_profit_trigger
        if target is None or not old_id or old_trigger is None:
            return
        symbol, side = exit_state.symbol, exit_state.side
        filters = await self.order_service.get_symbol_filters(symbol)
        tick = float(filters.get("price_tick", 0) or 0)
        if tick <= 0 or abs(float(target) - float(old_trigger)) < tick * 0.5:
            return
        # Momentum targets only ratchet outward. Reject any accidental widening
        # of protection in the adverse direction.
        if (side == "BUY" and target < old_trigger) or (side == "SELL" and target > old_trigger):
            return
        close_side = "SELL" if side == "BUY" else "BUY"
        position_side = "LONG" if side == "BUY" else "SHORT"
        client_id = exit_state.pending_take_profit_client_algo_id or f"flowxtp{symbol[:8]}{int(time.time()*1000)%1000000000}"
        self.client.validate_protective_order_params(
            symbol=symbol, side=close_side, position_side=position_side,
            order_type="TAKE_PROFIT_MARKET", entry_price=exit_state.entry_price,
            stop_price=float(target), client_order_id=client_id)
        exit_state.pending_take_profit_client_algo_id = client_id
        await self._persist_exit_state(symbol, exit_state)
        try:
            # Reuse the persisted clientAlgoId after a restart/uncertain attempt.
            placed = await self.client.get_algo_order(symbol=symbol, client_algo_id=client_id)
        except Exception as lookup_error:
            if "-2013" not in str(lookup_error) or "Order does not exist" not in str(lookup_error):
                raise BinanceDemoError("Replacement TP lookup is uncertain; refusing a duplicate submission.") from lookup_error
            placed = await self.client.place_take_profit(
                symbol=symbol, side=close_side, position_side=position_side,
                entry_price=exit_state.entry_price, stop_price=float(target),
                client_order_id=client_id)
        verified = await self.client.verify_protective_algo_order(
            symbol=symbol, algo_id=placed.get("orderId"), client_algo_id=client_id,
            expected_side=close_side, expected_type="TAKE_PROFIT_MARKET",
            expected_trigger=float(target))
        new_id = str(verified.get("orderId") or "")
        if not new_id:
            raise BinanceDemoError("Replacement TP was not assigned a verifiable Algo ID.")
        # The new target is live before the old target is cancelled. If cleanup
        # cannot be confirmed, retain both IDs and report the position-scoped issue; do not block new entries.
        try:
            await self.client.cancel_algo_order(symbol=symbol, algo_id=old_id)
        except Exception:
            pass
        open_algos = await self.client.get_open_algo_orders(symbol=symbol)
        if any(str(row.get("orderId") or "") == str(old_id) for row in open_algos):
            exit_state.protection_status = "TP_REPLACEMENT_CLEANUP_REQUIRED"
            exit_state.protection_error = f"Old TP {old_id} remains active after replacement."
            self.symbol_state.setdefault(symbol, {}).update({"entry_blocked": False,
                "pair_status": "TP_REPLACEMENT_CLEANUP_REQUIRED"})
            await self._persist_exit_state(symbol, exit_state)
            raise BinanceDemoError(exit_state.protection_error)
        exit_state.take_profit_order_id = new_id
        exit_state.take_profit_trigger = float(target)
        exit_state.pending_take_profit_client_algo_id = None
        exit_state.protection_status = "PROTECTED"
        exit_state.protection_error = None
        await self._persist_exit_state(symbol, exit_state)

    async def _ensure_exchange_protection(self, exit_state: MomentumExitState):
        """Install and verify an exchange-hosted catastrophe stop before monitoring exits."""
        symbol, side, entry = exit_state.symbol, exit_state.side, exit_state.entry_price
        open_algos = await self.client.get_open_algo_orders(symbol=symbol)
        close_side = "SELL" if side == "BUY" else "BUY"
        for row in open_algos:
            client_id_existing = str(row.get("clientOrderId") or row.get("clientAlgoId") or "")
            owned_by_this_position = (
                bool(exit_state.pending_client_algo_id)
                and client_id_existing == exit_state.pending_client_algo_id
            ) or (
                bool(exit_state.protective_order_id)
                and str(row.get("orderId") or "") == str(exit_state.protective_order_id)
            )
            if (owned_by_this_position
                and client_id_existing.startswith("flowx")
                and str(row.get("type", "")).upper() == "STOP_MARKET"
                and str(row.get("side", "")).upper() == close_side
                and str(row.get("closePosition", "")).lower() == "true"):
                trigger = float(row.get("stopPrice") or row.get("triggerPrice") or 0)
                if trigger > 0:
                    verified = await self.client.verify_protective_algo_order(
                        symbol=symbol, algo_id=row.get("orderId"),
                        client_algo_id=client_id_existing,
                        expected_side=close_side, expected_type="STOP_MARKET",
                        expected_trigger=trigger,
                    )
                    exit_state.protective_order_id = str(verified.get("orderId"))
                    exit_state.protective_trigger = trigger
                    exit_state.protection_status = "PROTECTED"
                    exit_state.protection_error = None
                    await self._persist_exit_state(symbol, exit_state)
                    return
        filters = await self.order_service.get_symbol_filters(symbol)
        prices = [float(item[1]) for item in exit_state.samples]
        trigger = calculate_emergency_stop(
            side=side, entry_price=entry, recent_prices=prices,
            price_tick=float(filters.get("price_tick", 0)),
        )
        client_id = exit_state.pending_client_algo_id or f"flowx{symbol[:8]}{int(time.time()*1000)%1000000000}"
        exit_state.pending_client_algo_id = client_id
        exit_state.protective_trigger = trigger
        exit_state.protection_status = "SUBMISSION_PENDING"
        await self._persist_exit_state(symbol, exit_state)
        order = await self.client.place_stop_loss(
            symbol=symbol, side=close_side,
            position_side="LONG" if side == "BUY" else "SHORT",
            entry_price=entry, stop_price=trigger, client_order_id=client_id,
        )
        exit_state.protective_order_id = str(order.get("orderId"))
        verified = await self.client.verify_protective_algo_order(
            symbol=symbol, algo_id=order.get("orderId"),
            client_algo_id=order.get("clientOrderId") or client_id,
            expected_side=close_side, expected_type="STOP_MARKET",
            expected_trigger=trigger,
        )
        exit_state.protective_order_id = str(verified.get("orderId"))
        exit_state.protective_trigger = trigger
        exit_state.pending_client_algo_id = None
        exit_state.protection_status = "PROTECTED"
        exit_state.protection_error = None
        await self._persist_exit_state(symbol, exit_state)
        logger.info("FLOW_EXIT_PROTECTION_VERIFIED symbol=%s trigger=%s algo_id=%s", symbol, trigger, exit_state.protective_order_id)

    async def _close_managed_position(self, exit_state: MomentumExitState, reason: str, price: float, ui_state: dict):
        """Close only the currently open quantity using reduceOnly, then verify flat."""
        symbol, side = exit_state.symbol, exit_state.side
        close_side = "SELL" if side == "BUY" else "BUY"
        # Cancel both sibling conditionals before a software reduce-only exit.
        for algo_id in (exit_state.protective_order_id, exit_state.take_profit_order_id):
            if not algo_id:
                continue
            try:
                await self.client.cancel_algo_order(symbol=symbol, algo_id=algo_id)
            except Exception:
                # Continue to authoritative open-order verification below;
                # cancellation transport errors are not proof of failure.
                pass
            open_algos = await self.client.get_open_algo_orders(symbol=symbol)
            if any(str(row.get("orderId") or "") == str(algo_id) for row in open_algos):
                raise BinanceDemoError(
                    f"Cannot safely submit software exit while protective sibling {algo_id} remains active."
                )
        positions = await self.client.get_position_risk(symbol=symbol)
        current = next((row for row in positions if str(row.get("symbol", "")).upper() == symbol), None)
        amount = float((current or {}).get("positionAmt", 0) or 0)
        if not amount:
            self.exit_states.pop(symbol, None)
            ui_state.update({"exit_status": "CLOSED", "exit_reason": reason, "exit_verified": True})
            return
        if (amount > 0) != (side == "BUY"):
            raise BinanceDemoError("Position direction changed before exit; refusing an unsafe close.")
        quantity = abs(amount)
        client_id = exit_state.pending_close_client_order_id or f"flowc{symbol[:8]}{int(time.time()*1000)%1000000000}"
        exit_state.pending_close_client_order_id = client_id
        await self._persist_exit_state(symbol, exit_state)
        try:
            response = await self.client.close_position_market_order(
                symbol=symbol, position_side="LONG" if side == "BUY" else "SHORT",
                side=close_side, quantity=quantity, client_order_id=client_id,
            )
        except Exception as close_error:
            # Market-order POST may have reached Binance even if its response was
            # lost. Resolve the same client ID before ever creating another close.
            try:
                response = await self.client.get_order(symbol=symbol, client_order_id=client_id)
            except Exception as lookup_error:
                ui_state.update({
                    "exit_status": "CLOSE_ACK_UNCERTAIN",
                    "exit_error": f"{type(close_error).__name__}: {str(close_error)[:120]} | lookup: {type(lookup_error).__name__}: {str(lookup_error)[:120]}",
                })
                await self._persist_exit_state(symbol, exit_state)
                return
        if str(response.get("status", "")).upper() not in {"FILLED", "PARTIALLY_FILLED"}:
            raise BinanceDemoError(f"Exit market order was not confirmed filled: {response.get('status')}")
        after = await self.client.get_position_risk(symbol=symbol)
        remaining = next((row for row in after if str(row.get("symbol", "")).upper() == symbol), None)
        remaining_amount = float((remaining or {}).get("positionAmt", 0) or 0)
        if remaining_amount:
            raise BinanceDemoError(f"Exit was submitted but position remains open with quantity {abs(remaining_amount)}.")
        exit_state.pending_close_client_order_id = None
        self.exit_states.pop(symbol, None)
        owned = self.owned_positions.get(symbol) or {}
        order_id = str(owned.get("order_id") or "")
        exit_at_ms = int(time.time() * 1000)
        actual_exit_commission = 0.0
        actual_exit_realized_pnl = 0.0
        trade_fill_rows = []
        try:
            if response.get("orderId") is not None:
                trade_fill_rows = await self.client.get_user_trades(
                    symbol=symbol, order_id=response.get("orderId"), limit=1000)
                actual_exit_commission = sum(float(row.get("commission") or 0) for row in trade_fill_rows)
                actual_exit_realized_pnl = sum(float(row.get("realizedPnl") or 0) for row in trade_fill_rows)
        except Exception as trade_error:
            logger.warning("FLOW_EXIT_FILL_RECONCILIATION_PENDING symbol=%s order_id=%s error=%s",
                           symbol, response.get("orderId"), str(trade_error)[:180])
        exit_metadata = {
            "exit_reason": str(reason or "UNKNOWN"),
            "exit_reason_source": "FLOW_MOMENTUM_EXIT",
            "exit_order_id": str(response.get("orderId") or ""),
            "exit_client_order_id": client_id,
            "exit_price": float(response.get("avgPrice") or price),
            "exit_decision_price": float(price),
            "exit_at_ms": exit_at_ms,
            "actual_exit_commission_usdt": actual_exit_commission,
            "actual_exit_realized_pnl_usdt": actual_exit_realized_pnl,
            "exit_trade_fill_count": len(trade_fill_rows),
            "exit_trade_fills_reconciled": bool(trade_fill_rows),
            "emergency_stop_price": exit_state.protective_trigger if not self.no_protective_stops_test else None,
            "protection_mode": "DELIBERATELY_DISABLED_FOR_DEMO_TEST" if self.no_protective_stops_test else "EXCHANGE_PROTECTIVE_STOP_ENABLED",
            "dynamic_target_price": exit_state.target_price,
            "trailing_armed": bool(exit_state.trailing_armed),
            "peak_price": float(exit_state.peak_price),
            "trough_price": float(exit_state.trough_price),
        }
        # Exit fill details above are fetched directly from Binance userTrades.
        # Historical reporting reads Binance fills and income history.
        was_open = symbol in self.open_positions
        self.open_positions.pop(symbol, None)
        self.exit_count += 1
        if was_open:
            self._roll_metrics_day()
            self.positions_closed_today += 1
        ui_state.update({
            "exit_status": "CLOSED", "exit_reason": reason, "exit_verified": True,
            "exit_order_id": response.get("orderId"), "exit_price": response.get("avgPrice") or price,
            "exit_at_ms": int(time.time()*1000),
        })
        logger.info("FLOW_EXIT_FILLED symbol=%s side=%s reason=%s order_id=%s", symbol, side, reason, response.get("orderId"))

    def status(self) -> dict[str, Any]:
        return {
            "running": self.running, "environment": "BINANCE_FUTURES_DEMO",
            "runtime_mode": "SHADOW_ONLY" if self.shadow_only else "DEMO_EXECUTION" if self.running else "STOPPED",
            "shadow_only": self.shadow_only,
            "order_submission_enabled": self.running and not self.shadow_only,
            "stage4_worker_count": 0,
            "position_mode": "ONE_WAY", "watchlist": list(self.watchlist),
            "margin_usdt": self.margin_usdt, "leverage": self.leverage,
            "notional_per_trade_usdt": self.margin_usdt * self.leverage,
            "percentage_sl_tp_executor": self.percentage_bracket_executor.status(),
            "symbols": [dict(self.symbol_state.get(s, {"symbol": s})) for s in self.watchlist],
            "open_positions": [dict(v) for v in self.open_positions.values()],
            "execution_count": self.execution_count, "exit_count": self.exit_count, "last_cycle_ms": self.last_cycle_ms,
            "total_positions": self.metrics_24h.get("identified", 0),
            "positions_taken_today": self.metrics_24h.get("taken", 0),
            "positions_closed_today": self.metrics_24h.get("closed", 0),
            "positions_identified_24h": self.metrics_24h.get("identified", 0),
            "positions_taken_24h": self.metrics_24h.get("taken", 0),
            "positions_closed_24h": self.metrics_24h.get("closed", 0),
            "total_open_positions": len(self.owned_positions),
            "metrics_window": "24h",
            "position_stream_connected": bool(self.user_stream and self.user_stream.connected),
            "persistence_error": self.persistence_error,
            "config_source": self.config_source,
            "config_source": self.config_source,
            "exchange_recovery": dict(self.exchange_recovery_status),
            "last_error": self.last_error, "take_profit_enabled": True, "momentum_exit_enabled": True,
            "exchange_protective_exit_enabled": not self.no_protective_stops_test,
            "stop_loss_enabled": not self.no_protective_stops_test,
            "protection_mode": "DELIBERATELY_DISABLED_FOR_DEMO_TEST" if self.no_protective_stops_test else "EXCHANGE_PROTECTIVE_STOP_ENABLED",
            "no_protective_stops_test": self.no_protective_stops_test,
            "momentum_survival_connection": {
                "configured": bool(self.momentum_worker_url and self.momentum_worker_token),
                "gate_enabled": self.momentum_gate_enabled,
                "cached_assessments": len(self.momentum_cache),
                "refresh_pending": len(self.momentum_refresh_pending),
                "requests": self.momentum_worker_requests,
                "successes": self.momentum_worker_successes,
                "failures": self.momentum_worker_failures,
                "execution_waits_for_worker": False,
            },
            "existing_nine_layer_engine_connected": False,
            "selected_strategy_id": self.selected_strategy_id,
            "strategy_options": ["INDEPENDENT_FLOW", "FIVE_EQUATION"],
            "strategy_switch_scope": "NEW_ENTRIES_ONLY",
        }

    async def close(self):
        await self.stop()
        for monitor in list(self.monitors.values()):
            await monitor.stop()
        self.monitors.clear()
