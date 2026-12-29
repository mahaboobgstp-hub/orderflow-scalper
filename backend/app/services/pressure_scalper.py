"""Independent order-book pressure scalper research/runtime.

This module is isolated from the nine-layer engine. It observes a maximum of ten
Binance USD-M Futures Demo symbols, combining synchronized depth with aggTrade
aggressor flow. Order execution is deliberately fail-closed until the dedicated
strategy risk/protection coordinator is certified.
"""
from __future__ import annotations

import asyncio
import hashlib
import math
import time
from collections import deque
from typing import Any

import httpx
from fastapi import APIRouter, Header, HTTPException
from app.services.operator_control import _auth as control_auth
from pydantic import BaseModel, Field
from app.execution.risk_ledger import RiskLimits

from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder

router = APIRouter(prefix="/api/pressure-scalper", tags=["pressure-scalper"])
DEMO_REST = "https://demo-fapi.binance.com"


def calculate_book_imbalance(bids: list, asks: list, levels: int = 10) -> dict[str, float]:
    """Quote-notional imbalance from synchronized resting depth, not trade flow."""
    bid_quote = sum(float(row[0]) * float(row[1]) for row in bids[:levels])
    ask_quote = sum(float(row[0]) * float(row[1]) for row in asks[:levels])
    total = bid_quote + ask_quote
    return {
        "bid_quote": bid_quote,
        "ask_quote": ask_quote,
        "bid_share": bid_quote / total if total else 0.5,
        "ask_share": ask_quote / total if total else 0.5,
        "imbalance": (bid_quote - ask_quote) / total if total else 0.0,
    }


def trade_delta(trades: list[dict[str, Any]]) -> dict[str, float]:
    """Signed quote-volume delta; m=true means buyer was maker, hence seller taker."""
    buy_quote = 0.0
    sell_quote = 0.0
    for trade in trades:
        try:
            quote = float(trade["p"]) * float(trade["q"])
            if quote <= 0:
                continue
            if trade.get("m") is True:
                sell_quote += quote
            else:
                buy_quote += quote
        except (KeyError, TypeError, ValueError):
            continue
    total = buy_quote + sell_quote
    return {
        "buy_quote": buy_quote,
        "sell_quote": sell_quote,
        "delta_quote": buy_quote - sell_quote,
        "delta_ratio": (buy_quote - sell_quote) / total if total else 0.0,
        "total_quote": total,
    }


class PressureSettings(BaseModel):
    max_symbols: int = Field(default=10, ge=1, le=10)
    depth_levels: int = Field(default=10, ge=1, le=50)
    imbalance_threshold: float = Field(default=0.20, gt=0, lt=1)
    delta_threshold: float = Field(default=0.20, gt=0, lt=1)
    min_trade_quote_usdt: float = Field(default=1000, ge=0)
    min_24h_quote_volume_usdt: float = Field(default=5000000, ge=0)
    persistence_samples: int = Field(default=3, ge=1, le=20)
    persistence_seconds: float = Field(default=0.5, ge=0.1, le=3.0)
    sample_window_seconds: float = Field(default=3.0, ge=0.5, le=15)
    auto_execution_enabled: bool = False
    leverage: int = Field(default=5, ge=1, le=20)
    margin_allocation_pct: float = Field(default=1.0, gt=0, le=10)
    max_slippage_pct: float = Field(default=0.25, gt=0, le=2)
    take_profit_roi_pct: float | None = Field(default=None, gt=0, le=100)
    stop_loss_roi_pct: float | None = Field(default=None, gt=0, le=100)
    trailing_activation_roi_pct: float | None = Field(default=None, gt=0, le=100)
    trailing_stop_roi_pct: float | None = Field(default=None, gt=0, le=100)




def roi_to_price_move_pct(roi_pct: float, leverage: int) -> float:
    """Convert leveraged position ROI to underlying price movement percentage."""
    roi, lev = float(roi_pct), int(leverage)
    if not math.isfinite(roi) or roi <= 0 or lev < 1 or lev > 20:
        raise ValueError("ROI must be positive and leverage must be between 1 and 20.")
    return roi / lev


def evaluate_position_exit(
    position_side: str,
    current_roi_pct: float,
    peak_roi_pct: float,
    pressure_side: str,
    pressure_confirmed: bool,
    settings: PressureSettings,
) -> dict[str, Any]:
    """Evaluate strategy exits in leveraged-position ROI units.

    The caller must supply exchange-authoritative position ROI and confirmed
    pressure state. This function decides only; it never submits an order.
    """
    side = str(position_side or "").upper()
    pressure = str(pressure_side or "").upper()
    if side not in {"BUY", "SELL"}:
        return {"exit": False, "reason": "INVALID_POSITION_SIDE", "peak_roi_pct": peak_roi_pct}
    current = float(current_roi_pct)
    peak = max(float(peak_roi_pct), current)
    if settings.stop_loss_roi_pct is not None and current <= -settings.stop_loss_roi_pct:
        return {"exit": True, "reason": "STOP_LOSS", "peak_roi_pct": peak}
    if settings.take_profit_roi_pct is not None and current >= settings.take_profit_roi_pct:
        return {"exit": True, "reason": "TAKE_PROFIT", "peak_roi_pct": peak}
    activation = settings.trailing_activation_roi_pct
    distance = settings.trailing_stop_roi_pct
    if activation is not None and distance is not None and peak >= activation and current <= peak - distance:
        return {"exit": True, "reason": "TRAILING_STOP", "peak_roi_pct": peak}
    opposite = "SELL" if side == "BUY" else "BUY"
    if pressure_confirmed and pressure == opposite:
        return {"exit": True, "reason": "CONFIRMED_PRESSURE_REVERSAL", "peak_roi_pct": peak}
    return {"exit": False, "reason": "HOLD", "peak_roi_pct": peak}

class PressureScalperService:
    def __init__(self):
        self.settings = PressureSettings()
        self.books: dict[str, dict[str, Any]] = {}
        self.trades: dict[str, deque] = {}
        self.signals: dict[str, dict[str, Any]] = {}
        self.persistence: dict[str, deque] = {}
        self.pressure_since_ms: dict[str, int] = {}
        self.symbols: list[str] = []
        self.running = False
        self.last_scan_at_ms: int | None = None
        self.last_error: str | None = None
        self.feeder: MultiSymbolOrderBookFeeder | None = None
        self._lock = asyncio.Lock()
        self._execution_lock = asyncio.Lock()
        self.order_service = None
        self.risk_ledger = None
        self.execution_storage_ready = False
        self.server_execution_enabled = False
        self._position_peak_roi: dict[str, float] = {}
        self._manager_task: asyncio.Task | None = None
        self._action_tasks: set[asyncio.Task] = set()
        self._pending_symbols: set[str] = set()
        self.execution_events: deque = deque(maxlen=200)

    def configure_execution(self, *, order_service, risk_ledger, storage_ready: bool, server_execution_enabled: bool):
        self.order_service = order_service
        self.risk_ledger = risk_ledger
        self.execution_storage_ready = bool(storage_ready)
        self.server_execution_enabled = bool(server_execution_enabled)

    def _schedule_action(self, symbol: str):
        if not self.running or not self.settings.auto_execution_enabled or symbol in self._pending_symbols:
            return
        try:
            self._pending_symbols.add(symbol)
            task = asyncio.create_task(self._run_symbol_action(symbol))
            self._action_tasks.add(task)
            task.add_done_callback(self._action_tasks.discard)
        except RuntimeError:
            self._pending_symbols.discard(symbol)
            self.last_error = "NO_ACTIVE_EVENT_LOOP_FOR_PRESSURE_EXECUTION"

    async def _run_symbol_action(self, symbol: str):
        try:
            await self._handle_symbol_action(symbol)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.last_error = f"EXECUTION:{type(exc).__name__}:{str(exc)[:180]}"
            self._event("EXECUTION_ERROR", symbol=symbol, error=self.last_error)
        finally:
            self._pending_symbols.discard(symbol)

    def _event(self, event: str, **details):
        self.execution_events.append({"event": event, "at_ms": int(time.time() * 1000), **details})

    async def _handle_symbol_action(self, symbol: str):
        async with self._execution_lock:
            if not self.running or not self.settings.auto_execution_enabled:
                return
            if not self._execution_ready():
                self.last_error = "AUTO_EXECUTION_BLOCKED_BY_CONFIGURATION_OR_SAFETY_GATE"
                return
            rows = self.risk_ledger.get_open_positions()
            open_rows = [row for row in rows if str(row.get("status", "")).upper() == "OPEN" and str(row.get("execution_mode") or "").upper() == "PRESSURE_SCALPER_DEMO"]
            current = next((row for row in open_rows if str(row.get("symbol", "")).upper() == symbol), None)
            signal = self.signals.get(symbol) or {}
            if current:
                if signal.get("confirmed") and signal.get("side") != current.get("side"):
                    await self._close_position(current, "CONFIRMED_PRESSURE_REVERSAL")
                return
            if len(open_rows) >= 3 or not signal.get("confirmed") or signal.get("side") not in {"BUY", "SELL"}:
                return
            await self._enter_position(signal, open_rows)

    def _execution_ready(self) -> bool:
        trailing_values = (self.settings.trailing_activation_roi_pct, self.settings.trailing_stop_roi_pct)
        leverage = max(1, int(self.settings.leverage))
        trailing_pair_valid = (
            all(value is None for value in trailing_values)
            or (
                all(value is not None for value in trailing_values)
                and 0.1 <= float(self.settings.trailing_stop_roi_pct) / leverage <= 5.0
                and float(self.settings.trailing_activation_roi_pct) / leverage < 100.0
            )
        )
        protective_geometry_valid = (
            self.settings.stop_loss_roi_pct is not None
            and self.settings.take_profit_roi_pct is not None
            and 0 < float(self.settings.stop_loss_roi_pct) / leverage < 50.0
            and 0 < float(self.settings.take_profit_roi_pct) / leverage < 100.0
        )
        return bool(
            self.order_service is not None and self.risk_ledger is not None
            and self.execution_storage_ready and self.server_execution_enabled
            and getattr(getattr(self.order_service, "client", None), "base_url", "") == DEMO_REST
            and self.settings.auto_execution_enabled
            and protective_geometry_valid
            and trailing_pair_valid
        )

    async def _enter_position(self, signal: dict[str, Any], open_rows: list[dict]):
        symbol = str(signal.get("symbol", "")).upper()
        side = str(signal.get("side", "")).upper()
        client = self.order_service.client
        if any(str(row.get("symbol", "")).upper() == symbol for row in open_rows):
            return
        kill = self.risk_ledger.kill_switch_status()
        if kill.get("active") is not False:
            self._event("ENTRY_BLOCKED", symbol=symbol, reason="PERSISTENT_RISK_HALT_ACTIVE")
            return
        if self.risk_ledger.get_reservation is None:
            return
        quote, filters, account = await asyncio.wait_for(asyncio.gather(
            client.get_book_ticker(symbol, timeout_seconds=1.5),
            self.order_service.get_symbol_filters(symbol),
            client.get_account(),
        ), timeout=2.5)
        equity = float(account.get("totalWalletBalance", 0))
        available = float(account.get("availableBalance", 0))
        entry = float(quote.get("askPrice" if side == "BUY" else "bidPrice", 0))
        if not all(math.isfinite(value) and value > 0 for value in (equity, available, entry)):
            raise RuntimeError("VERIFIED_DEMO_EQUITY_AVAILABLE_BALANCE_OR_EXECUTABLE_QUOTE_MISSING")
        margin = available * self.settings.margin_allocation_pct / 100.0
        requested_notional = margin * self.settings.leverage
        bracket = await client.get_leverage_bracket_for_notional(symbol=symbol, notional=requested_notional)
        leverage = min(int(self.settings.leverage), int(bracket.get("max_leverage", 1)))
        if leverage < 1:
            raise RuntimeError("NO_VALID_BINANCE_LEVERAGE_TIER")
        margin = available * self.settings.margin_allocation_pct / 100.0
        notional = margin * leverage
        step = float(filters.get("quantity_step", 0))
        if step <= 0:
            raise RuntimeError("BINANCE_MARKET_QUANTITY_STEP_UNAVAILABLE")
        quantity = math.floor((notional / entry) / step) * step
        if quantity < float(filters.get("min_quantity", 0)) or quantity * entry < float(filters.get("min_notional", 0)):
            raise RuntimeError("PRESSURE_SCALPER_ORDER_BELOW_BINANCE_MINIMUM")
        stop_pct = roi_to_price_move_pct(float(self.settings.stop_loss_roi_pct), leverage)
        take_pct = roi_to_price_move_pct(float(self.settings.take_profit_roi_pct), leverage)
        if not (0 < stop_pct < 50 and 0 < take_pct < 100):
            raise RuntimeError("ROI_TO_PRICE_PROTECTION_CONVERSION_OUT_OF_RANGE")
        limits = RiskLimits(
            max_daily_loss_pct=1.0, max_total_exposure_pct=15.0,
            max_position_notional_pct=5.0, max_total_open_risk_pct=1.0,
            max_trades_per_day=20, max_open_positions=3,
            same_symbol_cooldown_seconds=30, max_consecutive_losses=3,
            max_leverage=float(leverage), max_risk_per_trade_pct=0.25,
            enforce_single_position_notional=True, enforce_total_exposure=True,
        )
        stamp = int(time.time() * 1000)
        digest = hashlib.sha256(f"{symbol}:{side}:{stamp}:{signal.get('observed_at_ms')}".encode()).hexdigest()
        key, client_id = "pressure_" + digest[:40], "ps_" + digest[:24]
        result = await self.order_service.execute_protected_demo_order(
            idempotency_key=key, client_order_id=client_id, symbol=symbol, side=side,
            quantity=quantity, entry_price=entry,
            stop_loss_price=entry * (1 - stop_pct / 100 if side == "BUY" else 1 + stop_pct / 100),
            take_profit_price=entry * (1 + take_pct / 100 if side == "BUY" else 1 - take_pct / 100),
            stop_loss_pct=stop_pct, take_profit_pct=take_pct,
            leverage=leverage, equity=equity, limits=limits,
            max_slippage_pct=self.settings.max_slippage_pct,
            preflight_timeout_seconds=3.0, execution_mode="PRESSURE_SCALPER_DEMO",
        )
        if result.get("status") != "PROTECTED":
            raise RuntimeError("PRESSURE_ENTRY_DID_NOT_REACH_VERIFIED_PROTECTED_STATE")
        reservation = self.risk_ledger.get_reservation(key)
        try:
            await self._place_or_verify_trailing_stop(reservation)
        except Exception:
            # The exchange SL/TP pair is already verified. If the requested
            # native trailing order cannot be proven, cancel any partially
            # accepted trailing Algo order, then flatten through the protected
            # close coordinator rather than silently running without it.
            try:
                await self._cancel_trailing_stop(reservation)
                await self.order_service.close_protected_demo_position(
                    key, close_client_order_id="pstfail_" + digest[:20],
                )
            except Exception:
                self.risk_ledger.set_kill_switch(True, f"PRESSURE_TRAILING_PROTECTION_FAILURE:{key}")
            raise
        self._position_peak_roi[key] = 0.0
        self._event("ENTRY_PROTECTED", symbol=symbol, side=side, idempotency_key=key, leverage=leverage, quantity=quantity)

    @staticmethod
    def _trailing_client_id(idempotency_key: str) -> str:
        return "pst_" + hashlib.sha256(idempotency_key.encode()).hexdigest()[:24]

    async def _place_or_verify_trailing_stop(self, row: dict, *, recovery: bool = False):
        activation_roi = self.settings.trailing_activation_roi_pct
        distance_roi = self.settings.trailing_stop_roi_pct
        if activation_roi is None or distance_roi is None:
            return None
        key = str(row.get("idempotency_key") or "")
        symbol = str(row.get("symbol") or "").upper()
        position_side = str(row.get("side") or "").upper()
        leverage = int(float(row.get("leverage") or self.settings.leverage))
        entry = float(row.get("entry_price") or 0)
        quantity = float(row.get("remaining_quantity", row.get("filled_quantity", 0)) or 0)
        if not key or not symbol or position_side not in {"BUY", "SELL"} or entry <= 0 or quantity <= 0:
            raise RuntimeError("TRAILING_STOP_POSITION_SNAPSHOT_INVALID")
        activation_move = roi_to_price_move_pct(float(activation_roi), leverage)
        callback_rate = roi_to_price_move_pct(float(distance_roi), leverage)
        if callback_rate < 0.1 or callback_rate > 5.0:
            raise RuntimeError("TRAILING_STOP_ROI_OUTSIDE_BINANCE_CALLBACK_RATE_RANGE")
        activation_price = entry * (1 + activation_move / 100 if position_side == "BUY" else 1 - activation_move / 100)
        exit_side = "SELL" if position_side == "BUY" else "BUY"
        client_id = self._trailing_client_id(key)
        client = self.order_service.client
        if recovery:
            existing = await client.get_algo_order(symbol=symbol, client_algo_id=client_id)
            normalized = existing
        else:
            normalized = await client.place_trailing_stop_algo(
                symbol=symbol, side=exit_side, quantity=quantity,
                activation_price=activation_price, callback_rate=callback_rate,
                client_algo_id=client_id,
            )
            normalized = await client.get_algo_order(symbol=symbol, algo_id=normalized["orderId"])
        status = str(normalized.get("status") or "").upper()
        if status not in {"NEW", "ACTIVE", "WORKING"}:
            raise RuntimeError("TRAILING_STOP_EXCHANGE_ORDER_NOT_ACTIVE")
        if str(normalized.get("type") or "").upper() != "TRAILING_STOP_MARKET":
            raise RuntimeError("TRAILING_STOP_EXCHANGE_TYPE_MISMATCH")
        if str(normalized.get("symbol") or "").upper() != symbol or str(normalized.get("side") or "").upper() != exit_side:
            raise RuntimeError("TRAILING_STOP_EXCHANGE_IDENTITY_MISMATCH")
        if str(normalized.get("reduceOnly")).lower() not in {"true", "1"}:
            raise RuntimeError("TRAILING_STOP_NOT_REDUCE_ONLY")
        actual_callback = float(normalized.get("callbackRate", 0) or 0)
        actual_activation = float(normalized.get("activatePrice", 0) or 0)
        if not math.isclose(actual_callback, callback_rate, rel_tol=1e-6, abs_tol=1e-8):
            raise RuntimeError("TRAILING_STOP_CALLBACK_RATE_MISMATCH")
        if not math.isclose(actual_activation, activation_price, rel_tol=1e-6, abs_tol=1e-8):
            raise RuntimeError("TRAILING_STOP_ACTIVATION_PRICE_MISMATCH")
        self._event("TRAILING_STOP_CONFIRMED", symbol=symbol, client_algo_id=client_id,
                    activation_price=actual_activation, callback_rate=actual_callback)
        return normalized

    async def _cancel_trailing_stop(self, row: dict):
        key = str(row.get("idempotency_key") or "")
        symbol = str(row.get("symbol") or "").upper()
        client = self.order_service.client
        client_id = self._trailing_client_id(key)
        try:
            existing = await client.get_algo_order(symbol=symbol, client_algo_id=client_id)
        except Exception as exc:
            # Only an authoritative Binance "order does not exist" response
            # proves there is no active trailing order to cancel.
            if "-2013" in str(exc) and "Order does not exist" in str(exc):
                return
            raise RuntimeError("TRAILING_STOP_LOOKUP_FAILED_CANNOT_SAFELY_CLOSE") from exc
        state = str(existing.get("status") or "").upper()
        if state in {"NEW", "ACTIVE", "WORKING"}:
            await client.cancel_algo_order(symbol=symbol, client_algo_id=client_id)
            final = await client.get_algo_order(symbol=symbol, client_algo_id=client_id)
            if str(final.get("status") or "").upper() not in {"CANCELED", "EXPIRED", "FINISHED", "TRIGGERED"}:
                raise RuntimeError("TRAILING_STOP_CANCELLATION_NOT_EXCHANGE_CONFIRMED")
        elif state not in {"CANCELED", "EXPIRED", "FINISHED", "TRIGGERED"}:
            raise RuntimeError("TRAILING_STOP_STATE_UNKNOWN_CANNOT_SAFELY_CLOSE")

    async def _close_position(self, row: dict, reason: str):
        key = str(row.get("idempotency_key") or "")
        await self._cancel_trailing_stop(row)
        digest = hashlib.sha256(f"{key}:{reason}:{int(time.time()*1000)}".encode()).hexdigest()
        result = await self.order_service.close_protected_demo_position(
            key, close_client_order_id="psc_" + digest[:24],
        )
        if result.get("status") != "CLOSED" or result.get("exchange_position_flat") is not True:
            raise RuntimeError("PRESSURE_EXIT_NOT_EXCHANGE_CONFIRMED")
        self._position_peak_roi.pop(key, None)
        self._event("POSITION_CLOSED", symbol=row.get("symbol"), reason=reason, net_realized_pnl=result.get("net_realized_pnl"))

    async def _recover_pressure_positions(self):
        rows = [
            row for row in self.risk_ledger.get_open_positions()
            if str(row.get("status", "")).upper() == "OPEN"
            and str(row.get("execution_mode") or "").upper() == "PRESSURE_SCALPER_DEMO"
        ]
        for row in rows:
            symbol = str(row.get("symbol", "")).upper()
            key = str(row.get("idempotency_key") or "")
            positions = await self.order_service.client.get_position_risk(symbol=symbol)
            matching = next((p for p in positions if str(p.get("symbol", "")).upper() == symbol), None)
            amount = float(matching.get("positionAmt", 0) or 0) if matching else 0.0
            expected = float(row.get("remaining_quantity", row.get("filled_quantity", 0)) or 0)
            signed_expected = expected if str(row.get("side", "")).upper() == "BUY" else -expected
            tolerance = max(1e-10, abs(signed_expected) * 1e-8)
            if abs(amount) <= tolerance and expected > tolerance:
                await self.order_service.process_private_order_event({
                    "e": "ORDER_TRADE_UPDATE",
                    "o": {"s": symbol, "i": "PRESSURE_SCALPER_RESTART_FLAT_RECOVERY"},
                })
                continue
            if abs(amount - signed_expected) > tolerance:
                self.risk_ledger.set_kill_switch(True, f"PRESSURE_SCALPER_RESTART_POSITION_MISMATCH:{key}")
                raise RuntimeError(f"PRESSURE_SCALPER_RESTART_POSITION_MISMATCH:{symbol}")
            coverage = self.order_service.protection_status(key)
            # Do not run ledger-driven protection reconciliation during restart.
            # If the durable record is not already confirmed, fail closed and
            # leave the Binance position and its existing Algo orders untouched.
            if coverage.get("protected") is not True:
                self.risk_ledger.set_kill_switch(True, f"PRESSURE_SCALPER_RESTART_PROTECTION_UNVERIFIED:{key}")
                raise RuntimeError(f"PRESSURE_SCALPER_RESTART_PROTECTION_UNVERIFIED:{symbol}")
            self._position_peak_roi.setdefault(key, 0.0)
            await self._place_or_verify_trailing_stop(row, recovery=True)
        self._event("RESTART_RECOVERY_CHECKED", recovered_positions=len(rows))

    async def _manage_positions(self):
        while self.running or self._has_open_positions():
            try:
                if self.risk_ledger is None or self.order_service is None:
                    await asyncio.sleep(1)
                    continue
                rows = [row for row in self.risk_ledger.get_open_positions() if str(row.get("status", "")).upper() == "OPEN" and str(row.get("execution_mode") or "").upper() == "PRESSURE_SCALPER_DEMO"]
                for row in rows[:3]:
                    symbol = str(row.get("symbol", "")).upper()
                    positions = await self.order_service.client.get_position_risk(symbol=symbol)
                    match = next((p for p in positions if str(p.get("symbol", "")).upper() == symbol), None)
                    if not match:
                        continue
                    amount = abs(float(match.get("positionAmt", 0) or 0))
                    margin = float(match.get("positionInitialMargin", 0) or 0)
                    unrealized = float(match.get("unRealizedProfit", 0) or 0)
                    if amount <= 0:
                        await self.order_service.process_exit_trade_event({
                            "e": "ORDER_TRADE_UPDATE",
                            "o": {"s": symbol, "i": "PRESSURE_SCALPER_EXTERNAL_EXIT_RECONCILIATION"},
                        })
                        continue
                    if margin <= 0:
                        continue
                    roi = unrealized / margin * 100.0
                    key = str(row.get("idempotency_key") or "")
                    peak = max(self._position_peak_roi.get(key, roi), roi)
                    self._position_peak_roi[key] = peak
                    signal = self.signals.get(symbol) or {}
                    # TP/SL and optional trailing exits are native Binance Algo
                    # orders. The local manager only issues pressure-reversal
                    # closes, avoiding races against exchange-triggered exits.
                    pressure_only_settings = self.settings.copy(update={
                        "stop_loss_roi_pct": None, "take_profit_roi_pct": None,
                        "trailing_activation_roi_pct": None, "trailing_stop_roi_pct": None,
                    })
                    decision = evaluate_position_exit(
                        str(row.get("side", "")), roi, peak,
                        str(signal.get("side", "NONE")), bool(signal.get("confirmed")),
                        pressure_only_settings,
                    )
                    if decision.get("exit"):
                        async with self._execution_lock:
                            await self._close_position(row, str(decision.get("reason")))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = f"POSITION_MANAGER:{type(exc).__name__}:{str(exc)[:180]}"
                self._event("POSITION_MANAGEMENT_ERROR", error=self.last_error)
            await asyncio.sleep(1.0)

    def _has_open_positions(self) -> bool:
        try:
            return bool(self.risk_ledger and any(str(row.get("status", "")).upper() == "OPEN" and str(row.get("execution_mode") or "").upper() == "PRESSURE_SCALPER_DEMO" for row in self.risk_ledger.get_open_positions()))
        except Exception:
            return True

    def _on_book(self, book: dict[str, Any]) -> None:
        symbol = str(book.get("symbol", "")).upper()
        if symbol:
            self.books[symbol] = book
            signal = self._evaluate_symbol(symbol, int(book.get("received_at_ms") or time.time() * 1000))
            if signal.get("confirmed"):
                self._schedule_action(symbol)

    def _on_trade(self, trade: dict[str, Any]) -> None:
        symbol = str(trade.get("s", "")).upper()
        if not symbol:
            return
        bucket = self.trades.setdefault(symbol, deque(maxlen=5000))
        try:
            bucket.append({
                "p": float(trade["p"]), "q": float(trade["q"]),
                "m": trade.get("m") is True,
                "time_ms": int(trade.get("T") or trade.get("E") or time.time() * 1000),
            })
        except (KeyError, TypeError, ValueError):
            return
        signal = self._evaluate_symbol(symbol, int(time.time() * 1000))
        if signal.get("confirmed"):
            self._schedule_action(symbol)

    async def discover_symbols(self) -> list[str]:
        # Exchange trading status and contract filters come from the shared
        # persistent rules manager's in-memory snapshot via DemoOrderService.
        # Only the changing 24h ticker statistics are fetched on this scan.
        rules_client = getattr(self.order_service, "client", None)
        if rules_client is not None and hasattr(rules_client, "get_exchange_info"):
            info = await rules_client.get_exchange_info()
        else:
            raise RuntimeError("Shared persistent Binance exchange rules are unavailable for Pressure symbol discovery.")
        async with httpx.AsyncClient(timeout=12) as client:
            ticker_response = await client.get(f"{DEMO_REST}/fapi/v1/ticker/24hr")
            ticker_response.raise_for_status()
            tickers = ticker_response.json()
        tradable = {
            item["symbol"] for item in info.get("symbols", [])
            if item.get("status") == "TRADING"
            and item.get("contractType") == "PERPETUAL"
            and item.get("quoteAsset") == "USDT"
        }
        eligible = []
        for row in tickers:
            symbol = str(row.get("symbol", ""))
            if symbol not in tradable:
                continue
            try:
                change = float(row.get("priceChangePercent"))
                quote_volume = float(row.get("quoteVolume"))
                if quote_volume >= self.settings.min_24h_quote_volume_usdt:
                    eligible.append((symbol, change))
            except (TypeError, ValueError):
                continue
        gainers = [symbol for symbol, _ in sorted(eligible, key=lambda item: item[1], reverse=True)[:5]]
        losers = [symbol for symbol, _ in sorted(eligible, key=lambda item: item[1])[:5]]
        # Deduplicate while preserving rank; if overlap exists, fill from the next
        # ranked symbols so the final watchlist never exceeds ten.
        selected = list(dict.fromkeys(gainers + losers))
        return selected[: self.settings.max_symbols]

    def _evaluate_symbol(self, symbol: str, now_ms: int) -> dict[str, Any]:
        self.last_scan_at_ms = now_ms
        book = self.books.get(symbol)
        if not book:
            return {"symbol": symbol, "status": "WAITING_FOR_SYNCHRONIZED_BOOK", "side": "NONE"}
        age = now_ms - int(book.get("received_at_ms") or 0)
        if age < 0 or age > 1000:
            return {"symbol": symbol, "status": "STALE_BOOK", "book_age_ms": age, "side": "NONE"}
        depth = calculate_book_imbalance(book.get("bids", []), book.get("asks", []), self.settings.depth_levels)
        bucket = self.trades.setdefault(symbol, deque(maxlen=5000))
        cutoff = now_ms - int(self.settings.sample_window_seconds * 1000)
        while bucket and bucket[0]["time_ms"] < cutoff:
            bucket.popleft()
        flow = trade_delta(list(bucket))
        side = "NONE"
        if depth["imbalance"] >= self.settings.imbalance_threshold and flow["delta_ratio"] >= self.settings.delta_threshold and flow["total_quote"] >= self.settings.min_trade_quote_usdt:
            side = "BUY"
        elif depth["imbalance"] <= -self.settings.imbalance_threshold and flow["delta_ratio"] <= -self.settings.delta_threshold and flow["total_quote"] >= self.settings.min_trade_quote_usdt:
            side = "SELL"
        history = self.persistence.setdefault(symbol, deque(maxlen=20))
        previous_side = history[-1] if history else None
        history.append(side)
        if side == "NONE":
            self.pressure_since_ms.pop(symbol, None)
        elif side != previous_side:
            self.pressure_since_ms[symbol] = now_ms
        pressure_duration_ms = now_ms - self.pressure_since_ms.get(symbol, now_ms) if side != "NONE" else 0
        confirmed = side != "NONE" and len(history) >= self.settings.persistence_samples and all(
            item == side for item in list(history)[-self.settings.persistence_samples:]
        ) and pressure_duration_ms >= int(self.settings.persistence_seconds * 1000)
        result = {
            "symbol": symbol, "side": side, "confirmed": confirmed,
            "status": "PRESSURE_CONFIRMED" if confirmed else ("PRESSURE_BUILDING" if side != "NONE" else "NO_CONFIRMED_PRESSURE"),
            "book_age_ms": age, "pressure_duration_ms": pressure_duration_ms, "book_imbalance": depth["imbalance"],
            "bid_quote": depth["bid_quote"], "ask_quote": depth["ask_quote"],
            "aggressive_buy_quote": flow["buy_quote"], "aggressive_sell_quote": flow["sell_quote"],
            "trade_delta_quote": flow["delta_quote"], "trade_delta_ratio": flow["delta_ratio"],
            "trade_quote_volume": flow["total_quote"], "observed_at_ms": now_ms,
        }
        self.signals[symbol] = result
        return result

    async def start(self) -> dict[str, Any]:
        async with self._lock:
            if self.running:
                return self.status()
            if self.order_service is not None and self.risk_ledger is not None and self.execution_storage_ready:
                await self._recover_pressure_positions()
            symbols = await self.discover_symbols()
            if not symbols:
                raise RuntimeError("NO_ELIGIBLE_USDT_PERPETUAL_SYMBOLS")
            self.feeder = MultiSymbolOrderBookFeeder(
                on_book=self._on_book, on_trade=self._on_trade, max_symbols=10,
                max_concurrent_handshakes=4,
            )
            await self.feeder.start(symbols)
            self.symbols = symbols
            self.last_scan_at_ms = int(time.time() * 1000)
            self.running = True
            self.last_error = None
            if self._manager_task is None or self._manager_task.done():
                self._manager_task = asyncio.create_task(self._manage_positions())
            return self.status()

    async def stop(self) -> dict[str, Any]:
        async with self._lock:
            if self.feeder:
                await self.feeder.stop()
                self.feeder = None
            self.running = False
            # Keep position management alive until every durable open position is flat.
            if not self._has_open_positions() and self._manager_task and not self._manager_task.done():
                self._manager_task.cancel()
                await asyncio.gather(self._manager_task, return_exceptions=True)
                self._manager_task = None
            return self.status()

    def status(self) -> dict[str, Any]:
        now = int(time.time() * 1000)
        signals = []
        for symbol in self.symbols:
            signal = dict(self.signals.get(symbol) or {"symbol": symbol, "side": "NONE", "status": "WAITING_FOR_MARKET_DATA"})
            book = self.books.get(symbol)
            age = now - int(book.get("received_at_ms") or 0) if book else None
            if age is None or age < 0 or age > 1000:
                signal.update({"side": "NONE", "confirmed": False, "status": "STALE_BOOK" if book else "WAITING_FOR_SYNCHRONIZED_BOOK", "book_age_ms": age})
            signals.append(signal)
        return {
            "engine": "PRESSURE_SCALPER", "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "running": self.running, "execution_enabled": self._execution_ready(),
            "execution_status": "ARMED_DEMO_ONLY" if self._execution_ready() else "BLOCKED_PENDING_CONFIGURATION_OR_VERIFIED_DEMO_RISK_STORAGE",
            "symbols": self.symbols, "max_symbols": 10, "signals": signals,
            "settings": self.settings.dict(), "last_scan_at_ms": self.last_scan_at_ms,
            "last_error": self.last_error,
            "open_positions": sum(1 for row in self.risk_ledger.get_open_positions() if str(row.get("execution_mode") or "").upper() == "PRESSURE_SCALPER_DEMO") if self.risk_ledger else 0,
            "execution_events": list(self.execution_events)[-30:],
            "feed_status": self.feeder.status() if self.feeder else None,
        }


service = PressureScalperService()


def configure_pressure_execution(*, order_service, risk_ledger, storage_ready: bool, server_execution_enabled: bool):
    service.configure_execution(
        order_service=order_service, risk_ledger=risk_ledger,
        storage_ready=storage_ready, server_execution_enabled=server_execution_enabled,
    )


@router.get("/status")
async def pressure_status():
    return service.status()


@router.post("/start")
async def pressure_start(x_control_token: str | None = Header(default=None, alias="X-Control-Token")):
    control_auth(x_control_token)
    try:
        return await service.start()
    except Exception as exc:
        service.last_error = str(exc)
        raise HTTPException(status_code=503, detail=str(exc))


@router.post("/stop")
async def pressure_stop(x_control_token: str | None = Header(default=None, alias="X-Control-Token")):
    control_auth(x_control_token)
    return await service.stop()


@router.put("/settings")
async def pressure_settings(settings: PressureSettings, x_control_token: str | None = Header(default=None, alias="X-Control-Token")):
    control_auth(x_control_token)
    service.settings = settings
    return {"saved": True, "settings": service.settings.dict(), "execution_enabled": service._execution_ready(),
            "execution_status": service.status()["execution_status"]}
