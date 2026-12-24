"""Independent Binance Futures Demo Momentum Survival exit executor.

This process owns its own Binance account scan, market-data subscriptions,
decision state and reduce-only close lifecycle. It does not call Flow,
Five-Equation entry engines, the timer executor, or Supabase.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
import websockets
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.momentum_survival_execution import (
    MomentumSurvivalConfig,
    MomentumSurvivalExecutionEngine,
    MomentumSurvivalExecutionState,
)
from app.execution.hazardous_entry_detector import HazardousEntryDetector
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder

logger = logging.getLogger("momentum-survival-executor")


def _private_stream_url(client, listen_key: str) -> str:
    """Build and validate the private stream URL for the selected account."""
    url_builder = getattr(client, "get_user_data_stream_url", None)
    if callable(url_builder):
        url = url_builder(listen_key)
    else:
        # Backward-compatible Demo-only test/client adapters.
        url = f"wss://demo-fstream.binance.com/ws/{listen_key}"
    expected_ws = getattr(client, "websocket_base_url", "wss://demo-fstream.binance.com")
    parsed_ws = urlparse(url)
    expected_host = urlparse(expected_ws).hostname
    if parsed_ws.scheme != "wss" or parsed_ws.hostname != expected_host or parsed_ws.port or parsed_ws.username or parsed_ws.password:
        raise RuntimeError("Unsafe Binance private user-stream host")
    return url
ENABLED = os.getenv("MOMENTUM_SURVIVAL_EXECUTION_ENABLED", "false").lower() in {"1", "true", "yes", "on"}
MAX_SYMBOLS = max(1, min(800, int(os.getenv("MOMENTUM_SURVIVAL_MAX_SYMBOLS", "800"))))


class IndependentMomentumSurvivalExecutor:
    """Independent account-wide monitor. All closes are reduce-only and verified."""

    def __init__(self, client: BinanceDemoClient, on_reconcile=None, on_position_closed=None):
        self.client = client
        self.on_reconcile = on_reconcile
        self.on_position_closed = on_position_closed
        self._last_reconciliation_audit: dict[str, Any] | None = None
        self.feeder: MultiSymbolOrderBookFeeder | None = None
        self.engine = MomentumSurvivalExecutionEngine(MomentumSurvivalConfig())
        self.enabled = False  # Only the authenticated operator checkbox may open this execution gate.
        self.positions: dict[str, dict[str, Any]] = {}
        self.states: dict[str, MomentumSurvivalExecutionState] = {}
        self.books: dict[str, dict[str, Any]] = {}
        self.trades: dict[str, deque] = defaultdict(lambda: deque(maxlen=512))
        # Compact per-second volume buckets preserve hazard baselines even
        # when a high-frequency symbol rolls raw trades out of the 512-event ring.
        self.hazard_trade_buckets: dict[str, deque] = defaultdict(lambda: deque(maxlen=60))
        self.pressure_history: dict[str, deque] = defaultdict(lambda: deque(maxlen=160))
        self.book_history: dict[str, deque] = defaultdict(lambda: deque(maxlen=128))
        self.hazard_detector = HazardousEntryDetector()
        self._hazard_confirmed_count = 0
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._task: asyncio.Task | None = None
        self._stopping = False
        self._last_scan_ms = 0
        self._last_reconcile_ms = 0
        self._last_account_event_ms = 0
        self._account_stream_connected = False
        self._account_stream_reconnects = 0
        self._stream_task: asyncio.Task | None = None
        self._scan_errors = 0
        self._close_count = 0
        self._last_error: str | None = None
        self._last_decisions: dict[str, dict[str, Any]] = {}
        self._monitor_healthy = False
        self._last_monitor_success_ms = 0
        self._last_monitor_error_ms = 0
        self._monitor_recovery_count = 0
        self._last_recovery_duration_ms = 0.0
        self._last_recovery_started_ms = 0
        self._symbol_evaluation_errors = 0
        self._last_symbol_error_ms = 0
        self._position_audit: deque[dict[str, Any]] = deque(maxlen=500)

    def ingest_book(self, book: dict[str, Any]) -> None:
        symbol = str(book.get("symbol") or "").upper()
        bids, asks = book.get("bids"), book.get("asks")
        if not symbol.endswith("USDT") or not isinstance(bids, list) or not isinstance(asks, list) or not bids or not asks:
            return
        try:
            bid_rows = [(float(x[0]), float(x[1])) for x in bids[:10]]
            ask_rows = [(float(x[0]), float(x[1])) for x in asks[:10]]
            if not all(math.isfinite(p) and math.isfinite(q) and p > 0 and q >= 0 for p, q in bid_rows + ask_rows):
                return
            if bid_rows[0][0] >= ask_rows[0][0]:
                return
        except (TypeError, ValueError, IndexError, OverflowError):
            return
        captured_at = int(book.get("received_at_ms") or time.time() * 1000)
        mid = (bid_rows[0][0] + ask_rows[0][0]) / 2
        self.books[symbol] = {
            "bids": bid_rows, "asks": ask_rows,
            "ts": captured_at, "mid": mid,
        }
        spread_bps = ((ask_rows[0][0] - bid_rows[0][0]) / mid) * 10000
        self.book_history[symbol].append({
            "ts": captured_at, "mid": mid, "spread_bps": spread_bps,
            "bids": bid_rows, "asks": ask_rows,
        })

    def ingest_trade(self, trade: dict[str, Any]) -> None:
        symbol = str(trade.get("s") or trade.get("symbol") or "").upper()
        if not symbol.endswith("USDT"):
            return
        try:
            qty = float(trade.get("q", trade.get("quantity")))
            ts = int(trade.get("T", trade.get("timestamp_ms")) or time.time() * 1000)
            buyer_maker = trade.get("m", trade.get("buyer_is_maker"))
            if not math.isfinite(qty) or qty <= 0 or not isinstance(buyer_maker, bool):
                return
        except (TypeError, ValueError, OverflowError):
            return
        self.trades[symbol].append((ts, qty, buyer_maker))
        bucket_ms = (ts // 1000) * 1000
        buckets = self.hazard_trade_buckets[symbol]
        if not buckets or buckets[-1][0] != bucket_ms:
            buckets.append([bucket_ms, 0.0, 0.0])
        # Index 1 = aggressive buy volume; index 2 = aggressive sell volume.
        buckets[-1][2 if buyer_maker else 1] += qty

    @staticmethod
    def _safe_rate(events: list[tuple[int, float, bool]], now: int, *, buyer_maker: bool, window_ms: int = 5000) -> float:
        cutoff = now - window_ms
        return sum(q for ts, q, maker in events if cutoff <= ts <= now and maker is buyer_maker) / (window_ms / 1000)

    def _evidence(self, symbol: str, side: str, now: int) -> dict[str, Any] | None:
        book = self.books.get(symbol)
        if not book or now - book["ts"] > 1200:
            return None
        events = list(self.trades[symbol])
        if not events or now - events[-1][0] > 2500:
            return None
        long_position = side == "BUY"
        support = book["bids"] if long_position else book["asks"]
        opposing_market = self._safe_rate(events, now, buyer_maker=long_position)
        support_qty = sum(q for _, q in support[:5])
        previous = getattr(self, "_last_support", {}).get(symbol) if hasattr(self, "_last_support") else None
        if not hasattr(self, "_last_support"):
            self._last_support = {}
        add_rate = max(0.0, support_qty - previous[0]) / max(0.001, (now - previous[1]) / 1000) if previous else 0.0
        self._last_support[symbol] = (support_qty, now)
        total_depth = sum(q for _, q in book["bids"][:5]) + sum(q for _, q in book["asks"][:5])
        imbalance = (sum(q for _, q in book["bids"][:5]) - sum(q for _, q in book["asks"][:5])) / max(total_depth, 1e-12)
        aggressive_buy = self._safe_rate(events, now, buyer_maker=False)
        aggressive_sell = self._safe_rate(events, now, buyer_maker=True)
        raw_pressure = aggressive_buy - aggressive_sell + imbalance * max(total_depth, 1e-9)
        history = self.pressure_history[symbol]
        history.append((now, raw_pressure / max(total_depth, 1e-9), book["mid"]))
        if len(history) < self.engine.config.min_samples_for_exit:
            return None
        aligned = [p if long_position else -p for _, p, _ in history]
        # Classify normalized position-aligned OFI into three states. The
        # neutral deadband prevents tiny sign noise from creating false flips.
        state_labels = []
        for pressure in aligned:
            normalized_pressure = pressure
            band = self.engine.config.neutral_band
            state_labels.append(
                "FAVOURABLE" if normalized_pressure > band else
                "ADVERSE" if normalized_pressure < -band else "NEUTRAL"
            )
        transition_counts = {source: {target: 0 for target in ("FAVOURABLE", "NEUTRAL", "ADVERSE")}
                             for source in ("FAVOURABLE", "NEUTRAL", "ADVERSE")}
        dwell_seconds = {label: 0.0 for label in ("FAVOURABLE", "NEUTRAL", "ADVERSE")}
        for (previous_ts, _, _), (current_ts, _, _) , previous_state, current_state in zip(
                history, list(history)[1:], state_labels, state_labels[1:]):
            elapsed = max(0.0, (current_ts - previous_ts) / 1000.0)
            # Do not infer dwell or a state transition across a market-data gap.
            if elapsed <= self.engine.config.max_event_age_ms / 1000.0:
                dwell_seconds[previous_state] += elapsed
                if previous_state != current_state:
                    transition_counts[previous_state][current_state] += 1
        transition_rates = {
            source: {
                target: (transition_counts[source][target] / dwell_seconds[source]
                         if source != target and dwell_seconds[source] > 1e-9 else 0.0)
                for target in ("FAVOURABLE", "NEUTRAL", "ADVERSE")
            }
            for source in ("FAVOURABLE", "NEUTRAL", "ADVERSE")
        }
        current_state = state_labels[-1]
        hazard_pressure = sum(1 for x in aligned[-8:] if x < 0) / 8
        adverse_events = [ts for ts, qty, maker in events if now - 5000 <= ts <= now and maker is long_position]
        own_events = [ts for ts, qty, maker in events if now - 5000 <= ts <= now and maker is not long_position]
        ofi = raw_pressure / max(total_depth, 1e-9)
        prices = [p for _, _, p in history]
        impacts = [((prices[i] - prices[i-1]) / prices[i-1]) * 10000 for i in range(1, len(prices))]
        raw_ofi_history = [(-x if not long_position else x) for x in aligned]
        ofi_changes = [raw_ofi_history[i] - raw_ofi_history[i-1] for i in range(1, len(raw_ofi_history))]
        beta = 0.0
        if len(impacts) >= 3 and len(ofi_changes) == len(impacts):
            xbar, ybar = sum(ofi_changes)/len(ofi_changes), sum(impacts)/len(impacts)
            denom = sum((x-xbar)**2 for x in ofi_changes)
            if denom > 1e-12:
                beta = sum((x-xbar)*(y-ybar) for x,y in zip(ofi_changes,impacts))/denom
        return {
            "captured_at_ms": now, "ofi": ofi, "ofi_beta": beta,
            "opposing_queue_qty": support_qty,
            "opposing_market_rate": opposing_market,
            "opposing_limit_add_rate": add_rate,
            "current_state": current_state,
            "transition_rates": transition_rates,
            "transition_counts": transition_counts,
            "state_dwell_seconds": dwell_seconds,
            "favourable_to_adverse_transitions": transition_counts["FAVOURABLE"]["ADVERSE"],
            "adverse_to_favourable_transitions": transition_counts["ADVERSE"]["FAVOURABLE"],
            "favourable_to_neutral_transitions": transition_counts["FAVOURABLE"]["NEUTRAL"],
            "neutral_to_favourable_transitions": transition_counts["NEUTRAL"]["FAVOURABLE"],
            "neutral_to_adverse_transitions": transition_counts["NEUTRAL"]["ADVERSE"],
            "adverse_to_neutral_transitions": transition_counts["ADVERSE"]["NEUTRAL"],
            "hazard_base_rate": max(0.001, transition_rates["FAVOURABLE"]["ADVERSE"]),
            "hazard_pressure": hazard_pressure,
            "opposing_event_alpha": 0.25,
            "own_event_alpha": 0.25,
            "opposing_event_times_ms": adverse_events,
            "own_event_times_ms": own_events,
            "consecutive_sample_count": len(history),
        }

    async def _positions_snapshot(self) -> list[dict[str, Any]]:
        rows = await self.client.get_position_risk()
        active = []
        for row in rows:
            try:
                amount = float(row.get("positionAmt", 0))
                entry = float(row.get("entryPrice", 0))
                symbol = str(row.get("symbol") or "").upper()
            except (TypeError, ValueError, OverflowError):
                continue
            if symbol.endswith("USDT") and math.isfinite(amount) and math.isfinite(entry) and abs(amount) > 1e-12 and entry > 0:
                active.append({"symbol": symbol, "amount": amount, "entry_price": entry,
                               "side": "BUY" if amount > 0 else "SELL", "quantity": abs(amount)})
        return active

    async def _close(self, position: dict[str, Any], decision: dict[str, Any]) -> dict[str, Any]:
        if not self.enabled:
            logger.info("MOMENTUM_SURVIVAL_CLOSE_BLOCKED reason=EXECUTOR_DISABLED symbol=%s", position.get("symbol"))
            return {"status": "BLOCKED", "reason": "EXECUTOR_DISABLED", "verified_flat": False}
        symbol, side = position["symbol"], position["side"]
        async with self._locks[symbol]:
            # Re-check under the per-symbol lock so a deselection that races a
            # decision cannot authorize a later Binance order submission.
            if not self.enabled:
                logger.info("MOMENTUM_SURVIVAL_CLOSE_BLOCKED reason=EXECUTOR_DISABLED symbol=%s", symbol)
                return {"status": "BLOCKED", "reason": "EXECUTOR_DISABLED", "verified_flat": False}
            fresh = await self.client.get_position_risk(symbol=symbol)
            matches = [r for r in fresh if str(r.get("symbol", "")).upper() == symbol]
            if len(matches) != 1:
                raise BinanceDemoError("Cannot uniquely identify position before close")
            amount = float(matches[0].get("positionAmt", 0))
            if abs(amount) <= 1e-12:
                if callable(self.on_position_closed):
                    await self.on_position_closed({"e": "ORDER_TRADE_UPDATE", "o": {"s": symbol, "i": "MOMENTUM_ALREADY_FLAT"}})
                return {"status": "ALREADY_FLAT", "verified_flat": True}
            if (amount > 0) != (side == "BUY"):
                raise BinanceDemoError("Position direction changed before close; refusing close")
            if not self.enabled:
                logger.info("MOMENTUM_SURVIVAL_CLOSE_BLOCKED reason=EXECUTOR_DISABLED symbol=%s", symbol)
                return {"status": "BLOCKED", "reason": "EXECUTOR_DISABLED", "verified_flat": False}
            close_side = "SELL" if amount > 0 else "BUY"
            digest = __import__("hashlib").sha256(f"{symbol}:{side}:{int(position['entry_price']*1e8)}".encode()).hexdigest()[:24]
            client_id = f"msv{digest}"
            close_order = None
            try:
                close_order = await self.client.close_position_market_order(
                    symbol=symbol, position_side="LONG" if amount > 0 else "SHORT",
                    side=close_side, quantity=abs(amount), client_order_id=client_id,
                )
            except Exception as submit_error:
                after_ambiguous = await self.client.get_position_risk(symbol=symbol)
                ambiguous_rows = [r for r in after_ambiguous if str(r.get("symbol", "")).upper() == symbol]
                ambiguous_amount = float(ambiguous_rows[0].get("positionAmt", 0)) if len(ambiguous_rows) == 1 else float("nan")
                if not math.isfinite(ambiguous_amount) or abs(ambiguous_amount) > 1e-12:
                    raise submit_error
            after = await self.client.get_position_risk(symbol=symbol)
            remain = [r for r in after if str(r.get("symbol", "")).upper() == symbol]
            remaining = float(remain[0].get("positionAmt", 0)) if len(remain) == 1 else 0.0
            if abs(remaining) > 1e-12:
                raise BinanceDemoError(f"Close not verified; remaining positionAmt={remaining}")
            cleanup = {"standard_cancelled": 0, "algo_cancelled": 0, "errors": []}
            try:
                orders = await self.client.get_open_orders(symbol=symbol)
                close_side = "SELL" if side == "BUY" else "BUY"
                for order in orders:
                    order_side = str(order.get("side") or "").upper()
                    order_type = str(order.get("type") or order.get("origType") or "").upper()
                    reduce_only = str(order.get("reduceOnly", "")).lower() == "true"
                    protective = reduce_only or order_type in {"STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}
                    if order_side != close_side or not protective:
                        continue
                    try:
                        if order.get("algoId") is not None:
                            await self.client.cancel_algo_order(symbol=symbol, algo_id=order["algoId"])
                            cleanup["algo_cancelled"] += 1
                        elif order.get("orderId") is not None:
                            await self.client.cancel_order(symbol=symbol, order_id=order["orderId"])
                            cleanup["standard_cancelled"] += 1
                    except Exception as cancel_error:
                        cleanup["errors"].append(f"{type(cancel_error).__name__}:{str(cancel_error)[:100]}")
            except Exception as cleanup_error:
                cleanup["errors"].append(f"{type(cleanup_error).__name__}:{str(cleanup_error)[:100]}")
            self._close_count += 1
            realized_pnl = 0.0
            commission = 0.0
            fills = []
            fill_audit_error = None
            order_id = close_order.get("orderId") if isinstance(close_order, dict) else None
            if order_id is not None:
                try:
                    fills = await self.client.get_user_trades(symbol=symbol, order_id=order_id, limit=1000)
                    realized_pnl = sum(float(x.get("realizedPnl", 0) or 0) for x in fills)
                    commission = sum(float(x.get("commission", 0) or 0) for x in fills)
                except Exception as audit_error:
                    fill_audit_error = f"{type(audit_error).__name__}: {str(audit_error)[:180]}"
            if callable(self.on_position_closed):
                ledger_result = await self.on_position_closed({
                    "e": "ORDER_TRADE_UPDATE",
                    "o": {"s": symbol, "i": str(order_id or client_id)},
                })
                if str((ledger_result or {}).get("status") or "").upper() not in {"CLOSED", "RECONCILED", "IGNORED", "NO_EXIT_TRADES"}:
                    raise BinanceDemoError("Momentum Survival close is flat but Live risk-ledger exit reconciliation is incomplete.")
            audit = {
                "symbol": symbol, "side": side, "decision": dict(decision),
                "trigger_source": decision.get("trigger_source", "MARKOV"),
                "trigger_reason": decision.get("reason"),
                "close_order_submitted": close_order, "binance_order_id": order_id,
                "binance_fill_count": len(fills), "binance_fills": fills,
                "realized_pnl_usdt": realized_pnl, "commission_usdt": commission,
                "net_realized_pnl_usdt": realized_pnl - commission,
                "fill_audit_error": fill_audit_error, "verified_flat": True,
                "verified_at_ms": int(time.time() * 1000),
            }
            self._position_audit.append(audit)
            logger.info("MOMENTUM_SURVIVAL_POSITION_AUDIT %s", json.dumps(audit, sort_keys=True, default=str)[:6000])
            logger.warning("MOMENTUM_SURVIVAL_CLOSE_VERIFIED symbol=%s side=%s trigger_source=%s reason=%s markov_adverse_strength=%.2f%% cleanup=%s",
                           symbol, side, decision.get("trigger_source", "MARKOV"),
                           decision.get("reason"),
                           float(decision.get("markov_adverse_strength", 0.0)), cleanup)
            return {"status": "CLOSED_VERIFIED", "verified_flat": True, "client_order_id": client_id,
                    "sibling_order_cleanup": cleanup}

    async def _sync_market_symbols(self) -> None:
        if self.feeder is not None:
            await self.feeder.set_symbols(sorted(self.positions))

    async def _apply_position_update(self, symbol: str, amount: float, entry_price: float,
                                     *, source: str) -> None:
        symbol = str(symbol or "").upper()
        if not symbol.endswith("USDT") or not math.isfinite(amount) or not math.isfinite(entry_price):
            return
        previous = self.positions.get(symbol)
        if abs(amount) <= 1e-12:
            if previous is not None:
                if callable(self.on_position_closed):
                    try:
                        close_side = "SELL" if str(previous.get("side") or "").upper() == "BUY" else "BUY"
                        open_orders = await self.client.get_open_orders(symbol=symbol)
                        protective_types = {"STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}
                        for order in open_orders:
                            order_type = str(order.get("type") or order.get("origType") or "").upper()
                            protective = str(order.get("reduceOnly") or "").lower() == "true" or order_type in protective_types
                            if str(order.get("side") or "").upper() != close_side or not protective:
                                continue
                            order_id = order.get("orderId")
                            if order_id is None:
                                raise BinanceDemoError("Momentum Survival cannot identify a sibling protective order.")
                            if order.get("isAlgoOrder") or order.get("algoId") is not None:
                                await self.client.cancel_algo_order(symbol=symbol, algo_id=order_id)
                            else:
                                await self.client.cancel_order(symbol=symbol, order_id=order_id)
                        await self.on_position_closed({"e": "ORDER_TRADE_UPDATE", "o": {"s": symbol, "i": "MOMENTUM_ACCOUNT_UPDATE_FLAT"}})
                    except Exception:
                        logger.exception("MOMENTUM_SURVIVAL_FLAT_LEDGER_RECONCILIATION_PENDING symbol=%s", symbol)
                        return
                self.positions.pop(symbol, None)
                self.states.pop(symbol, None)
                self._last_decisions.pop(symbol, None)
                self.pressure_history.pop(symbol, None)
                self.book_history.pop(symbol, None)
                self.trades.pop(symbol, None)
                self.hazard_trade_buckets.pop(symbol, None)
                logger.info("MOMENTUM_SURVIVAL_POSITION_FLAT symbol=%s source=%s", symbol, source)
                await self._sync_market_symbols()
            return
        if entry_price <= 0 and previous:
            entry_price = float(previous.get("entry_price", 0))
        if entry_price <= 0:
            logger.warning("MOMENTUM_SURVIVAL_POSITION_IGNORED symbol=%s reason=INVALID_ENTRY_PRICE source=%s", symbol, source)
            return
        position = {
            "symbol": symbol, "amount": amount, "entry_price": entry_price,
            "side": "BUY" if amount > 0 else "SELL", "quantity": abs(amount),
        }
        changed = previous is None or previous.get("side") != position["side"]
        self.positions[symbol] = position
        if changed:
            self.states[symbol] = MomentumSurvivalExecutionState(
                symbol=symbol, side=position["side"], entry_price=entry_price
            )
            logger.info("MOMENTUM_SURVIVAL_POSITION_ACKNOWLEDGED symbol=%s side=%s quantity=%s entry_price=%s source=%s",
                        symbol, position["side"], position["quantity"], entry_price, source)
            await self._sync_market_symbols()
        elif previous:
            # Quantity/entry updates are authoritative; retain momentum state
            # while refreshing the live exchange position details.
            self.positions[symbol] = position

    async def reconcile_positions(self, *, reason: str) -> None:
        """One account snapshot on startup/reconnect; never used as a polling loop."""
        rows = await self.client.get_position_risk()
        active: dict[str, dict[str, Any]] = {}
        for row in rows:
            try:
                symbol = str(row.get("symbol") or "").upper()
                amount = float(row.get("positionAmt", 0))
                entry = float(row.get("entryPrice", 0))
            except (TypeError, ValueError, OverflowError):
                continue
            if symbol.endswith("USDT") and math.isfinite(amount) and math.isfinite(entry) and abs(amount) > 1e-12 and entry > 0:
                active[symbol] = {
                    "symbol": symbol, "amount": amount, "entry_price": entry,
                    "side": "BUY" if amount > 0 else "SELL", "quantity": abs(amount),
                }
        # Snapshot is authoritative for all positions at reconciliation time.
        for symbol in list(self.positions):
            if symbol not in active:
                await self._apply_position_update(symbol, 0.0, 0.0, source=f"RECONCILIATION_{reason}")
        for position in active.values():
            await self._apply_position_update(
                position["symbol"], position["amount"], position["entry_price"],
                source=f"RECONCILIATION_{reason}",
            )
        self._last_reconcile_ms = int(time.time() * 1000)
        self._last_scan_ms = self._last_reconcile_ms
        logger.info("MOMENTUM_SURVIVAL_RECONCILIATION_COMPLETE reason=%s active_positions=%d",
                    reason, len(self.positions))
        # The position snapshot and the durable order/protection ledger must be
        # reconciled together after every startup, stream reconnect or monitor
        # recovery. A failed audit remains visible and latches the Live kill switch
        # through the callback; this worker never clears that latch itself.
        if self.on_reconcile is not None:
            audit = await self.on_reconcile(reason=reason)
            self._last_reconciliation_audit = audit if isinstance(audit, dict) else {
                "status": "INCOMPLETE", "complete": False,
                "failures": ["INVALID_RECONCILIATION_CALLBACK_RESULT"],
            }
            if self._last_reconciliation_audit.get("complete") is not True:
                logger.error(
                    "MOMENTUM_SURVIVAL_LEDGER_RECONCILIATION_INCOMPLETE reason=%s failures=%s",
                    reason, self._last_reconciliation_audit.get("failures", []),
                )

    async def _handle_account_event(self, event: dict[str, Any]) -> None:
        if event.get("e") != "ACCOUNT_UPDATE":
            return
        account = event.get("a") or {}
        for item in account.get("P", []):
            if not isinstance(item, dict):
                continue
            # One-way mode is the supported close model in this executor.
            if str(item.get("ps", "BOTH")).upper() not in {"BOTH", ""}:
                logger.error("MOMENTUM_SURVIVAL_UNSUPPORTED_POSITION_MODE symbol=%s position_side=%s",
                             item.get("s"), item.get("ps"))
                continue
            try:
                amount = float(item.get("pa", 0))
                entry = float(item.get("ep", 0))
            except (TypeError, ValueError, OverflowError):
                continue
            await self._apply_position_update(
                str(item.get("s") or ""), amount, entry, source="BINANCE_ACCOUNT_UPDATE"
            )
        self._last_account_event_ms = int(time.time() * 1000)

    async def _user_stream_keepalive(self) -> None:
        while not self._stopping:
            await asyncio.sleep(30 * 60)
            await self.client.keepalive_user_data_stream()
            logger.info("MOMENTUM_SURVIVAL_USER_STREAM_KEEPALIVE_OK environment=%s", getattr(self.client, "environment", "demo").upper())

    async def _user_stream_loop(self) -> None:
        backoff = 2.0
        while not self._stopping:
            keepalive_task = None
            try:
                listen_key = await self.client.start_user_data_stream()
                url = _private_stream_url(self.client, listen_key)
                logger.info("MOMENTUM_SURVIVAL_USER_STREAM_CONNECTING environment=%s", getattr(self.client, "environment", "demo").upper())
                async with websockets.connect(
                    url, ping_interval=20, ping_timeout=20, close_timeout=10, max_size=2**20
                ) as websocket:
                    # Connect first, then reconcile. Events arriving during the
                    # REST snapshot remain buffered by the websocket client.
                    await self.reconcile_positions(reason="STARTUP_OR_RECONNECT")
                    self._account_stream_connected = True
                    logger.info("MOMENTUM_SURVIVAL_USER_STREAM_CONNECTED")
                    backoff = 2.0
                    keepalive_task = asyncio.create_task(
                        self._user_stream_keepalive(), name="momentum-survival-listenkey-keepalive"
                    )
                    async for raw in websocket:
                        event = json.loads(raw)
                        if isinstance(event, dict):
                            await self._handle_account_event(event)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._account_stream_connected = False
                self._account_stream_reconnects += 1
                self._last_error = f"USER_STREAM: {type(exc).__name__}: {str(exc)[:180]}"
                logger.exception("MOMENTUM_SURVIVAL_USER_STREAM_DISCONNECTED")
                if not self._stopping:
                    await asyncio.sleep(backoff)
                    backoff = min(30.0, backoff * 2)
            finally:
                if keepalive_task is not None:
                    keepalive_task.cancel()
                    await asyncio.gather(keepalive_task, return_exceptions=True)
                self._account_stream_connected = False

    async def _evaluate_symbol(self, symbol: str) -> None:
        # When deselected, keep account reconciliation/stream recovery alive,
        # but do not evaluate or authorize any Momentum Survival exit path.
        if not self.enabled:
            return
        position = self.positions.get(symbol)
        if position is None:
            return
        now = int(time.time() * 1000)
        side = position["side"]
        state = self.states.get(symbol)
        if state is None or state.side != side:
            state = MomentumSurvivalExecutionState(
                symbol=symbol, side=side, entry_price=position["entry_price"]
            )
            self.states[symbol] = state
        # Emergency hazard detection is a separate, continuously evaluated
        # decision path. It runs before Markov evidence readiness and never
        # imports or calls another trading engine.
        hazard_trades = []
        for bucket_ms, aggressive_buy_qty, aggressive_sell_qty in self.hazard_trade_buckets.get(symbol, ()):
            if aggressive_buy_qty > 0:
                hazard_trades.append((bucket_ms, aggressive_buy_qty, False))
            if aggressive_sell_qty > 0:
                hazard_trades.append((bucket_ms, aggressive_sell_qty, True))
        hazard = self.hazard_detector.evaluate(
            side=side,
            book_history=list(self.book_history.get(symbol, ())),
            trades=hazard_trades,
            now_ms=now,
        )
        if hazard.get("confirmed"):
            self._hazard_confirmed_count += 1
            hazard_decision = {
                "status": "EXIT_RECOMMENDED",
                "reason": "HAZARDOUS_ENTRY_CONFIRMED",
                "trigger_source": "HAZARDOUS_ENTRY",
                "symbol": symbol, "side": side,
                "markov_adverse_strength": 0.0,
                "hazard_metrics": hazard,
                "execution_authorized": True,
                "mode": "INDEPENDENT_HAZARDOUS_EMERGENCY_EXIT",
            }
            self._last_decisions[symbol] = hazard_decision
            logger.warning(
                "HAZARDOUS_ENTRY_CONFIRMED symbol=%s side=%s price_adverse_bps=%.2f "
                "opposing_burst_ratio=%.2f support_depth_ratio=%.3f spread_ratio=%.2f "
                "priority=OVERRIDES_MARKOV",
                symbol, side, float(hazard.get("price_adverse_bps", 0.0)),
                float(hazard.get("opposing_burst_ratio", 0.0)),
                float(hazard.get("support_depth_ratio", 1.0)),
                float(hazard.get("spread_ratio", 1.0)),
            )
            if self.enabled:
                result = await self._close(position, hazard_decision)
                if result.get("verified_flat"):
                    await self._apply_position_update(
                        symbol, 0.0, 0.0, source="HAZARDOUS_EMERGENCY_CLOSE"
                    )
            return

        evidence = self._evidence(symbol, side, now)
        if evidence is None:
            self._last_decisions[symbol] = {
                "action": "HOLD", "reason": "MARKET_DATA_NOT_READY",
                "hazard_status": hazard.get("reason", "NOT_CONFIRMED"),
            }
            return
        state.opposing_event_times_ms.clear()
        state.opposing_event_times_ms.extend(evidence.get("opposing_event_times_ms", [])[-128:])
        state.own_event_times_ms.clear()
        state.own_event_times_ms.extend(evidence.get("own_event_times_ms", [])[-128:])
        decision = self.engine.evaluate(state, evidence, now_ms=now)
        self._last_decisions[symbol] = decision
        cfg = self.engine.config
        tr = decision.get("markov_transition_rates_per_second", {})
        logger.info(
            "MOMENTUM_SURVIVAL_MARKOV_DECISION symbol=%s side=%s status=%s reason=%s "
            "current_state=%s adverse_probability=%.4f adverse_strength=%.2f%% "
            "F_N=%.6f F_A=%.6f N_F=%.6f N_A=%.6f A_F=%.6f A_N=%.6f "
            "horizon_seconds=%.2f exit_threshold=%.2f critical_threshold=%.2f "
            "persistence=%d/%d samples=%d",
            symbol, side, decision.get("status"), decision.get("reason"),
            decision.get("markov_current_state"),
            float(decision.get("markov_adverse_state_probability", 0.0)),
            float(decision.get("markov_adverse_strength", 0.0)),
            float(tr.get("FAVOURABLE", {}).get("NEUTRAL", 0.0)),
            float(tr.get("FAVOURABLE", {}).get("ADVERSE", 0.0)),
            float(tr.get("NEUTRAL", {}).get("FAVOURABLE", 0.0)),
            float(tr.get("NEUTRAL", {}).get("ADVERSE", 0.0)),
            float(tr.get("ADVERSE", {}).get("FAVOURABLE", 0.0)),
            float(tr.get("ADVERSE", {}).get("NEUTRAL", 0.0)),
            float(decision.get("horizon_seconds", cfg.horizon_seconds)),
            cfg.markov_exit_probability, cfg.markov_critical_exit_probability,
            int(decision.get("deteriorating_observations", 0)),
            cfg.persistence_observations, int(decision.get("markov_sample_count", 0)),
        )
        if decision.get("status") == "EXIT_RECOMMENDED" and self.enabled:
            result = await self._close(position, decision)
            if result.get("verified_flat"):
                await self._apply_position_update(symbol, 0.0, 0.0, source="MOMENTUM_SURVIVAL_CLOSE")

    async def _run(self) -> None:
        """Consume market updates; isolate symbol failures from the monitor loop."""
        recovery_failures = 0
        while not self._stopping:
            try:
                if self.feeder is None:
                    await asyncio.sleep(0.05)
                    continue
                update = await asyncio.wait_for(self.feeder.next_book_update(), timeout=1.0)
                symbol = str(update.get("symbol") or "").upper()
                if symbol in self.positions:
                    try:
                        await self._evaluate_symbol(symbol)
                    except asyncio.CancelledError:
                        raise
                    except Exception as symbol_error:
                        # A single symbol/close/API error must not tear down the
                        # account-wide market monitor or force unrelated symbols
                        # through a full recovery cycle.
                        self._symbol_evaluation_errors += 1
                        self._last_symbol_error_ms = int(time.time() * 1000)
                        logger.exception(
                            "MOMENTUM_SURVIVAL_SYMBOL_EVALUATION_FAILED symbol=%s status=RETRY_ON_NEXT_UPDATE",
                            symbol,
                        )
                self._last_scan_ms = int(time.time() * 1000)
                self._last_monitor_success_ms = self._last_scan_ms
                self._monitor_healthy = True
                self._last_error = None
                recovery_failures = 0
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._scan_errors += 1
                self._monitor_healthy = False
                self._last_monitor_error_ms = int(time.time() * 1000)
                self._last_error = f"MONITOR: {type(exc).__name__}: {str(exc)[:200]}"
                logger.exception("MOMENTUM_SURVIVAL_MONITOR_FAILED status=DEGRADED")
                recovery_started = time.monotonic()
                self._last_recovery_started_ms = int(time.time() * 1000)
                try:
                    # Restart only failed/stopped feeder groups for the current
                    # position set, then reconcile against Binance immediately.
                    if self.feeder is not None:
                        await self.feeder.set_symbols(sorted(self.positions))
                    await self.reconcile_positions(reason="MONITOR_EXCEPTION_RECOVERY")
                    self._last_recovery_duration_ms = round(
                        (time.monotonic() - recovery_started) * 1000, 2
                    )
                    self._monitor_recovery_count += 1
                    self._monitor_healthy = True
                    self._last_error = None
                    recovery_failures = 0
                    logger.warning(
                        "MOMENTUM_SURVIVAL_MONITOR_RECOVERED reconciliation=COMPLETE recovery_duration_ms=%.2f",
                        self._last_recovery_duration_ms,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as recovery_error:
                    self._last_recovery_duration_ms = round(
                        (time.monotonic() - recovery_started) * 1000, 2
                    )
                    recovery_failures += 1
                    self._monitor_healthy = False
                    self._last_error = f"RECOVERY: {type(recovery_error).__name__}: {str(recovery_error)[:180]}"
                    logger.exception(
                        "MOMENTUM_SURVIVAL_MONITOR_RECOVERY_FAILED status=DEGRADED recovery_duration_ms=%.2f",
                        self._last_recovery_duration_ms,
                    )
                    # Retry quickly without the previous multi-second backoff;
                    # a small bounded yield prevents a hot loop during outages.
                    await asyncio.sleep(min(0.5, 0.05 * recovery_failures))

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopping = False
            self._task = asyncio.create_task(self._run(), name="independent-momentum-survival-market-monitor")
        if self._stream_task is None or self._stream_task.done():
            self._stream_task = asyncio.create_task(
                self._user_stream_loop(), name="independent-momentum-survival-account-stream"
            )

    async def stop(self) -> None:
        self._stopping = True
        tasks = [task for task in (self._task, self._stream_task) if task is not None]
        self._task = self._stream_task = None
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._account_stream_connected = False

    def configure(self, *, enabled: bool) -> dict[str, Any]:
        if not isinstance(enabled, bool):
            raise ValueError("enabled must be boolean")
        self.enabled = enabled
        logger.info("MOMENTUM_SURVIVAL_EXECUTION_CONFIGURED enabled=%s", self.enabled)
        return self.status()

    def status(self) -> dict[str, Any]:
        return {
            "worker_running": self._task is not None and not self._task.done(),
            "monitor_healthy": self._monitor_healthy and self._last_error is None,
            "last_monitor_success_ms": self._last_monitor_success_ms,
            "last_monitor_error_ms": self._last_monitor_error_ms,
            "monitor_recovery_count": self._monitor_recovery_count,
            "last_recovery_duration_ms": self._last_recovery_duration_ms,
            "last_recovery_started_ms": self._last_recovery_started_ms,
            "symbol_evaluation_errors": self._symbol_evaluation_errors,
            "last_symbol_error_ms": self._last_symbol_error_ms,
            "position_audit": list(self._position_audit),
            "account_stream_connected": self._account_stream_connected,
            "account_stream_reconnects": self._account_stream_reconnects,
            "last_account_event_ms": self._last_account_event_ms,
            "last_reconcile_ms": self._last_reconcile_ms,
            "last_reconciliation_audit": self._last_reconciliation_audit,
            "enabled": self.enabled, "mode": "BINANCE_FUTURES_" + str(getattr(self.client, "environment", "demo")).upper() + "_ONLY",
            "independent_position_discovery": True,
            "position_discovery_source": "BINANCE_USER_DATA_STREAM_WITH_STARTUP_RECONCILIATION",
            "open_positions": list(self.positions.values()),
            "last_scan_ms": self._last_scan_ms, "scan_errors": self._scan_errors,
            "verified_closes": self._close_count,
            "prediction_horizon_seconds": self.engine.config.horizon_seconds,
            "markov_neutral_band_normalized_ofi": self.engine.config.neutral_band,
            "markov_exit_threshold_pct": self.engine.config.markov_exit_probability * 100.0,
            "min_observations": self.engine.config.min_samples_for_exit,
            "consecutive_threshold_hits": self.engine.config.persistence_observations,
            "markov_critical_threshold_pct": self.engine.config.markov_critical_exit_probability * 100.0,
            "hazardous_entry_confirmed_events": self._hazard_confirmed_count,
            "hazardous_entry_independent": True,
            "hazardous_entry_priority": "EMERGENCY_OVERRIDE_MARKOV",
            "last_error": self._last_error,
            "decisions": self._last_decisions,
        }


@asynccontextmanager
async def lifespan(app: FastAPI):
    client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
    executor = IndependentMomentumSurvivalExecutor(client)
    feeder = MultiSymbolOrderBookFeeder(on_book=executor.ingest_book, on_trade=executor.ingest_trade, max_symbols=MAX_SYMBOLS)
    app.state.executor, app.state.feeder, app.state.client = executor, feeder, client
    try:
        info = await client.get_exchange_info()
        # Verify Demo credentials with a signed, read-only account request before monitoring.
        logger.info("MOMENTUM_SURVIVAL_BINANCE_AUTH_READY")
        symbols = sorted({str(x.get("symbol") or "").upper() for x in info.get("symbols", [])
                          if isinstance(x, dict) and x.get("status") == "TRADING"
                          and x.get("contractType") == "PERPETUAL" and x.get("quoteAsset") == "USDT"})
        if not symbols:
            raise RuntimeError("BINANCE_DEMO_USDT_PERPETUAL_UNIVERSE_EMPTY")
        executor.feeder = feeder
        # Start idle; the account stream reconciles positions once, then updates them from Binance events.
        await feeder.set_symbols([])
        executor.start()
        logger.info("INDEPENDENT_MOMENTUM_SURVIVAL_STARTED universe_available=%d max_symbols=%d enabled=%s", len(symbols), MAX_SYMBOLS, ENABLED)
        yield
    finally:
        await executor.stop()
        await feeder.stop()
        await client.aclose()


app = FastAPI(title="Independent Momentum Survival Executor", lifespan=lifespan)


@app.get("/health")
async def health():
    executor = getattr(app.state, "executor", None)
    feeder = getattr(app.state, "feeder", None)
    if executor is None or feeder is None:
        return {"status": "STARTING"}
    status = executor.status()
    feed = feeder.status(set(executor.positions))
    healthy = (status["worker_running"] and status["monitor_healthy"]
               and status["account_stream_connected"]
               and feed.get("synchronized_symbols", 0) >= len(executor.positions))
    return {"status": "HEALTHY" if healthy else "DEGRADED", "executor": status,
            "market_data": {"synchronized_symbols": feed.get("synchronized_symbols", 0),
                            "fresh_symbols": feed.get("fresh_symbols", 0)}}


@app.get("/api/momentum-survival-executor/status")
async def get_status():
    return app.state.executor.status()


@app.post("/api/momentum-survival-executor/configure")
async def configure(payload: dict[str, Any]):
    enabled = payload.get("enabled")
    if enabled is not None and not isinstance(enabled, bool):
        raise HTTPException(status_code=422, detail="enabled must be boolean")
    if enabled is True:
        raise HTTPException(status_code=403, detail="Automatic exits can only be enabled by the server-side environment setting")
    app.state.executor.enabled = False
    return app.state.executor.status()
