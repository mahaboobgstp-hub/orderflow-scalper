"""Independent Binance Futures Demo percentage-to-TP closing executor.

Discovers only currently open account positions and their active Binance TP
orders. It does not subscribe to or scan the market universe and has no Flow,
Five-Equation, or Supabase dependency.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import time
from typing import Any

from app.execution.binance_demo_client import BinanceDemoError

logger = logging.getLogger(__name__)


class BinancePercentageExecutor:
    def __init__(self, client: Any, *, interval_seconds: float = 0.25, on_position_closed=None):
        self.client = client
        self.on_position_closed = on_position_closed
        self.interval_seconds = max(0.1, float(interval_seconds))
        self.enabled = False
        self.target_progress_pct = 70.0
        self.positions: dict[str, dict[str, Any]] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._task: asyncio.Task | None = None
        self._stopping = False
        self._healthy = False
        self._last_error: str | None = None
        self._last_reconcile_ms: int | None = None
        self._reconcile_count = 0

    async def _cleanup_sibling_protection(self, symbol: str, position_side: str) -> None:
        if not callable(self.on_position_closed):
            return
        close_side = "SELL" if str(position_side).upper() == "BUY" else "BUY"
        protective_types = {"STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}
        orders = await self.client.get_open_orders(symbol=symbol)
        for order in orders:
            if str(order.get("side") or "").upper() != close_side:
                continue
            order_type = str(order.get("type") or order.get("origType") or "").upper()
            if not (str(order.get("reduceOnly") or "").lower() == "true" or order_type in protective_types):
                continue
            order_id = order.get("orderId")
            if order_id is None:
                raise BinanceDemoError("Percentage exit cannot identify a sibling protective order.")
            if order.get("isAlgoOrder") or order.get("algoId") is not None:
                await self.client.cancel_algo_order(symbol=symbol, algo_id=order_id)
            else:
                await self.client.cancel_order(symbol=symbol, order_id=order_id)
        remaining = await self.client.get_open_orders(symbol=symbol)
        if any(
            str(item.get("side") or "").upper() == close_side
            and (str(item.get("reduceOnly") or "").lower() == "true"
                 or str(item.get("type") or item.get("origType") or "").upper() in protective_types)
            for item in remaining
        ):
            raise BinanceDemoError("Percentage exit could not verify sibling protective-order cleanup.")

    async def _notify_ledger_closed(self, symbol: str, order_id: str | None, source: str) -> dict[str, Any] | None:
        if not callable(self.on_position_closed):
            return None
        result = await self.on_position_closed({
            "e": "ORDER_TRADE_UPDATE",
            "o": {"s": symbol, "i": str(order_id or source)},
        })
        status = str((result or {}).get("status") or "").upper()
        if status not in {"CLOSED", "RECONCILED", "IGNORED", "NO_EXIT_TRADES"}:
            raise BinanceDemoError("Percentage exit is flat but Live risk-ledger reconciliation is incomplete.")
        return result

    def configure(self, *, enabled: bool | None = None,
                  target_progress_pct: float | None = None) -> dict[str, Any]:
        if enabled is not None:
            if not isinstance(enabled, bool):
                raise ValueError("enabled must be boolean")
            self.enabled = enabled
        if target_progress_pct is not None:
            pct = float(target_progress_pct)
            if not math.isfinite(pct) or not 1 <= pct <= 100:
                raise ValueError("target_progress_pct must be between 1 and 100")
            self.target_progress_pct = pct
        return self.status()

    @staticmethod
    def _key(symbol: str, side: str) -> str:
        return f"{symbol.upper()}:{side.upper()}"

    @staticmethod
    def _tp_for_position(orders: list[dict], symbol: str, close_side: str) -> float | None:
        candidates = []
        for order in orders:
            if str(order.get("symbol", "")).upper() != symbol:
                continue
            if str(order.get("side", "")).upper() != close_side:
                continue
            kind = str(order.get("type", order.get("orderType", ""))).upper()
            status = str(order.get("status", order.get("algoStatus", ""))).upper()
            if kind not in {"TAKE_PROFIT", "TAKE_PROFIT_MARKET"}:
                continue
            if status not in {"NEW", "ACCEPTED", "PENDING_NEW", ""}:
                continue
            try:
                trigger = float(order.get("stopPrice", order.get("triggerPrice", 0)))
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(trigger) and trigger > 0:
                candidates.append(trigger)
        if len(candidates) != 1:
            return None
        return candidates[0]

    async def reconcile(self) -> dict[str, Any]:
        """Refresh positions only while the operator checkbox gate is open."""
        if not self.enabled:
            return {"status": "DISABLED", "active_positions": 0, "positions": []}
        rows, orders = await asyncio.gather(
            self.client.get_position_risk(),
            self.client.get_all_open_orders(),
        )
        now = int(time.time() * 1000)
        found: dict[str, dict[str, Any]] = {}
        for raw in rows:
            symbol = str(raw.get("symbol", "")).upper()
            if not symbol.endswith("USDT"):
                continue
            try:
                amount = float(raw.get("positionAmt", 0))
                entry = float(raw.get("entryPrice", 0))
            except (TypeError, ValueError, OverflowError):
                continue
            if not math.isfinite(amount) or not math.isfinite(entry) or abs(amount) <= 1e-12 or entry <= 0:
                continue
            side = "BUY" if amount > 0 else "SELL"
            close_side = "SELL" if amount > 0 else "BUY"
            tp = self._tp_for_position(orders, symbol, close_side)
            key = self._key(symbol, side)
            previous = self.positions.get(key, {})
            found[key] = {
                "key": key, "symbol": symbol, "side": side,
                "quantity": abs(amount), "entry_price": entry,
                "take_profit_price": tp,
                "target_progress_pct": self.target_progress_pct,
                "trigger_price": (
                    entry + (tp - entry) * self.target_progress_pct / 100.0
                    if tp is not None else None
                ),
                "status": previous.get("status", "MONITORING" if tp else "WAITING_FOR_TP"),
                "close_order_id": previous.get("close_order_id"),
                "last_error": previous.get("last_error"),
                "last_seen_ms": now,
            }
            self._locks.setdefault(key, asyncio.Lock())
        for key, old in list(self.positions.items()):
            if key not in found and old.get("status") in {"MONITORING", "WAITING_FOR_TP", "CLOSE_FAILED", "LEDGER_RECONCILIATION_PENDING"}:
                try:
                    await self._cleanup_sibling_protection(old["symbol"], old["side"])
                    await self._notify_ledger_closed(old["symbol"], old.get("close_order_id"), "PERCENTAGE_EXTERNAL_FLAT")
                    old["status"] = "CLOSED_OR_NO_LONGER_OPEN"
                    old["verified_flat"] = True
                    old["closed_at_ms"] = now
                except Exception as exc:
                    old["status"] = "LEDGER_RECONCILIATION_PENDING"
                    old["last_error"] = f"{type(exc).__name__}: {str(exc)[:180]}"
                    logger.exception("PERCENTAGE_EXTERNAL_FLAT_LEDGER_RECONCILIATION_PENDING symbol=%s", old.get("symbol"))
        self.positions.update(found)
        self._last_reconcile_ms = now
        self._reconcile_count += 1
        self._healthy = True
        self._last_error = None
        logger.info("PERCENTAGE_EXECUTOR_RECONCILED active_positions=%d monitored=%d",
                    len(found), sum(1 for x in found.values() if x.get("take_profit_price")))
        return {"active_positions": len(found), "positions": list(found.values())}

    async def evaluate_position(self, key: str, *, now_ms: int | None = None) -> dict[str, Any]:
        row = self.positions.get(key)
        if row is None:
            raise ValueError("Unknown percentage-executor position")
        async with self._locks.setdefault(key, asyncio.Lock()):
            row = self.positions[key]
            if not self.enabled or row["status"] not in {"MONITORING", "CLOSE_FAILED"}:
                return dict(row)
            if not row.get("take_profit_price") or not row.get("trigger_price"):
                row["status"] = "WAITING_FOR_TP"
                return dict(row)
            try:
                # Executable side of the book: bid closes a long, ask closes a short.
                quote = await self.client.get_book_ticker(row["symbol"])
                market_price = float(quote["bidPrice"] if row["side"] == "BUY" else quote["askPrice"])
                if not math.isfinite(market_price) or market_price <= 0:
                    raise BinanceDemoError("Invalid executable quote")
                row["last_price"] = market_price
                row["last_price_at_ms"] = int(now_ms or time.time() * 1000)
                reached = (
                    market_price >= row["trigger_price"] if row["side"] == "BUY"
                    else market_price <= row["trigger_price"]
                )
                if not reached:
                    row["status"] = "MONITORING"
                    return dict(row)
                mode = await self.client.get_position_mode()
                if not self.enabled:
                    return dict(row)
                if mode.get("dualSidePosition") is not False:
                    raise BinanceDemoError("Percentage executor requires Binance One-way Mode")
                snapshot = await self.client.get_position_risk(symbol=row["symbol"])
                matches = [x for x in snapshot if str(x.get("symbol", "")).upper() == row["symbol"]]
                if len(matches) != 1:
                    raise BinanceDemoError("Ambiguous Binance position snapshot")
                amount = float(matches[0].get("positionAmt", 0))
                if abs(amount) <= 1e-12:
                    await self._cleanup_sibling_protection(row["symbol"], row["side"])
                    await self._notify_ledger_closed(row["symbol"], row.get("close_order_id"), "PERCENTAGE_ALREADY_FLAT")
                    row.update(status="CLOSED_EXTERNALLY", verified_flat=True)
                    return dict(row)
                if (amount > 0) != (row["side"] == "BUY"):
                    raise BinanceDemoError("Binance position direction changed; refusing close")
                if not self.enabled:
                    return dict(row)
                row["status"] = "CLOSING"
                digest = hashlib.sha256(key.encode()).hexdigest()[:20]
                client_id = "pct" + digest
                # Last gate check immediately before the Binance close request.
                if not self.enabled:
                    row["status"] = "MONITORING"
                    return dict(row)
                try:
                    response = await self.client.close_position_market_order(
                        symbol=row["symbol"],
                        position_side="LONG" if amount > 0 else "SHORT",
                        side="SELL" if amount > 0 else "BUY",
                        quantity=abs(amount),
                        client_order_id=client_id,
                    )
                    row["close_order_id"] = str(response.get("orderId") or "") or None
                except Exception as submit_error:
                    after_error = await self.client.get_position_risk(symbol=row["symbol"])
                    remaining_error = sum(float(x.get("positionAmt", 0)) for x in after_error
                                           if str(x.get("symbol", "")).upper() == row["symbol"])
                    if abs(remaining_error) > 1e-12:
                        raise submit_error
                after = await self.client.get_position_risk(symbol=row["symbol"])
                remaining = sum(float(x.get("positionAmt", 0)) for x in after
                                if str(x.get("symbol", "")).upper() == row["symbol"])
                if abs(remaining) > 1e-12:
                    raise BinanceDemoError(f"Binance position remains open after close: {remaining}")
                await self._cleanup_sibling_protection(row["symbol"], row["side"])
                await self._notify_ledger_closed(row["symbol"], row.get("close_order_id"), "PERCENTAGE_CLOSE")
                row.update(status="CLOSED_VERIFIED", verified_flat=True,
                           closed_at_ms=int(time.time() * 1000), last_error=None,
                           trigger_observed_price=market_price)
                logger.info("PERCENTAGE_EXECUTOR_CLOSE_VERIFIED symbol=%s side=%s trigger_price=%s observed_price=%s order_id=%s",
                            row["symbol"], row["side"], row["trigger_price"], market_price, row["close_order_id"])
            except Exception as exc:
                row["status"] = "CLOSE_FAILED"
                row["last_error"] = f"{type(exc).__name__}: {str(exc)[:240]}"
                logger.exception("PERCENTAGE_EXECUTOR_POSITION_ERROR symbol=%s", row["symbol"])
            return dict(row)

    async def _run(self) -> None:
        while not self._stopping:
            try:
                # The checkbox gates all executor activity, including account
                # reconciliation, position monitoring and close evaluation.
                if self.enabled:
                    now_ms = int(time.time() * 1000)
                    if self._last_reconcile_ms is None or now_ms - self._last_reconcile_ms >= 2000:
                        await self.reconcile()
                    if self.enabled:
                        due = [key for key, row in self.positions.items()
                               if row.get("status") in {"MONITORING", "CLOSE_FAILED"}]
                        for key in due:
                            await self.evaluate_position(key)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._healthy = False
                self._last_error = f"{type(exc).__name__}: {str(exc)[:240]}"
                logger.exception("PERCENTAGE_EXECUTOR_MONITOR_FAILED")
            await asyncio.sleep(self.interval_seconds)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopping = False
            self._task = asyncio.create_task(self._run(), name="independent-percentage-executor")

    async def stop(self) -> None:
        self._stopping = True
        task, self._task = self._task, None
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def status(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled, "target_progress_pct": self.target_progress_pct,
            "worker_running": self._task is not None and not self._task.done(),
            "healthy": self._healthy, "last_error": self._last_error,
            "last_reconcile_ms": self._last_reconcile_ms,
            "reconcile_count": self._reconcile_count,
            "active_positions": sum(1 for p in self.positions.values()
                                    if p.get("status") in {"MONITORING", "WAITING_FOR_TP", "CLOSE_FAILED"}),
            "positions": [dict(p) for p in self.positions.values()],
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "storage": "PROCESS_MEMORY",
        }
