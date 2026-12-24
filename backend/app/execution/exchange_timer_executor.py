"""Independent, opt-in timer exits for positions confirmed on Binance Futures Demo."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import time
from typing import Any

from app.execution.binance_demo_client import BinanceDemoError

logger = logging.getLogger(__name__)


class ExchangeTimerExecutor:
    """Owns timer registration, deadline checks and reduce-only exchange closes.

    It only manages positions explicitly registered after a confirmed entry fill.
    It never scans the account to discover positions and is disabled by default.
    """

    def __init__(self, client: Any, *, interval_seconds: float = 0.25, on_position_closed=None):
        self.client = client
        self.on_position_closed = on_position_closed
        self.interval_seconds = max(0.1, float(interval_seconds))
        self.enabled = False
        self.duration_seconds = 10.0
        self.positions: dict[str, dict[str, Any]] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._task: asyncio.Task | None = None
        self._stopping = False

    async def _cleanup_sibling_protection(self, row: dict[str, Any]) -> None:
        if not callable(self.on_position_closed):
            return
        symbol = str(row["symbol"]).upper()
        close_side = "SELL" if str(row.get("side") or "").upper() == "BUY" else "BUY"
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
                raise BinanceDemoError("Timer exit cannot identify a sibling protective order.")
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
            raise BinanceDemoError("Timer exit could not verify sibling protective-order cleanup.")

    async def _notify_ledger_closed(self, row: dict[str, Any], source: str) -> dict[str, Any] | None:
        if not callable(self.on_position_closed):
            return None
        result = await self.on_position_closed({
            "e": "ORDER_TRADE_UPDATE",
            "o": {"s": row["symbol"], "i": str(row.get("exchange_order_id") or source)},
        })
        status = str((result or {}).get("status") or "").upper()
        if status not in {"CLOSED", "RECONCILED", "IGNORED", "NO_EXIT_TRADES"}:
            raise BinanceDemoError("Timer exit is flat but Live risk-ledger reconciliation is incomplete.")
        return result

    def configure(self, *, enabled: bool | None = None,
                  duration_seconds: float | None = None) -> dict[str, Any]:
        if enabled is not None and not isinstance(enabled, bool):
            raise ValueError("enabled must be boolean")
        if duration_seconds is not None:
            duration = float(duration_seconds)
            if not math.isfinite(duration) or not 0.1 <= duration <= 86400:
                raise ValueError("duration_seconds must be between 0.1 and 86400")
            self.duration_seconds = duration
        if enabled is not None:
            self.enabled = enabled
            if not enabled:
                # Closing the checkbox gate also disarms every pending timer;
                # re-enabling later must not trigger an expired, stale timer.
                for trade_id in list(self.positions):
                    self.disarm(trade_id, reason="EXECUTOR_DISABLED_BY_OPERATOR")
        return self.status()

    def register_fill(self, *, trade_id: str, symbol: str, side: str,
                      quantity: float, entry_price: float,
                      filled_at_ms: int | None = None) -> dict[str, Any]:
        key = str(trade_id or "").strip()
        sym = str(symbol or "").strip().upper()
        direction = str(side or "").strip().upper()
        qty, price = float(quantity), float(entry_price)
        if not key or not sym.isalnum() or not sym.endswith("USDT"):
            raise ValueError("A unique trade_id and valid USDT symbol are required")
        if direction not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        if not math.isfinite(qty) or qty <= 0 or not math.isfinite(price) or price <= 0:
            raise ValueError("quantity and entry_price must be positive and finite")
        if key in self.positions:
            raise ValueError("trade_id already registered")
        if not self.enabled:
            logger.info("EXCHANGE_TIMER_REGISTRATION_BLOCKED reason=EXECUTOR_DISABLED trade_id=%s symbol=%s", key, sym)
            return {"trade_id": key, "symbol": sym, "status": "DISABLED", "registered": False}
        now_ms = int(filled_at_ms or time.time() * 1000)
        row = {
            "trade_id": key, "symbol": sym, "side": direction,
            "quantity": qty, "entry_price": price, "filled_at_ms": now_ms,
            "deadline_ms": now_ms + int(self.duration_seconds * 1000),
            "status": "REGISTERED", "close_client_order_id": None,
            "exchange_order_id": None, "last_error": None,
        }
        self.positions[key] = row
        self._locks[key] = asyncio.Lock()
        logger.info("EXCHANGE_TIMER_REGISTERED trade_id=%s symbol=%s deadline_ms=%s enabled=%s",
                    key, sym, row["deadline_ms"], self.enabled)
        return dict(row)

    def disarm(self, trade_id: str, *, reason: str = "POSITION_CLOSED_BY_OTHER_EXIT") -> bool:
        row = self.positions.get(str(trade_id))
        if row is None:
            return False
        if row["status"] == "REGISTERED":
            row["status"] = "DISARMED"
            row["disarm_reason"] = reason
            logger.info("EXCHANGE_TIMER_DISARMED trade_id=%s reason=%s", trade_id, reason)
        return True

    async def _position_amount(self, symbol: str) -> float:
        rows = await self.client.get_position_risk(symbol=symbol)
        matches = [r for r in rows if str(r.get("symbol", "")).upper() == symbol]
        if len(matches) > 1:
            raise BinanceDemoError(f"Ambiguous Binance position snapshot for {symbol}")
        try:
            amount = float(matches[0].get("positionAmt", 0)) if matches else 0.0
        except (TypeError, ValueError, OverflowError) as exc:
            raise BinanceDemoError(f"Invalid Binance position amount for {symbol}") from exc
        if not math.isfinite(amount):
            raise BinanceDemoError(f"Non-finite Binance position amount for {symbol}")
        return amount

    async def execute_due(self, trade_id: str, *, now_ms: int | None = None) -> dict[str, Any]:
        row = self.positions.get(trade_id)
        if row is None:
            raise ValueError("Unknown timer trade_id")
        async with self._locks[trade_id]:
            row = self.positions[trade_id]
            if not self.enabled or row["status"] not in {"REGISTERED", "LEDGER_RECONCILIATION_PENDING"}:
                return dict(row)
            now = int(now_ms or time.time() * 1000)
            if now < row["deadline_ms"]:
                return dict(row)
            row["status"] = "CLOSING"
            try:
                mode = await self.client.get_position_mode()
                if mode.get("dualSidePosition") is not False:
                    raise BinanceDemoError("Timer executor requires Binance One-way Mode")
                amount = await self._position_amount(row["symbol"])
                if abs(amount) <= 1e-12:
                    row["verified_flat"] = True
                    await self._cleanup_sibling_protection(row)
                    await self._notify_ledger_closed(row, "TIMER_ALREADY_FLAT")
                    row["status"] = "CLOSED_EXTERNALLY"
                    logger.info("EXCHANGE_TIMER_ALREADY_FLAT trade_id=%s symbol=%s",
                                trade_id, row["symbol"])
                    return dict(row)
                if (amount > 0) != (row["side"] == "BUY"):
                    raise BinanceDemoError("Binance position direction differs from registered fill")
                # Recheck immediately before the irreversible Binance POST.
                if not self.enabled or row["status"] != "CLOSING":
                    row["status"] = "DISARMED"
                    row["disarm_reason"] = "EXECUTOR_DISABLED_BEFORE_SUBMISSION"
                    return dict(row)
                close_side = "SELL" if amount > 0 else "BUY"
                digest = hashlib.sha256(trade_id.encode()).hexdigest()[:20]
                client_id = f"tmr{digest}"
                row["close_client_order_id"] = client_id
                try:
                    response = await self.client.close_position_market_order(
                        symbol=row["symbol"],
                        position_side="LONG" if amount > 0 else "SHORT",
                        side=close_side,
                        quantity=abs(amount),
                        client_order_id=client_id,
                    )
                    row["exchange_order_id"] = str(response.get("orderId") or "") or None
                except Exception as submit_error:
                    # A lost/ambiguous POST acknowledgement is not success. Check
                    # authoritative position state before deciding what happened.
                    after_error = await self._position_amount(row["symbol"])
                    if abs(after_error) > 1e-12:
                        raise submit_error
                remaining = await self._position_amount(row["symbol"])
                if abs(remaining) > 1e-12:
                    row["status"] = "CLOSE_FAILED"
                    row["last_error"] = f"Binance position remains open: {remaining}"
                    logger.error("EXCHANGE_TIMER_CLOSE_UNVERIFIED trade_id=%s symbol=%s amount=%s",
                                 trade_id, row["symbol"], remaining)
                    return dict(row)
                row["verified_flat"] = True
                row["closed_at_ms"] = int(time.time() * 1000)
                try:
                    await self._cleanup_sibling_protection(row)
                    await self._notify_ledger_closed(row, "TIMER_CLOSE")
                except Exception as ledger_error:
                    row["status"] = "LEDGER_RECONCILIATION_PENDING"
                    row["last_error"] = f"{type(ledger_error).__name__}: {str(ledger_error)[:180]}"
                    logger.exception("EXCHANGE_TIMER_LEDGER_RECONCILIATION_PENDING trade_id=%s symbol=%s", trade_id, row["symbol"])
                    return dict(row)
                row["status"] = "CLOSED_VERIFIED"
                row["last_error"] = None
                logger.info("EXCHANGE_TIMER_CLOSE_VERIFIED trade_id=%s symbol=%s order_id=%s",
                            trade_id, row["symbol"], row["exchange_order_id"])
            except Exception as exc:
                if row.get("verified_flat") is True:
                    row["status"] = "LEDGER_RECONCILIATION_PENDING"
                else:
                    row["status"] = "CLOSE_FAILED"
                row["last_error"] = f"{type(exc).__name__}: {str(exc)[:240]}"
                logger.exception("EXCHANGE_TIMER_CLOSE_FAILED trade_id=%s symbol=%s",
                                 trade_id, row["symbol"])
            return dict(row)

    async def _run(self) -> None:
        while not self._stopping:
            if self.enabled:
                now = int(time.time() * 1000)
                due = [key for key, row in self.positions.items()
                       if row["status"] in {"REGISTERED", "LEDGER_RECONCILIATION_PENDING"}
                       and now >= row["deadline_ms"]]
                for key in due:
                    await self.execute_due(key, now_ms=now)
            await asyncio.sleep(self.interval_seconds)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopping = False
            self._task = asyncio.create_task(self._run(), name="independent-exchange-timer")

    async def stop(self) -> None:
        self._stopping = True
        task, self._task = self._task, None
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def status(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "duration_seconds": self.duration_seconds,
            "worker_running": self._task is not None and not self._task.done(),
            "registered_positions": len(self.positions),
            "positions": [dict(row) for row in self.positions.values()],
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
        }
