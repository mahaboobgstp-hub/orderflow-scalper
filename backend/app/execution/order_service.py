
import asyncio
import math
import logging
import sqlite3
import time
from decimal import Decimal, InvalidOperation

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.risk_ledger import RiskLimits, ReservationRejected, SQLiteRiskLedger


logger = logging.getLogger(__name__)


class OrderRejected(ValueError):
    pass


class DemoOrderService:
    def __init__(self, *, client=None, risk_ledger=None):
        self.client = client or BinanceDemoClient()
        self.risk_ledger = risk_ledger or SQLiteRiskLedger()
        # Serialize account-wide reconciliation against the entry-to-protection
        # critical section. A private-stream reconnect must never inspect a
        # freshly filled position between its fill and durable SL/TP confirmation.
        self._exchange_state_lock = asyncio.Lock()
        # Manual operator orders are isolated from autonomous account-wide reconciliation.
        self._manual_exchange_state_lock = asyncio.Lock()

    def reserve_entry_risk(self, *, idempotency_key: str, client_order_id: str, symbol: str, side: str, quantity: float, entry_price: float, stop_loss_price: float, leverage: float, equity: float, fee_rate: float = 0.0004, limits: RiskLimits = RiskLimits(), now_ms: int | None = None, execution_mode: str = "AUTONOMOUS_DEMO") -> dict:
        """Atomic service-level reservation; this does not submit an exchange order."""
        try:
            reservation_args = {
                "idempotency_key": idempotency_key,
                "client_order_id": client_order_id,
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "entry_price": entry_price,
                "stop_loss_price": stop_loss_price,
                "leverage": leverage,
                "equity": equity,
                "fee_rate": fee_rate,
                "limits": limits,
                "now_ms": now_ms,
            }
            if execution_mode != "AUTONOMOUS_DEMO":
                reservation_args["execution_mode"] = execution_mode
            return self.risk_ledger.reserve_entry(**reservation_args)
        except ReservationRejected as exc:
            raise OrderRejected(str(exc)) from exc
        except sqlite3.Error as exc:
            raise OrderRejected("Risk ledger unavailable; fail closed. No order may be submitted.") from exc

    @staticmethod
    def _decimal(value, field_name: str) -> Decimal:
        try:
            result = Decimal(str(value))
        except (InvalidOperation, TypeError, ValueError):
            raise OrderRejected(f"Invalid {field_name}.")

        if not result.is_finite():
            raise OrderRejected(f"Invalid {field_name}.")

        return result

    async def get_symbol_filters(self, symbol: str) -> dict:
        """Return validated Binance Futures Demo market filters for sizing."""
        sym = str(symbol or "").strip().upper()
        exchange_info = await self.client.get_exchange_info()
        symbol_info = next(
            (item for item in exchange_info.get("symbols", []) if item.get("symbol") == sym),
            None,
        )
        if not symbol_info or symbol_info.get("status") != "TRADING":
            raise OrderRejected(f"{sym} is not available for trading on Binance Futures Demo.")
        if "MARKET" not in symbol_info.get("orderTypes", []):
            raise OrderRejected(f"Market orders are not supported for {sym}.")
        filters = {item.get("filterType"): item for item in symbol_info.get("filters", [])}
        lot = filters.get("MARKET_LOT_SIZE") or filters.get("LOT_SIZE")
        price = filters.get("PRICE_FILTER")
        if not lot or not price:
            raise OrderRejected(f"Market quantity/price filters are unavailable for {sym}.")
        min_notional = 0.0
        notional_filter = filters.get("MIN_NOTIONAL") or filters.get("NOTIONAL")
        if notional_filter:
            field = "notional" if notional_filter.get("filterType") == "MIN_NOTIONAL" else "minNotional"
            applies = notional_filter.get("applyToMarket", False) if field == "notional" else notional_filter.get("applyMinToMarket", False)
            if applies:
                min_notional = float(self._decimal(notional_filter.get(field, 0), "minimum notional"))
        return {
            "quantity_step": float(self._decimal(lot.get("stepSize", 0), "quantity step")),
            "min_quantity": float(self._decimal(lot.get("minQty", 0), "minimum quantity")),
            "max_quantity": float(self._decimal(lot.get("maxQty", 0), "maximum quantity")),
            "price_tick": float(self._decimal(price.get("tickSize", 0), "price tick")),
            "min_notional": min_notional,
            "symbol_status": symbol_info.get("status"),
        }

    async def _validate_exchange_rules(
        self,
        symbol: str,
        quantity: Decimal,
    ) -> None:
        # Fetch exchange trading information
        exchange_info = await self.client.get_exchange_info()

        symbol_info = next(
            (
                item
                for item in exchange_info.get("symbols", [])
                if item.get("symbol") == symbol
            ),
            None,
        )

        if not symbol_info:
            raise OrderRejected(
                f"{symbol} is not available on Binance Futures Demo."
            )

        # Check whether the symbol is currently tradable
        if symbol_info.get("status") != "TRADING":
            raise OrderRejected(
                f"{symbol} is not currently trading."
            )

        # Check whether market orders are supported
        order_types = symbol_info.get("orderTypes", [])

        if "MARKET" not in order_types:
            raise OrderRejected(
                f"Market orders are not supported for {symbol}."
            )

        filters = {
            item.get("filterType"): item
            for item in symbol_info.get("filters", [])
        }

        # Prefer MARKET_LOT_SIZE for market orders.
        # Fall back to LOT_SIZE if necessary.
        lot_filter = filters.get("MARKET_LOT_SIZE")

        if not lot_filter:
            lot_filter = filters.get("LOT_SIZE")

        if not lot_filter:
            raise OrderRejected(
                f"Quantity rules are unavailable for {symbol}."
            )

        min_qty = self._decimal(
            lot_filter.get("minQty", 0),
            "minimum quantity",
        )

        max_qty = self._decimal(
            lot_filter.get("maxQty", 0),
            "maximum quantity",
        )

        step_size = self._decimal(
            lot_filter.get("stepSize", 0),
            "quantity step size",
        )

        if min_qty > 0 and quantity < min_qty:
            raise OrderRejected(
                f"Quantity is below the exchange minimum "
                f"of {min_qty}."
            )

        if max_qty > 0 and quantity > max_qty:
            raise OrderRejected(
                f"Quantity exceeds the exchange maximum "
                f"of {max_qty}."
            )

        # Check quantity is an exact multiple of step size
        if step_size > 0:
            if quantity % step_size != 0:
                raise OrderRejected(
                    f"Quantity must be a multiple of {step_size}."
                )

        # Check minimum notional when the exchange applies it
        notional_filter = (
            filters.get("MIN_NOTIONAL")
            or filters.get("NOTIONAL")
        )

        if notional_filter:
            if notional_filter.get("filterType") == "MIN_NOTIONAL":
                min_notional = self._decimal(
                    notional_filter.get("notional", 0),
                    "minimum notional",
                )
                applies_to_market = notional_filter.get(
                    "applyToMarket", False
                )
            else:
                min_notional = self._decimal(
                    notional_filter.get("minNotional", 0),
                    "minimum notional",
                )
                applies_to_market = notional_filter.get(
                    "applyMinToMarket", False
                )

            if applies_to_market and min_notional > 0:
                price_data = await self.client.get_symbol_price(symbol)

                market_price = self._decimal(
                    price_data.get("price"),
                    "market price",
                )

                if market_price <= 0:
                    raise OrderRejected(
                        "Unable to validate minimum notional: "
                        "invalid market price."
                    )

                estimated_notional = quantity * market_price

                if estimated_notional < min_notional:
                    raise OrderRejected(
                        f"Estimated order value {estimated_notional} "
                        f"is below the exchange minimum "
                        f"notional of {min_notional}."
                    )

    async def _symbol_position_amount_or_flat(self, symbol: str) -> Decimal:
        """Return a verified symbol position amount; V3 empty rows mean flat."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise OrderRejected("A valid symbol is required for position reconciliation.")
        rows = await self.client.get_position_risk(symbol=sym)
        if not isinstance(rows, list) or any(not isinstance(item, dict) for item in rows):
            raise OrderRejected("Exchange position snapshot is malformed or ambiguous.")
        if any(str(item.get("symbol", "")).upper() != sym for item in rows):
            raise OrderRejected("Symbol-scoped exchange position snapshot returned a foreign symbol.")
        if len(rows) > 1:
            raise OrderRejected("Exchange position snapshot contains multiple one-way rows.")
        if not rows:
            return Decimal("0")
        return self._decimal(rows[0].get("positionAmt", 0), "exchange position amount")

    def _risk_action(self, method_name: str, *args, **kwargs):
        try:
            return getattr(self.risk_ledger, method_name)(*args, **kwargs)
        except ReservationRejected as exc:
            raise OrderRejected(str(exc)) from exc
        except sqlite3.Error as exc:
            raise OrderRejected("Risk ledger unavailable; fail closed. No order may be submitted.") from exc

    def mark_entry_submission_started(self, idempotency_key: str, now_ms: int | None = None) -> dict:
        return self._risk_action("mark_submission_started", idempotency_key, now_ms=now_ms)

    def release_entry_pre_submission(self, idempotency_key: str, *, reason: str, now_ms: int | None = None) -> dict:
        return self._risk_action(
            "release_pre_submission", idempotency_key,
            reason=reason, preflight_completed=True, submission_not_started=True,
            now_ms=now_ms,
        )

    def mark_entry_submitted(self, idempotency_key: str, exchange_order_id: str, now_ms: int | None = None) -> dict:
        return self._risk_action("mark_submitted", idempotency_key, exchange_order_id, now_ms=now_ms)

    def mark_entry_unknown(self, idempotency_key: str, now_ms: int | None = None) -> dict:
        return self._risk_action("mark_unknown", idempotency_key, now_ms=now_ms)

    def record_entry_fill(self, idempotency_key: str, *, fill_id: str, quantity: float, notional: float, order_id: str | None = None, now_ms: int | None = None) -> dict:
        result = self._risk_action("record_fill", idempotency_key, fill_id=fill_id, quantity=quantity, notional=notional, order_id=order_id, now_ms=now_ms)
        breaches = result.get("risk_breach") if isinstance(result, dict) else None
        if breaches:
            # The database transaction has already persisted the fill and activated
            # the durable kill switch. Surface the breach so no protection workflow
            # or subsequent entry can treat this position as healthy.
            raise OrderRejected("POST_FILL_RISK_BREACH:" + ",".join(str(item) for item in breaches))
        return result

    async def _persist_authoritative_order_fills(self, *, symbol: str, order_id: str,
                                                  expected_quantity: Decimal,
                                                  expected_notional: Decimal,
                                                  idempotency_key: str) -> dict:
        """Persist each Binance trade fill exactly once; never infer fills from an order ACK."""
        trades = await self.client.get_user_trades(symbol=symbol, order_id=order_id, limit=1000)
        if not isinstance(trades, list) or not trades or len(trades) >= 1000:
            raise OrderRejected("Authoritative per-trade fill history is missing or truncated.")
        parsed = []
        for trade in trades:
            if not isinstance(trade, dict) or trade.get("id") is None:
                raise OrderRejected("Binance trade history omitted a unique fill ID.")
            qty = self._decimal(trade.get("qty"), "trade fill quantity")
            price = self._decimal(trade.get("price"), "trade fill price")
            quote = self._decimal(trade.get("quoteQty", qty * price), "trade fill notional")
            if qty <= 0 or price <= 0 or quote <= 0:
                raise OrderRejected("Binance returned a non-positive trade fill.")
            parsed.append((str(trade["id"]), qty, quote))
        total_qty = sum((item[1] for item in parsed), Decimal("0"))
        total_quote = sum((item[2] for item in parsed), Decimal("0"))
        tolerance_qty = max(Decimal("1e-12"), expected_quantity * Decimal("1e-9"))
        tolerance_quote = max(Decimal("1e-8"), expected_notional * Decimal("1e-9"))
        if abs(total_qty - expected_quantity) > tolerance_qty or abs(total_quote - expected_notional) > tolerance_quote:
            raise OrderRejected("Binance per-trade fills do not reconcile to the authoritative order cumulative totals.")
        results = []
        for fill_id, qty, quote in parsed:
            results.append(self.record_entry_fill(
                idempotency_key, fill_id=f"BINANCE:{order_id}:{fill_id}",
                quantity=float(qty), notional=float(quote), order_id=str(order_id),
            ))
        return {"fill_count": len(results), "filled_quantity": float(total_qty),
                "filled_notional": float(total_quote), "events": results}

    def release_entry_confirmed(
        self,
        idempotency_key: str,
        *,
        reason: str,
        exchange_status: str,
        client_order_id: str,
        reconciliation_id: str,
        now_ms: int | None = None,
    ) -> dict:
        """Release reservation only from a terminal, reconciled exchange result."""
        return self._risk_action(
            "release_confirmed",
            idempotency_key,
            reason=reason,
            exchange_status=exchange_status,
            client_order_id=client_order_id,
            reconciliation_id=reconciliation_id,
            now_ms=now_ms,
        )

    def reconcile_entry_unknown(self, idempotency_key: str, *, reconciliation_id: str, exchange_status: str, client_order_id: str, order_id: str | None = None, filled_quantity: float, filled_notional: float, now_ms: int | None = None) -> dict:
        return self._risk_action("resolve_unknown", idempotency_key, reconciliation_id=reconciliation_id, exchange_status=exchange_status, client_order_id=client_order_id, order_id=order_id, filled_quantity=filled_quantity, filled_notional=filled_notional, now_ms=now_ms)

    def close_position_confirmed(self, idempotency_key: str, *, net_pnl: float, now_ms: int | None = None) -> dict:
        return self._risk_action("record_close", idempotency_key, net_pnl=net_pnl, now_ms=now_ms)

    def register_protection(self, idempotency_key: str, *, role: str, side: str, trigger_price: float, client_order_id: str, now_ms: int | None = None) -> dict:
        return self._risk_action("register_protection", idempotency_key, role=role, side=side, trigger_price=trigger_price, client_order_id=client_order_id, now_ms=now_ms)

    def mark_protection_submitted(self, protection_id: str, exchange_order_id: str, now_ms: int | None = None) -> dict:
        return self._risk_action("mark_protection_submitted", protection_id, exchange_order_id, now_ms=now_ms)

    def confirm_protection(self, protection_id: str, *, exchange_order_id: str, exchange_status: str, verified_values: dict, position_quantity: float, now_ms: int | None = None) -> dict:
        return self._risk_action("confirm_protection", protection_id, exchange_order_id=exchange_order_id, exchange_status=exchange_status, verified_values=verified_values, position_quantity=position_quantity, now_ms=now_ms)

    def mark_protection_unknown(self, protection_id: str, now_ms: int | None = None) -> dict:
        return self._risk_action("mark_protection_unknown", protection_id, now_ms=now_ms)

    def mark_protection_failed(self, protection_id: str, *, reason: str, now_ms: int | None = None) -> dict:
        return self._risk_action("mark_protection_failed", protection_id, reason=reason, now_ms=now_ms)

    def cancel_protection_confirmed(self, protection_id: str, *, exchange_status: str, now_ms: int | None = None) -> dict:
        return self._risk_action("cancel_protection_confirmed", protection_id, exchange_status=exchange_status, now_ms=now_ms)

    def reconcile_protection(self, protection_id: str, *, reconciliation_id: str, client_order_id: str, exchange_status: str, exchange_order_id: str | None = None, now_ms: int | None = None) -> dict:
        return self._risk_action("reconcile_protection", protection_id, reconciliation_id=reconciliation_id, client_order_id=client_order_id, exchange_status=exchange_status, exchange_order_id=exchange_order_id, now_ms=now_ms)

    def protection_status(self, idempotency_key: str) -> dict:
        return self._risk_action("protection_status", idempotency_key)

    async def execute_protected_demo_order(
        self,
        *,
        idempotency_key: str,
        client_order_id: str,
        symbol: str,
        side: str,
        quantity: float,
        entry_price: float,
        stop_loss_price: float,
        take_profit_price: float,
        stop_loss_pct: float | None = None,
        take_profit_pct: float | None = None,
        leverage: float,
        equity: float,
        limits: RiskLimits = RiskLimits(),
        max_slippage_pct: float = 0.2,
        preflight_timeout_seconds: float = 8.0,
        submission_deadline_ms: int | None = None,
        execution_mode: str = "AUTONOMOUS_DEMO",
    ) -> dict:
        """Run the full entry/fill/SL/TP lifecycle under its execution-mode lock."""
        execution_lock = self._manual_exchange_state_lock if str(execution_mode).upper() == "MANUAL_DEMO" else self._exchange_state_lock
        async with execution_lock:
            return await self._execute_protected_demo_order_locked(
                idempotency_key=idempotency_key,
                client_order_id=client_order_id,
                symbol=symbol,
                side=side,
                quantity=quantity,
                entry_price=entry_price,
                stop_loss_price=stop_loss_price,
                take_profit_price=take_profit_price,
                stop_loss_pct=stop_loss_pct,
                take_profit_pct=take_profit_pct,
                leverage=leverage,
                equity=equity,
                limits=limits,
                max_slippage_pct=max_slippage_pct,
                preflight_timeout_seconds=preflight_timeout_seconds,
                submission_deadline_ms=submission_deadline_ms,
                execution_mode=execution_mode,
            )

    async def _execute_protected_demo_order_locked(
        self,
        *,
        idempotency_key: str,
        client_order_id: str,
        symbol: str,
        side: str,
        quantity: float,
        entry_price: float,
        stop_loss_price: float,
        take_profit_price: float,
        stop_loss_pct: float | None = None,
        take_profit_pct: float | None = None,
        leverage: float,
        equity: float,
        limits: RiskLimits = RiskLimits(),
        max_slippage_pct: float = 0.2,
        preflight_timeout_seconds: float = 8.0,
        submission_deadline_ms: int | None = None,
        execution_mode: str = "AUTONOMOUS_DEMO",
    ) -> dict:
        """Execute one fully guarded Binance Futures Demo order.

        This method is deliberately separate from place_market_order. Callers
        must feature-gate it and provide authenticated, verified account equity.
        Ambiguous outcomes and protection failures remain recorded per order.
        Only autonomous execution may activate the global persistent halt. It never targets a live Binance host.
        """
        def activate_global_halt(reason: str):
            if execution_mode != "MANUAL_DEMO":
                self.risk_ledger.set_kill_switch(True, reason)

        sym = str(symbol or "").strip().upper()
        direction = str(side or "").strip().upper()
        qty = self._decimal(quantity, "quantity")
        entry = self._decimal(entry_price, "entry_price")
        stop = self._decimal(stop_loss_price, "stop_loss_price")
        take = self._decimal(take_profit_price, "take_profit_price")
        lev = self._decimal(leverage, "leverage")
        wallet = self._decimal(equity, "account equity")
        if direction not in {"BUY", "SELL"} or min(qty, entry, stop, take, lev, wallet) <= 0:
            raise OrderRejected("Invalid demo order parameters.")
        if direction == "BUY" and not (stop < entry < take):
            raise OrderRejected("LONG order requires stop-loss < entry < take-profit.")
        if direction == "SELL" and not (take < entry < stop):
            raise OrderRejected("SHORT order requires take-profit < entry < stop-loss.")
        if (stop_loss_pct is None) != (take_profit_pct is None):
            raise OrderRejected("Stop-loss and take-profit percentages must be supplied together.")
        stop_pct = self._decimal(stop_loss_pct, "stop-loss percentage") if stop_loss_pct is not None else None
        take_pct = self._decimal(take_profit_pct, "take-profit percentage") if take_profit_pct is not None else None
        if stop_pct is not None and (not Decimal("0") < stop_pct < Decimal("50") or not Decimal("0") < take_pct < Decimal("100")):
            raise OrderRejected("Protective percentages are outside the supported range.")
        if lev != lev.to_integral_value():
            raise OrderRejected("Binance Futures Demo leverage must be an integer.")

        # The preflight budget is a TOTAL wall-clock budget, not a fresh timeout
        # for every sequential Binance request. Independent read-only checks run
        # concurrently and every failure retains its exact stage and exception.
        timeout_seconds = max(1.0, min(15.0, float(preflight_timeout_seconds)))
        preflight_started = time.monotonic()
        preflight_deadline = preflight_started + timeout_seconds

        async def preflight_call(stage: str, awaitable):
            remaining = preflight_deadline - time.monotonic()
            if remaining <= 0:
                raise OrderRejected(
                    f"Demo preflight total deadline exceeded before {stage} "
                    f"({timeout_seconds:.2f}s budget)."
                )
            try:
                return await asyncio.wait_for(awaitable, timeout=remaining)
            except asyncio.TimeoutError as exc:
                elapsed = time.monotonic() - preflight_started
                logger.exception(
                    "Binance Demo preflight timed out: stage=%s symbol=%s elapsed_ms=%d budget_ms=%d",
                    stage, sym, int(elapsed * 1000), int(timeout_seconds * 1000),
                )
                raise asyncio.TimeoutError(
                    f"Demo preflight timed out at {stage} after {elapsed:.2f}s "
                    f"(total budget {timeout_seconds:.2f}s)."
                ) from exc
            except OrderRejected:
                raise
            except Exception as exc:
                elapsed = time.monotonic() - preflight_started
                logger.exception(
                    "Binance Demo preflight failed: stage=%s symbol=%s exception_type=%s elapsed_ms=%d",
                    stage, sym, type(exc).__name__, int(elapsed * 1000),
                )
                detail = " ".join(str(exc).split())[:160]
                raise OrderRejected(
                    f"Demo preflight failed at {stage}: {type(exc).__name__}"
                    + (f": {detail}" if detail else "")
                ) from exc

        async def preflight_batch(calls):
            tasks = [asyncio.create_task(preflight_call(stage, awaitable)) for stage, awaitable in calls]
            try:
                remaining = preflight_deadline - time.monotonic()
                if remaining <= 0:
                    raise OrderRejected(
                        f"Demo preflight total deadline exceeded before parallel account checks "
                        f"({timeout_seconds:.2f}s budget)."
                    )
                return await asyncio.wait_for(asyncio.gather(*tasks), timeout=remaining)
            except BaseException:
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                raise

        await preflight_call("EXCHANGE_SYMBOL_RULES", self._validate_exchange_rules(sym, qty))
        protection_filters = await preflight_call("PROTECTION_PRICE_TICK", self.get_symbol_filters(sym))
        mode, position_amount, open_orders, quote = await preflight_batch([
            ("POSITION_MODE", self.client.get_position_mode()),
            ("POSITION_RISK", self._symbol_position_amount_or_flat(sym)),
            ("OPEN_ORDERS_STANDARD_AND_ALGO", self.client.get_open_orders(symbol=sym)),
            ("EXECUTABLE_BOOK_TICKER", self.client.get_book_ticker(sym)),
        ])
        if bool(mode.get("dualSidePosition")):
            raise OrderRejected("Hedge mode is unsupported by the Stage 6.7 one-way Demo coordinator.")
        manual_aggregate_protection = None
        if execution_mode != "MANUAL_DEMO":
            if abs(position_amount) > Decimal("1e-12"):
                raise OrderRejected("A verified flat one-way Demo position is required before entry.")
            if open_orders:
                raise OrderRejected("Existing Demo open orders must be reconciled before a new entry.")
        elif abs(position_amount) > Decimal("1e-12"):
            # An add-on inherits the first confirmed Manual Demo closePosition
            # exit pair. Binance one-way mode has one net position per symbol;
            # placing another independent closePosition pair can be rejected or
            # create competing exits. Never add to an unprotected/ambiguous net.
            active_rows = self.risk_ledger.get_open_positions()
            symbol_active_rows = [
                row for row in active_rows
                if str(row.get("symbol") or "").upper() == sym
                and str(row.get("status") or "").upper() in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL", "OPEN"}
            ]
            if any(
                str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() != "MANUAL_DEMO"
                or str(row.get("status") or "").upper() != "OPEN"
                or str(row.get("side") or "").upper() != direction
                for row in symbol_active_rows
            ):
                raise OrderRejected("Manual add-on blocked: the existing symbol position has an autonomous, opposite-side, or unresolved reservation.")
            manual_rows = [
                row for row in symbol_active_rows
                if str(row.get("execution_mode") or "").upper() == "MANUAL_DEMO"
                and str(row.get("status") or "").upper() == "OPEN"
            ]
            aggregate_quantity = sum(
                (self._decimal(row.get("filled_quantity", 0), "existing Manual Demo filled quantity") for row in manual_rows),
                Decimal("0"),
            )
            signed_aggregate = aggregate_quantity if direction == "BUY" else -aggregate_quantity
            aggregate_tolerance = max(Decimal("1e-10"), abs(signed_aggregate) * Decimal("1e-8"))
            if aggregate_quantity <= 0 or abs(position_amount - signed_aggregate) > aggregate_tolerance:
                raise OrderRejected("Manual add-on blocked: exchange net quantity does not match the existing confirmed Manual Demo reservations.")
            owners = []
            for row in manual_rows:
                coverage = self.risk_ledger.protection_status(str(row["idempotency_key"]))
                if coverage.get("protected") is True:
                    owners.append((row, coverage))
            if len(owners) != 1:
                raise OrderRejected("Manual add-on blocked: exactly one confirmed aggregate SL/TP protection owner is required for the existing net position.")
            owner_row, owner_coverage = owners[0]
            owner_orders = owner_coverage.get("orders", [])
            if len(owner_orders) != 2 or {item.get("role") for item in owner_orders} != {"STOP_LOSS", "TAKE_PROFIT"}:
                raise OrderRejected("Manual add-on blocked: aggregate protection must contain one confirmed stop-loss and one confirmed take-profit.")
            open_client_ids = {
                str(item.get("clientOrderId") or item.get("origClientOrderId") or "")
                for item in open_orders if isinstance(item, dict)
            }
            if any(item.get("status") != "CONFIRMED" or not item.get("exchange_order_id")
                   or str(item.get("client_order_id") or "") not in open_client_ids for item in owner_orders):
                raise OrderRejected("Manual add-on blocked: existing aggregate Algo exits are not both visible as active on Binance.")
            verified_triggers = {}
            for item in owner_orders:
                expected_type = "STOP_MARKET" if item["role"] == "STOP_LOSS" else "TAKE_PROFIT_MARKET"
                verified = await self.client.verify_protective_algo_order(
                    symbol=sym,
                    algo_id=str(item["exchange_order_id"]),
                    client_algo_id=str(item["client_order_id"]),
                    expected_side=str(item["side"]),
                    expected_type=expected_type,
                    expected_trigger=float(item["trigger_price"]),
                )
                if not verified.get("verified"):
                    raise OrderRejected("Manual add-on blocked: existing aggregate protective exit could not be independently verified.")
                verified_triggers[item["role"]] = self._decimal(
                    verified["verified_values"]["trigger_price"], "existing aggregate protective trigger",
                )
            owner_stop = verified_triggers["STOP_LOSS"]
            owner_take = verified_triggers["TAKE_PROFIT"]
            manual_aggregate_protection = {
                "owner_key": str(owner_row["idempotency_key"]),
                "coverage": owner_coverage,
                "stop": owner_stop,
                "take": owner_take,
                "quantity": aggregate_quantity,
            }
        slip_limit = self._decimal(max_slippage_pct, "maximum slippage percentage")
        if slip_limit <= 0 or slip_limit > Decimal("2"):
            raise OrderRejected("Maximum slippage must be greater than zero and no more than 2%.")
        executable = self._decimal(quote.get("askPrice" if direction == "BUY" else "bidPrice"), "executable book price")
        if executable <= 0:
            raise OrderRejected("Executable bid/ask is unavailable; entry is blocked.")
        adverse = ((executable - entry) / entry * 100) if direction == "BUY" else ((entry - executable) / entry * 100)
        if adverse > slip_limit:
            raise OrderRejected("Pre-trade slippage guard rejected the executable price.")
        if manual_aggregate_protection:
            existing_stop = manual_aggregate_protection["stop"]
            existing_take = manual_aggregate_protection["take"]
            if direction == "BUY" and not existing_stop < executable < existing_take:
                raise OrderRejected("Manual add-on blocked: executable price is outside the existing aggregate stop/target interval.")
            if direction == "SELL" and not existing_take < executable < existing_stop:
                raise OrderRejected("Manual add-on blocked: executable price is outside the existing aggregate target/stop interval.")
        reservation = self.reserve_entry_risk(
            idempotency_key=idempotency_key,
            client_order_id=client_order_id,
            symbol=sym,
            side=direction,
            quantity=float(qty),
            entry_price=float(entry),
            stop_loss_price=float(stop),
            leverage=float(lev),
            equity=float(wallet),
            limits=limits,
            execution_mode=execution_mode,
        )
        if reservation.get("status") != "RESERVED":
            raise OrderRejected("Idempotent order key already exists; reconcile its persisted state instead of resubmitting.")
        if reservation.get("submission_started"):
            try:
                self.mark_entry_unknown(idempotency_key)
            except Exception:
                pass
            raise OrderRejected("The submission boundary was already crossed for this idempotency key; reconcile the existing order instead of resubmitting.")

        manual_protection_plan_ids = {}
        if execution_mode == "MANUAL_DEMO" and not manual_aggregate_protection:
            planned_exit_side = "SELL" if direction == "BUY" else "BUY"
            for role, trigger, suffix in (
                ("STOP_LOSS", float(stop), "STOP"),
                ("TAKE_PROFIT", float(take), "TAKE"),
            ):
                protection_id = f"{idempotency_key}:{role}"
                protection_client_id = f"{client_order_id[:30]}_{suffix}"
                try:
                    self.register_protection(
                        idempotency_key, role=role, side=planned_exit_side,
                        trigger_price=trigger, client_order_id=protection_client_id,
                    )
                    manual_protection_plan_ids[role] = protection_id
                except Exception as exc:
                    for planned_id in manual_protection_plan_ids.values():
                        try:
                            self.mark_protection_failed(planned_id, reason="PRE_SUBMISSION_PROTECTION_PLAN_FAILED")
                        except Exception:
                            pass
                    self.release_entry_pre_submission(idempotency_key, reason="PRE_SUBMISSION_PROTECTION_PLAN_FAILED")
                    raise OrderRejected("Manual Demo protective exit plan could not be durably recorded before order submission.") from exc

        def abandon_manual_protection_plans(reason):
            for planned_id in manual_protection_plan_ids.values():
                try:
                    self.mark_protection_failed(planned_id, reason=reason)
                except Exception:
                    pass

        try:
            # Leverage configuration is not an order submission. A timeout here
            # is a safe pre-submission rejection and may release this reservation.
            leverage_ack = await asyncio.wait_for(
                self.client.set_leverage(symbol=sym, leverage=int(lev)),
                timeout=timeout_seconds,
            )
            if int(leverage_ack.get("leverage", 0)) != int(lev):
                raise OrderRejected("Binance Demo leverage acknowledgement did not match the requested leverage.")
        except Exception as exc:
            abandon_manual_protection_plans("LEVERAGE_PREFLIGHT_FAILED_BEFORE_ORDER_SUBMISSION")
            try:
                self.release_entry_pre_submission(
                    idempotency_key, reason="LEVERAGE_PREFLIGHT_FAILED_BEFORE_ORDER_SUBMISSION",
                )
            except Exception:
                activate_global_halt(f"PRE_SUBMISSION_RELEASE_UNCONFIRMED:{idempotency_key}")
            raise OrderRejected("Leverage preflight failed before order submission; reservation safely released when ledger proof was available.") from exc

        # Enforce the 15-second execution lease at the last safe point
        # before the exchange submission boundary. A timeout here is proven
        # pre-submission, so release only through the ledger's proof-gated path.
        if submission_deadline_ms is not None and int(time.time() * 1000) > int(submission_deadline_ms):
            abandon_manual_protection_plans("EXECUTION_LEASE_EXPIRED_BEFORE_ORDER_SUBMISSION")
            try:
                self.release_entry_pre_submission(
                    idempotency_key,
                    reason="EXECUTION_LEASE_EXPIRED_BEFORE_ORDER_SUBMISSION",
                )
            except Exception:
                activate_global_halt(f"EXECUTION_LEASE_RELEASE_UNCONFIRMED:{idempotency_key}")
            raise OrderRejected("15-second execution lease expired before Binance Demo market-order submission.")

        # Persist the submission boundary before the network call. From this
        # point onward, any timeout/transport failure is ambiguous and UNKNOWN.
        self.mark_entry_submission_started(idempotency_key)
        try:
            submitted = await self.client.place_market_order(
                symbol=sym, side=direction, quantity=float(qty),
                client_order_id=client_order_id,
            )
        except Exception as exc:
            self.mark_entry_unknown(idempotency_key)
            raise OrderRejected("Entry submission outcome is unknown; this order is isolated for order-specific reconciliation. No autonomous global kill switch is activated for Manual Demo." if execution_mode == "MANUAL_DEMO" else "Entry submission outcome is unknown; durable autonomous kill switch activated and exchange reconciliation is required.") from exc

        order_id = submitted.get("orderId")
        if order_id is None:
            self.mark_entry_unknown(idempotency_key)
            raise OrderRejected("Exchange acknowledgement omitted orderId; this Manual Demo order is isolated pending order-specific reconciliation." if execution_mode == "MANUAL_DEMO" else "Exchange acknowledgement omitted orderId; autonomous reservation halted for reconciliation.")
        self.mark_entry_submitted(idempotency_key, str(order_id))

        status = str(submitted.get("status") or "").upper()
        terminal_statuses = {"FILLED", "CANCELED", "REJECTED", "EXPIRED"}
        # The immediate MARKET acknowledgement is not the authoritative fill
        # record. Even when it says FILLED, Binance may omit cumQuote/avgPrice
        # from that response. Always fetch the order detail before accounting
        # fills or attempting any protective exit.
        if status not in terminal_statuses:
            try:
                await asyncio.wait_for(
                    self.client.cancel_order(symbol=sym, order_id=order_id),
                    timeout=timeout_seconds,
                )
            except Exception:
                # A market order may have filled while cancellation raced it.
                # The authoritative order lookup below decides the outcome.
                pass
        try:
            final_order = await asyncio.wait_for(
                self.client.get_order(symbol=sym, order_id=order_id),
                timeout=timeout_seconds,
            )
            status = str(final_order.get("status") or "").upper()
        except Exception as lookup_exc:
            self.mark_entry_unknown(idempotency_key)
            raise OrderRejected(
                "Could not retrieve authoritative Binance order details after entry acknowledgement; "
                + ("Manual Demo order remains isolated; reconcile this order only." if execution_mode == "MANUAL_DEMO" else "Durable autonomous kill switch activated.")
            ) from lookup_exc
        if status not in terminal_statuses:
            self.mark_entry_unknown(idempotency_key)
            raise OrderRejected(
                ("Manual Demo entry remains non-terminal; reconcile this order only." if execution_mode == "MANUAL_DEMO" else "Entry remains non-terminal after authoritative order lookup; durable autonomous kill switch activated.")
            )

        try:
            filled_qty = self._decimal(final_order.get("executedQty", "0"), "executed quantity")
            filled_quote = self._decimal(final_order.get("cumQuote", "0"), "cumulative quote")
            if filled_qty > 0:
                if filled_quote <= 0:
                    avg = self._decimal(final_order.get("avgPrice", "0"), "average fill price")
                    if avg <= 0:
                        self.mark_entry_unknown(idempotency_key)
                        raise OrderRejected("Exchange reported fills without a verifiable fill price.")
                    filled_quote = filled_qty * avg
                self._persisted_fill_audit = await self._persist_authoritative_order_fills(
                    symbol=sym, order_id=str(order_id), expected_quantity=filled_qty,
                    expected_notional=filled_quote, idempotency_key=idempotency_key,
                )
            if status in {"CANCELED", "REJECTED", "EXPIRED"}:
                self.release_entry_confirmed(
                    idempotency_key,
                    reason="Final exchange order state fetched after cancellation/rejection.",
                    exchange_status=status,
                    client_order_id=client_order_id,
                    reconciliation_id=f"ENTRY:{order_id}:{status}",
                )
            elif status != "FILLED" or filled_qty + max(1e-12, qty * Decimal("1e-9")) < qty:
                self.mark_entry_unknown(idempotency_key)
                raise OrderRejected("Manual Demo fill quantity/status mismatch; reconcile this order only." if execution_mode == "MANUAL_DEMO" else "Entry fill quantity/status mismatch; durable autonomous kill switch activated.")
        except OrderRejected:
            raise
        except Exception as exc:
            self.mark_entry_unknown(idempotency_key)
            raise OrderRejected("Manual Demo fill accounting failed; reconcile this order only." if execution_mode == "MANUAL_DEMO" else "Entry fill accounting failed; durable autonomous kill switch activated.") from exc

        if filled_qty <= 0:
            abandon_manual_protection_plans("ENTRY_CONFIRMED_WITHOUT_FILL")
            return {"status": status, "filled_quantity": 0, "reservation": self.risk_ledger.get_reservation(idempotency_key)}

        # A canceled partial order is promoted to OPEN by release_entry_confirmed.
        position = self.risk_ledger.get_reservation(idempotency_key)
        if not position or position.get("status") != "OPEN":
            self.mark_entry_unknown(idempotency_key)
            raise OrderRejected("Filled exposure is not in a confirmed OPEN ledger state.")

        exit_side = "SELL" if direction == "BUY" else "BUY"
        position_side = "LONG" if direction == "BUY" else "SHORT"
        # Verify the actual Binance position quantity before attaching closePosition exits.
        live_positions = await self.client.get_position_risk(symbol=sym)
        live_matches = [p for p in live_positions if str(p.get("symbol", "")).upper() == sym]
        if len(live_matches) != 1:
            activate_global_halt(f"PROTECTION_POSITION_SNAPSHOT_AMBIGUOUS:{idempotency_key}")
            raise OrderRejected("Cannot attach protection without one authoritative Binance position row.")
        live_amount = self._decimal(live_matches[0].get("positionAmt", 0), "live position amount")
        expected_amount = self._decimal(position.get("filled_quantity", 0), "durable filled quantity")
        if execution_mode == "MANUAL_DEMO":
            # Binance one-way mode exposes the net symbol quantity, not the
            # quantity of the latest reservation. Sum every confirmed manual
            # reservation for this symbol and direction before certifying coverage.
            active_rows = self.risk_ledger.get_open_positions()
            symbol_rows = [
                row for row in active_rows
                if str(row.get("symbol") or "").upper() == sym
                and str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO"
                and str(row.get("status") or "").upper() in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL", "OPEN"}
            ]
            if any(
                str(row.get("status") or "").upper() != "OPEN"
                or str(row.get("side") or "").upper() != direction
                for row in symbol_rows
            ):
                raise OrderRejected("Manual Demo symbol has an unresolved or opposite-direction reservation; aggregate protection is not certifiable.")
            expected_amount = sum(
                (self._decimal(row.get("filled_quantity", 0), "manual filled quantity") for row in symbol_rows),
                Decimal("0"),
            )
        signed_expected = expected_amount if direction == "BUY" else -expected_amount
        position_tolerance = max(Decimal("1e-10"), abs(signed_expected) * Decimal("1e-8"))
        if expected_amount <= 0 or abs(live_amount - signed_expected) > position_tolerance:
            activate_global_halt(f"PROTECTION_POSITION_COVERAGE_MISMATCH:{idempotency_key}")
            raise OrderRejected("Binance live net position quantity does not match the aggregate durable filled quantity; protection coverage cannot be certified.")
        expected_position_amount = expected_amount
        actual_entry = float(position["entry_price"])
        # Percentage exits are anchored to the authoritative weighted-average
        # trade fill, not the pre-entry quote. Both manual and autonomous paths
        # use this shared coordinator, so Binance receives identical protection.
        if manual_aggregate_protection:
            stop = manual_aggregate_protection["stop"]
            take = manual_aggregate_protection["take"]
            actual = self._decimal(actual_entry, "authoritative average fill price")
            if direction == "BUY" and not stop < actual < take:
                raise OrderRejected("Manual add-on fill moved outside the existing aggregate stop/target interval; the original closePosition exits remain the only accepted protection.")
            if direction == "SELL" and not take < actual < stop:
                raise OrderRejected("Manual add-on fill moved outside the existing aggregate target/stop interval; the original closePosition exits remain the only accepted protection.")
        elif stop_pct is not None and execution_mode != "MANUAL_DEMO":
            from decimal import ROUND_CEILING, ROUND_FLOOR
            tick = self._decimal(protection_filters.get("price_tick"), "Binance price tick")
            if tick <= 0:
                activate_global_halt(f"PROTECTION_TICK_UNAVAILABLE:{idempotency_key}")
                raise OrderRejected("Cannot calculate protective triggers without a valid Binance price tick.")
            actual = self._decimal(actual_entry, "authoritative average fill price")
            stop_raw = actual * (Decimal("1") - stop_pct / Decimal("100") if direction == "BUY" else Decimal("1") + stop_pct / Decimal("100"))
            take_raw = actual * (Decimal("1") + take_pct / Decimal("100") if direction == "BUY" else Decimal("1") - take_pct / Decimal("100"))
            if direction == "BUY":
                stop = (stop_raw / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
                take = (take_raw / tick).to_integral_value(rounding=ROUND_CEILING) * tick
            else:
                stop = (stop_raw / tick).to_integral_value(rounding=ROUND_CEILING) * tick
                take = (take_raw / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
            if direction == "BUY" and not stop < actual < take:
                raise OrderRejected("Fill-based LONG protection prices are invalid after Binance tick rounding.")
            if direction == "SELL" and not take < actual < stop:
                raise OrderRejected("Fill-based SHORT protection prices are invalid after Binance tick rounding.")
        # Rebase the durable risk reservation to the authoritative fill and final
        # rounded stop before any Binance Algo protection order is submitted.
        try:
            position = self._risk_action(
                "rebase_filled_position_risk", idempotency_key,
                entry_price=actual_entry, stop_loss_price=float(stop),
            )
        except Exception:
            activate_global_halt(f"POST_FILL_STOP_REBASE_FAILED:{idempotency_key}")
            raise
        if position.get("status") != "OPEN" or not math.isclose(
            float(position.get("stop_loss_price", 0)), float(stop), rel_tol=1e-9, abs_tol=1e-8
        ):
            activate_global_halt(f"POST_FILL_STOP_REBASE_UNVERIFIED:{idempotency_key}")
            raise OrderRejected("Durable risk ledger did not confirm the final fill-based stop price.")

        if manual_aggregate_protection:
            # The existing verified closePosition pair is the aggregate exit
            # owner. It covers the entire Binance one-way net position after
            # this add-on, so do not create a competing second SL/TP pair.
            coverage = dict(manual_aggregate_protection["coverage"])
            coverage["aggregate_protection_inherited"] = True
            coverage["aggregate_protection_owner_idempotency_key"] = manual_aggregate_protection["owner_key"]
            coverage["aggregate_position_quantity"] = float(expected_position_amount)
        else:
            protection_specs = (
                ("STOP_LOSS", float(stop), "STOP"),
                ("TAKE_PROFIT", float(take), "TAKE"),
            )
            for role, trigger, suffix in protection_specs:
                protection_id = f"{client_order_id[:30]}_{suffix}"
                self.register_protection(
                    idempotency_key, role=role, side=exit_side,
                    trigger_price=trigger, client_order_id=protection_id,
                )
                try:
                    if role == "STOP_LOSS":
                        result = await self.client.place_stop_loss(
                            symbol=sym, side=exit_side, position_side=position_side,
                            entry_price=actual_entry, stop_price=trigger,
                            client_order_id=protection_id,
                        )
                    else:
                        result = await self.client.place_take_profit(
                            symbol=sym, side=exit_side, position_side=position_side,
                            entry_price=actual_entry, stop_price=trigger,
                            client_order_id=protection_id,
                        )
                    protection_order_id = result.get("orderId")
                    if protection_order_id is None or str(result.get("status", "")).upper() not in {"NEW", "ACTIVE", "WORKING"}:
                        self.mark_protection_unknown(f"{idempotency_key}:{role}")
                        raise OrderRejected(f"{role} acknowledgement is not an active confirmed order.")
                    self.mark_protection_submitted(f"{idempotency_key}:{role}", str(protection_order_id))
                    order_type = "STOP_MARKET" if role == "STOP_LOSS" else "TAKE_PROFIT_MARKET"
                    verified = await self.client.verify_protective_algo_order(
                        symbol=sym, algo_id=str(protection_order_id),
                        client_algo_id=protection_id, expected_side=exit_side,
                        expected_type=order_type, expected_trigger=trigger,
                    )
                    self.confirm_protection(
                        f"{idempotency_key}:{role}",
                        exchange_order_id=str(protection_order_id),
                        exchange_status=str(verified["status"]),
                        verified_values=verified["verified_values"],
                        position_quantity=float(position.get("filled_quantity", 0)),
                    )
                except Exception as exc:
                    try:
                        current = self.risk_ledger.protection_status(idempotency_key)
                        row = next((p for p in current["orders"] if p["role"] == role), None)
                        if row and row["status"] in {"PLANNED", "SUBMITTED"}:
                            self.mark_protection_unknown(f"{idempotency_key}:{role}")
                    finally:
                        # Fail closed, then attempt a verified reduce-only emergency close.
                        try:
                            activate_global_halt(f"PROTECTION_FAILURE:{idempotency_key}:{role}")
                            live = await self.client.get_position_risk(symbol=sym)
                            matches = [p for p in live if str(p.get("symbol", "")).upper() == sym]
                            if len(matches) != 1:
                                raise OrderRejected("Emergency close could not establish a unique exchange position.")
                            amount = self._decimal(matches[0].get("positionAmt", 0), "emergency position amount")
                            expected_amount = expected_position_amount
                            signed_expected = expected_amount if direction == "BUY" else -expected_amount
                            tolerance = max(Decimal("1e-10"), abs(signed_expected) * Decimal("1e-8"))
                            if abs(amount - signed_expected) > tolerance:
                                raise OrderRejected("Emergency close position does not match the durable filled quantity.")
                            if abs(amount) > tolerance:
                                emergency = await self.client.close_position_market_order(
                                    symbol=sym, position_side=position_side, side=exit_side,
                                    quantity=float(abs(amount)),
                                    client_order_id=f"{client_order_id[:24]}_EMERGENCY",
                                )
                                emergency_id = emergency.get("orderId")
                                executed = self._decimal(emergency.get("executedQty", 0), "emergency close quantity")
                                if emergency_id is None or str(emergency.get("status", "")).upper() != "FILLED" or executed + tolerance < abs(amount):
                                    raise OrderRejected("Emergency reduce-only close was not fully acknowledged.")
                                after = await self.client.get_position_risk(symbol=sym)
                                after_matches = [p for p in after if str(p.get("symbol", "")).upper() == sym]
                                if len(after_matches) != 1 or abs(self._decimal(after_matches[0].get("positionAmt", 0), "post-emergency position")) > tolerance:
                                    raise OrderRejected("Binance did not confirm a flat position after emergency close.")
                            # Cancel any protective orders already accepted for this position.
                            for item in self.risk_ledger.protection_status(idempotency_key).get("orders", []):
                                if item.get("exchange_order_id"):
                                    try:
                                        await self.client.cancel_algo_order(symbol=sym, algo_id=item["exchange_order_id"])
                                    except Exception:
                                        pass
                        except Exception as close_exc:
                            try:
                                activate_global_halt(f"EMERGENCY_CLOSE_UNCONFIRMED:{idempotency_key}")
                            except Exception:
                                pass
                            raise OrderRejected(f"{role} verification failed and emergency close is unconfirmed; persistent halt remains active: {close_exc}") from exc
                        raise OrderRejected(f"{role} verification failed; emergency reduce-only close was confirmed and persistent halt remains active.") from exc

            coverage = self.protection_status(idempotency_key)
            if not coverage.get("protected"):
                self.mark_entry_unknown(idempotency_key)
                raise OrderRejected("Both protective orders are not exchange-confirmed; execution halted.")
        return {
            "status": "PROTECTED",
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "order": final_order,
            "reservation": self.risk_ledger.get_reservation(idempotency_key),
            "protection": coverage,
            "aggregate_protection_inherited": bool(manual_aggregate_protection),
            "aggregate_protection_owner_idempotency_key": (
                manual_aggregate_protection["owner_key"] if manual_aggregate_protection else idempotency_key
            ),
            "aggregate_position_quantity": float(expected_position_amount),
        }

    async def verify_manual_aggregate_protection(self, idempotency_key: str) -> dict:
        """Read-only exchange verification for one Manual Demo net position."""
        row = self.risk_ledger.get_reservation(str(idempotency_key))
        if not row or row.get("execution_mode") != "MANUAL_DEMO" or row.get("status") != "OPEN":
            raise OrderRejected("Manual aggregate protection verification requires an OPEN Manual Demo reservation.")
        symbol = str(row["symbol"]).upper()
        side = str(row["side"]).upper()
        symbol_rows = [
            item for item in self.risk_ledger.get_open_positions()
            if str(item.get("symbol") or "").upper() == symbol
            and str(item.get("status") or "").upper() in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL", "OPEN"}
        ]
        if any(str(item.get("execution_mode") or "AUTONOMOUS_DEMO").upper() != "MANUAL_DEMO" for item in symbol_rows):
            raise OrderRejected("Manual net position cannot be verified while an autonomous reservation exists for the same symbol.")
        active_rows = symbol_rows
        if not active_rows or any(
            str(item.get("status") or "").upper() != "OPEN"
            or str(item.get("side") or "").upper() != side
            for item in active_rows
        ):
            raise OrderRejected("Manual net position contains unresolved or opposite-direction reservations.")
        expected = sum(
            (self._decimal(item.get("filled_quantity", 0), "manual aggregate filled quantity") for item in active_rows),
            Decimal("0"),
        )
        positions = await self.client.get_position_risk(symbol=symbol)
        matches = [item for item in positions if str(item.get("symbol") or "").upper() == symbol]
        if len(matches) != 1:
            raise OrderRejected("Binance Demo did not return one authoritative position row.")
        amount = self._decimal(matches[0].get("positionAmt", 0), "Binance Demo net position amount")
        signed_expected = expected if side == "BUY" else -expected
        tolerance = max(Decimal("1e-10"), abs(signed_expected) * Decimal("1e-8"))
        if expected <= 0 or abs(amount - signed_expected) > tolerance:
            raise OrderRejected("Binance Demo net quantity does not match the durable Manual Demo aggregate.")
        owners = []
        for item in active_rows:
            coverage = self.risk_ledger.protection_status(str(item["idempotency_key"]))
            if coverage.get("protected") is True:
                owners.append((item, coverage))
        if len(owners) != 1:
            raise OrderRejected("Exactly one confirmed aggregate Manual Demo SL/TP owner is required.")
        owner, coverage = owners[0]
        orders = coverage.get("orders", [])
        if len(orders) != 2 or {item.get("role") for item in orders} != {"STOP_LOSS", "TAKE_PROFIT"}:
            raise OrderRejected("Aggregate protection must contain one stop-loss and one take-profit.")
        open_orders = await self.client.get_open_orders(symbol=symbol)
        open_client_ids = {
            str(item.get("clientOrderId") or item.get("origClientOrderId") or "")
            for item in open_orders if isinstance(item, dict)
        }
        verified_exits = []
        for item in orders:
            if item.get("status") != "CONFIRMED" or not item.get("exchange_order_id") or str(item.get("client_order_id") or "") not in open_client_ids:
                raise OrderRejected("A persisted aggregate exit is not visible as active on Binance Demo.")
            order_type = "STOP_MARKET" if item["role"] == "STOP_LOSS" else "TAKE_PROFIT_MARKET"
            evidence = await self.client.verify_protective_algo_order(
                symbol=symbol,
                algo_id=str(item["exchange_order_id"]),
                client_algo_id=str(item["client_order_id"]),
                expected_side=str(item["side"]),
                expected_type=order_type,
                expected_trigger=float(item["trigger_price"]),
            )
            if not evidence.get("verified"):
                raise OrderRejected("Binance Demo did not independently verify an aggregate protective exit.")
            verified_exits.append({
                "role": item["role"],
                "client_order_id": item["client_order_id"],
                "exchange_order_id": item["exchange_order_id"],
                "trigger_price": float(evidence["verified_values"]["trigger_price"]),
                "close_position": True,
            })
        return {
            "status": "EXCHANGE_VERIFIED",
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "symbol": symbol,
            "side": side,
            "aggregate_quantity": float(expected),
            "exchange_position_amount": float(amount),
            "protection_owner_idempotency_key": str(owner["idempotency_key"]),
            "exits": verified_exits,
            "read_only": True,
        }

    async def _ensure_manual_protection_after_recovery(self, idempotency_key: str) -> dict:
        row = self.risk_ledger.get_reservation(idempotency_key)
        if not row or row.get("execution_mode") != "MANUAL_DEMO" or row.get("status") != "OPEN":
            raise OrderRejected("Manual protection recovery requires an OPEN Manual Demo reservation.")
        symbol = str(row["symbol"]).upper()
        side = str(row["side"]).upper()
        symbol_rows = [
            item for item in self.risk_ledger.get_open_positions()
            if str(item.get("symbol") or "").upper() == symbol
            and str(item.get("status") or "").upper() in {"RESERVED","SUBMITTED","UNKNOWN","PARTIAL","OPEN"}
        ]
        if any(
            str(item.get("execution_mode") or "AUTONOMOUS_DEMO").upper() != "MANUAL_DEMO"
            or str(item.get("status") or "").upper() != "OPEN"
            or str(item.get("side") or "").upper() != side
            for item in symbol_rows
        ):
            raise OrderRejected("Manual protection recovery found an unresolved, autonomous, or opposite-side reservation.")
        active_rows = symbol_rows
        owners = [
            item for item in active_rows
            if self.risk_ledger.protection_status(str(item["idempotency_key"])).get("protected") is True
        ]
        if owners:
            if len(owners) != 1:
                raise OrderRejected("Manual recovery found multiple aggregate protection owners; manual review is required.")
            return await self.verify_manual_aggregate_protection(idempotency_key)

        coverage = self.risk_ledger.protection_status(idempotency_key)
        planned = coverage.get("orders", [])
        if len(planned) != 2 or {item.get("role") for item in planned} != {"STOP_LOSS", "TAKE_PROFIT"}:
            raise OrderRejected("Persisted Manual Demo stop-loss and take-profit plans are missing; refusing to leave the recovered position unprotected.")
        aggregate_quantity = sum(
            (self._decimal(item.get("filled_quantity", 0), "manual aggregate filled quantity") for item in active_rows),
            Decimal("0"),
        )
        positions = await self.client.get_position_risk(symbol=symbol)
        matches = [item for item in positions if str(item.get("symbol") or "").upper() == symbol]
        if len(matches) != 1:
            raise OrderRejected("Manual recovery cannot establish one authoritative Binance position.")
        amount = self._decimal(matches[0].get("positionAmt", 0), "manual recovery position amount")
        signed_expected = aggregate_quantity if side == "BUY" else -aggregate_quantity
        tolerance = max(Decimal("1e-10"), abs(signed_expected) * Decimal("1e-8"))
        if aggregate_quantity <= 0 or abs(amount - signed_expected) > tolerance:
            raise OrderRejected("Manual recovery exchange quantity does not match the aggregate reservation quantity.")

        open_orders = await self.client.get_open_orders(symbol=symbol)
        open_by_client_id = {
            str(item.get("clientOrderId") or item.get("origClientOrderId") or ""): item
            for item in open_orders if isinstance(item, dict)
        }
        exit_side = "SELL" if side == "BUY" else "BUY"
        position_side = "LONG" if side == "BUY" else "SHORT"
        for item in planned:
            role = str(item["role"]).upper()
            protection_id = str(item["protection_id"])
            client_id = str(item["client_order_id"])
            trigger = self._decimal(item["trigger_price"], "persisted protective trigger")
            order_type = "STOP_MARKET" if role == "STOP_LOSS" else "TAKE_PROFIT_MARKET"
            exchange_order_id = item.get("exchange_order_id")
            try:
                protection_status = str(item.get("status") or "").upper()
                if protection_status == "CONFIRMED":
                    if not exchange_order_id:
                        raise OrderRejected("Confirmed protective record has no exchange order ID.")
                elif client_id in open_by_client_id:
                    existing = open_by_client_id[client_id]
                    exchange_order_id = existing.get("algoId") or existing.get("orderId")
                    if not exchange_order_id:
                        raise OrderRejected("Existing Binance protective order has no verifiable order ID.")
                    if protection_status == "PLANNED" or (
                        protection_status == "UNKNOWN"
                        and (not item.get("exchange_order_id") or str(item.get("exchange_order_id")) == str(exchange_order_id))
                    ):
                        self.mark_protection_submitted(protection_id, str(exchange_order_id))
                    elif protection_status not in {"SUBMITTED", "UNKNOWN"}:
                        raise OrderRejected("Persisted protective order state is not recoverable.")
                elif protection_status == "PLANNED":
                    if role == "STOP_LOSS":
                        placed = await self.client.place_stop_loss(
                            symbol=symbol, side=exit_side, position_side=position_side,
                            entry_price=float(row.get("entry_price") or 0),
                            stop_price=float(trigger), client_order_id=client_id,
                        )
                    else:
                        placed = await self.client.place_take_profit(
                            symbol=symbol, side=exit_side, position_side=position_side,
                            entry_price=float(row.get("entry_price") or 0),
                            stop_price=float(trigger), client_order_id=client_id,
                        )
                    exchange_order_id = placed.get("orderId") or placed.get("algoId")
                    if not exchange_order_id or str(placed.get("status") or "").upper() not in {"NEW","ACTIVE","WORKING"}:
                        raise OrderRejected("Recovered protective order was not acknowledged as active.")
                    self.mark_protection_submitted(protection_id, str(exchange_order_id))
                elif protection_status in {"SUBMITTED", "UNKNOWN"}:
                    algo_history = await self.client.get_all_algo_orders(
                        symbol=symbol,
                        start_time_ms=int(row.get("created_ms") or max(0, int(time.time() * 1000) - 7 * 24 * 60 * 60 * 1000)),
                        end_time_ms=int(time.time() * 1000),
                        limit=1000,
                    )
                    matches = [
                        candidate for candidate in algo_history
                        if str(candidate.get("clientAlgoId") or candidate.get("clientOrderId") or "") == client_id
                    ]
                    if len(matches) != 1 or str(matches[0].get("algoStatus") or matches[0].get("status") or "").upper() not in {"NEW","ACTIVE","WORKING"}:
                        raise OrderRejected("Submitted protective order cannot be proven active or absent; manual recovery remains isolated.")
                    exchange_order_id = matches[0].get("algoId") or matches[0].get("orderId")
                    if not exchange_order_id:
                        raise OrderRejected("Protective order history has no verifiable Algo ID.")
                    if protection_status == "UNKNOWN" and (
                        not item.get("exchange_order_id") or str(item.get("exchange_order_id")) == str(exchange_order_id)
                    ):
                        self.mark_protection_submitted(protection_id, str(exchange_order_id))
                else:
                    raise OrderRejected("Protective order state is ambiguous; manual recovery cannot safely replace it.")

                evidence = await self.client.verify_protective_algo_order(
                    symbol=symbol, algo_id=str(exchange_order_id),
                    client_algo_id=client_id, expected_side=exit_side,
                    expected_type=order_type, expected_trigger=float(trigger),
                )
                if not evidence.get("verified"):
                    raise OrderRejected("Recovered Binance protective order failed independent verification.")
                if item.get("status") != "CONFIRMED":
                    self.confirm_protection(
                        protection_id,
                        exchange_order_id=str(exchange_order_id),
                        exchange_status=str(evidence["status"]),
                        verified_values=evidence["verified_values"],
                        position_quantity=float(aggregate_quantity),
                    )
            except Exception as exc:
                try:
                    self.mark_protection_unknown(protection_id)
                except Exception:
                    pass
                raise OrderRejected(f"Manual recovery could not confirm {role}; the affected symbol remains unresolved.") from exc

        return await self.verify_manual_aggregate_protection(idempotency_key)

    async def reconcile_all_manual_demo_reservations(self) -> dict:
        """Reconcile every active Manual Demo reservation independently of autonomous state."""
        rows = [
            row for row in self.risk_ledger.get_open_positions()
            if str(row.get("execution_mode") or "").upper() == "MANUAL_DEMO"
            and str(row.get("status") or "").upper() in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL", "OPEN"}
        ]
        results = []
        failures = []
        # Sequential processing is intentional: Binance one-way positions and
        # aggregate closePosition exits are symbol-scoped, so concurrent repair
        # could race an add-on or a protection replacement.
        for row in rows:
            key = str(row.get("idempotency_key") or "")
            if not key:
                failures.append({"symbol": row.get("symbol"), "reason": "MISSING_IDEMPOTENCY_KEY"})
                continue
            try:
                results.append(await self.reconcile_manual_demo_reservation(key))
            except Exception as exc:
                failures.append({
                    "idempotency_key": key,
                    "symbol": str(row.get("symbol") or ""),
                    "status": str(row.get("status") or ""),
                    "reason": str(exc)[:240],
                })
        return {
            "attempted": True,
            "mode": "MANUAL_DEMO_ONLY",
            "scanned": len(rows),
            "reconciled": len(results),
            "failures": failures,
            "complete": not failures,
            "results": results,
        }

    async def reconcile_manual_demo_reservation(self, idempotency_key: str) -> dict:
        """Reconcile one Manual Demo order without touching autonomous engine state."""
        async with self._manual_exchange_state_lock:
            row = self.risk_ledger.get_reservation(str(idempotency_key))
            if not row or str(row.get("execution_mode") or "").upper() != "MANUAL_DEMO":
                raise OrderRejected("Manual reconciliation accepts only a persisted Manual Demo reservation.")
            status = str(row.get("status") or "").upper()
            if status == "OPEN":
                return await self._ensure_manual_protection_after_recovery(idempotency_key)
            if status in {"RELEASED", "CLOSED"}:
                return {"status": status, "idempotency_key": idempotency_key, "reconciled": True}
            if status not in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL"}:
                raise OrderRejected("Manual reservation is not in a reconcilable state.")

            symbol = str(row["symbol"]).upper()
            side = str(row["side"]).upper()
            client_id = str(row.get("client_order_id") or "")
            if not client_id:
                raise OrderRejected("Manual reservation has no client order ID; order-specific reconciliation is impossible.")
            now_ms = int(time.time() * 1000)
            if status == "RESERVED":
                try:
                    self.release_entry_pre_submission(idempotency_key, reason="MANUAL_RECOVERY_PROVED_NOT_SUBMITTED")
                    for item in self.risk_ledger.protection_status(idempotency_key).get("orders", []):
                        try:
                            self.mark_protection_failed(item["protection_id"], reason="MANUAL_RECOVERY_PROVED_NOT_SUBMITTED")
                        except Exception:
                            pass
                    return {"status": "RELEASED", "idempotency_key": idempotency_key, "reconciled": True, "exchange_order_found": False}
                except Exception:
                    self.mark_entry_unknown(idempotency_key)
                row = self.risk_ledger.get_reservation(idempotency_key)
                status = str(row.get("status") or "").upper()

            history = await self.client.get_all_orders(
                symbol=symbol,
                start_time_ms=int(row.get("created_ms") or max(0, now_ms - 7 * 24 * 60 * 60 * 1000)),
                end_time_ms=now_ms,
                limit=1000,
            )
            history = history if isinstance(history, list) else []
            known_exchange_order_id = str(row.get("exchange_order_id") or "")
            matches = [
                item for item in history
                if str(item.get("clientOrderId") or item.get("origClientOrderId") or "") == client_id
                or (known_exchange_order_id and str(item.get("orderId") or "") == known_exchange_order_id)
            ]
            if len(matches) > 1:
                raise OrderRejected("Multiple Binance orders match this Manual Demo client ID; manual review is required.")
            open_orders = await self.client.get_open_orders(symbol=symbol)
            open_matches = [
                item for item in open_orders
                if str(item.get("clientOrderId") or item.get("origClientOrderId") or "") == client_id
                or (known_exchange_order_id and str(item.get("orderId") or "") == known_exchange_order_id)
            ]
            if not matches and open_matches:
                matches = open_matches
            if not matches:
                if len(history) >= 1000:
                    raise OrderRejected("Binance order history is truncated; absence cannot be proven safely.")
                other_rows = [
                    item for item in self.risk_ledger.get_open_positions()
                    if str(item.get("symbol") or "").upper() == symbol
                    and str(item.get("idempotency_key") or "") != str(idempotency_key)
                    and str(item.get("status") or "").upper() in {"RESERVED","SUBMITTED","UNKNOWN","PARTIAL","OPEN"}
                ]
                if any(
                    str(item.get("execution_mode") or "AUTONOMOUS_DEMO").upper() != "MANUAL_DEMO"
                    or str(item.get("status") or "").upper() != "OPEN"
                    or str(item.get("side") or "").upper() != side
                    for item in other_rows
                ):
                    raise OrderRejected("Manual order absence cannot be proven while another unresolved or autonomous reservation exists on the symbol.")
                known_order_ids = {
                    str(item.get("exchange_order_id"))
                    for item in other_rows
                    if item.get("exchange_order_id")
                }
                if row.get("exchange_order_id"):
                    known_order_ids.add(str(row.get("exchange_order_id")))
                unexpected_filled_orders = [
                    item for item in history
                    if self._decimal(item.get("executedQty", 0), "history executed quantity") > 0
                    and str(item.get("orderId") or "") not in known_order_ids
                ]
                if unexpected_filled_orders:
                    raise OrderRejected("Manual order absence cannot be proven because another unaccounted exchange fill exists for this symbol.")
                known_protection_client_ids = set()
                for known_row in [*other_rows, row]:
                    for protection in self.risk_ledger.protection_status(str(known_row["idempotency_key"])).get("orders", []):
                        if protection.get("client_order_id"):
                            known_protection_client_ids.add(str(protection["client_order_id"]))
                unexpected_open_orders = [
                    item for item in open_orders
                    if str(item.get("clientOrderId") or item.get("origClientOrderId") or "") not in known_protection_client_ids
                    and str(item.get("clientOrderId") or item.get("origClientOrderId") or "") != client_id
                ]
                if unexpected_open_orders:
                    raise OrderRejected("Manual order absence cannot be proven while an unaccounted open exchange order exists for this symbol.")
                known_quantity = sum(
                    (self._decimal(item.get("filled_quantity", 0), "known manual filled quantity") for item in other_rows),
                    Decimal("0"),
                )
                current_filled = self._decimal(row.get("filled_quantity", 0), "durable manual filled quantity")
                expected_quantity = known_quantity + current_filled
                positions = await self.client.get_position_risk(symbol=symbol)
                position_rows = [item for item in positions if str(item.get("symbol") or "").upper() == symbol]
                if len(position_rows) != 1:
                    raise OrderRejected("Manual order absence cannot be proven without one authoritative Binance position row.")
                amount = self._decimal(position_rows[0].get("positionAmt", 0), "manual absence position amount")
                signed_expected = expected_quantity if side == "BUY" else -expected_quantity
                tolerance = max(Decimal("1e-10"), abs(signed_expected) * Decimal("1e-8"))
                if abs(amount - signed_expected) > tolerance:
                    raise OrderRejected("Binance net position differs from known Manual Demo fills; unknown order cannot be released.")
                current_state = self.risk_ledger.get_reservation(idempotency_key)
                if str(current_state.get("status") or "").upper() != "UNKNOWN":
                    self.mark_entry_unknown(idempotency_key)
                self.reconcile_entry_unknown(
                    idempotency_key,
                    reconciliation_id=f"MANUAL_ABSENCE:{client_id}:{now_ms}",
                    exchange_status="CANCELED",
                    client_order_id=client_id,
                    order_id=row.get("exchange_order_id"),
                    filled_quantity=float(current_filled),
                    filled_notional=float(row.get("filled_notional") or 0),
                    now_ms=now_ms,
                )
                resolved = self.risk_ledger.get_reservation(idempotency_key)
                if str(resolved.get("status") or "").upper() == "RELEASED":
                    for item in self.risk_ledger.protection_status(idempotency_key).get("orders", []):
                        try:
                            self.mark_protection_failed(item["protection_id"], reason="MANUAL_ORDER_CONFIRMED_ABSENT")
                        except Exception:
                            pass
                    return {"status":"RELEASED","idempotency_key":idempotency_key,"reconciled":True,"exchange_order_found":False}
                return await self._ensure_manual_protection_after_recovery(idempotency_key)

            order = matches[0]
            order_id = order.get("orderId")
            if order_id is None:
                raise OrderRejected("Matched Binance order history row has no order ID.")
            final_order = order
            order_status = str(order.get("status") or "").upper()
            terminal = {"FILLED","CANCELED","REJECTED","EXPIRED"}
            if order_status not in terminal:
                try:
                    await self.client.cancel_order(symbol=symbol, order_id=order_id)
                except Exception:
                    pass
                final_order = await self.client.get_order(symbol=symbol, order_id=order_id)
                order_status = str(final_order.get("status") or "").upper()
            if order_status not in terminal:
                raise OrderRejected("Matched Manual Demo order remains non-terminal after cancellation attempt.")

            filled_quantity = self._decimal(final_order.get("executedQty", 0), "reconciled executed quantity")
            filled_notional = self._decimal(final_order.get("cumQuote", 0), "reconciled cumulative quote")
            if filled_quantity > 0:
                if filled_notional <= 0:
                    avg = self._decimal(final_order.get("avgPrice", 0), "reconciled average fill price")
                    if avg <= 0:
                        raise OrderRejected("Matched Manual Demo order has fills without a verifiable average price.")
                    filled_notional = filled_quantity * avg
                trades = await self.client.get_user_trades(symbol=symbol, order_id=order_id)
                if not trades:
                    raise OrderRejected("Manual recovery cannot verify the exchange trade fills for this order.")
                trade_quantity_total = Decimal("0")
                trade_notional_total = Decimal("0")
                for trade in trades:
                    trade_quantity = self._decimal(trade.get("qty", 0), "recovered trade quantity")
                    trade_notional = self._decimal(trade.get("quoteQty", 0), "recovered trade notional")
                    if trade_notional <= 0:
                        trade_notional = trade_quantity * self._decimal(trade.get("price", 0), "recovered trade price")
                    if trade_quantity <= 0 or trade_notional <= 0:
                        raise OrderRejected("Manual recovery found an invalid trade fill.")
                    trade_quantity_total += trade_quantity
                    trade_notional_total += trade_notional
                fill_tolerance = max(Decimal("1e-10"), filled_quantity * Decimal("1e-8"))
                notional_tolerance = max(Decimal("1e-8"), filled_notional * Decimal("1e-8"))
                if abs(trade_quantity_total - filled_quantity) > fill_tolerance or abs(trade_notional_total - filled_notional) > notional_tolerance:
                    raise OrderRejected("Manual recovery trade history does not reconcile to the authoritative order totals.")
            current_state = self.risk_ledger.get_reservation(idempotency_key)
            if str(current_state.get("status") or "").upper() != "UNKNOWN":
                self.mark_entry_unknown(idempotency_key)
            self.reconcile_entry_unknown(
                idempotency_key,
                reconciliation_id=f"MANUAL_ORDER:{order_id}:{order_status}:{now_ms}",
                exchange_status=order_status,
                client_order_id=client_id,
                order_id=str(order_id),
                filled_quantity=float(filled_quantity),
                filled_notional=float(filled_notional),
                now_ms=now_ms,
            )
            resolved = self.risk_ledger.get_reservation(idempotency_key)
            if str(resolved.get("status") or "").upper() == "RELEASED":
                for item in self.risk_ledger.protection_status(idempotency_key).get("orders", []):
                    try:
                        self.mark_protection_failed(item["protection_id"], reason="MANUAL_ORDER_FINAL_WITHOUT_FILL")
                    except Exception:
                        pass
                return {"status":"RELEASED","idempotency_key":idempotency_key,"reconciled":True,"exchange_order_found":True}
            return await self._ensure_manual_protection_after_recovery(idempotency_key)

    async def close_protected_demo_position(
        self,
        idempotency_key: str,
        *,
        close_client_order_id: str,
        now_ms: int | None = None,
    ) -> dict:
        row = self.risk_ledger.get_reservation(idempotency_key)
        lock = self._manual_exchange_state_lock if row and str(row.get("execution_mode") or "").upper() == "MANUAL_DEMO" else self._exchange_state_lock
        async with lock:
            return await self._close_protected_demo_position_locked(
                idempotency_key,
                close_client_order_id=close_client_order_id,
                now_ms=now_ms,
            )

    async def _close_protected_demo_position_locked(
        self,
        idempotency_key: str,
        *,
        close_client_order_id: str,
        now_ms: int | None = None,
    ) -> dict:
        """Close a verified protected Demo position, reconcile fills and persist net P&L."""
        row = self.risk_ledger.get_reservation(idempotency_key)
        if not row or row.get("status") != "OPEN":
            raise OrderRejected("Only a durable OPEN Demo reservation can be closed.")
        symbol = str(row["symbol"]).upper()
        side = str(row["side"]).upper()
        position_side = "LONG" if side == "BUY" else "SHORT"
        exit_side = "SELL" if side == "BUY" else "BUY"
        is_manual_group = str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO"
        manual_group_rows = None
        protection_owner_key = idempotency_key
        if is_manual_group:
            symbol_rows = [
                item for item in self.risk_ledger.get_open_positions()
                if str(item.get("symbol") or "").upper() == symbol
                and str(item.get("status") or "").upper() in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL", "OPEN"}
            ]
            if any(
                str(item.get("execution_mode") or "AUTONOMOUS_DEMO").upper() != "MANUAL_DEMO"
                or str(item.get("status") or "").upper() != "OPEN"
                or str(item.get("side") or "").upper() != side
                for item in symbol_rows
            ):
                raise OrderRejected("Manual aggregate close blocked by an unresolved or autonomous reservation on this symbol.")
            manual_group_rows = [
                item for item in symbol_rows
                if str(item.get("execution_mode") or "").upper() == "MANUAL_DEMO"
                and str(item.get("status") or "").upper() == "OPEN"
            ]
            owners = [
                item for item in manual_group_rows
                if self.risk_ledger.protection_status(str(item["idempotency_key"])).get("protected") is True
            ]
            if len(owners) != 1:
                raise OrderRejected("Manual aggregate close requires exactly one confirmed aggregate SL/TP owner.")
            protection_owner_key = str(owners[0]["idempotency_key"])
            expected = sum(
                (self._decimal(item.get("filled_quantity", 0), "manual aggregate filled quantity") for item in manual_group_rows),
                Decimal("0"),
            )
            protection = self.protection_status(protection_owner_key)
        else:
            expected = self._decimal(row.get("filled_quantity", 0), "durable filled quantity")
            protection = self.protection_status(idempotency_key)
        if not protection.get("protected") or protection.get("missing_roles"):
            raise OrderRejected("Both confirmed aggregate protective orders are required before closing a Demo position.")
        try:
            positions = await self.client.get_position_risk(symbol=symbol)
            matching = [p for p in positions if str(p.get("symbol", "")).upper() == symbol]
            if len(matching) != 1:
                raise OrderRejected("Exchange position snapshot is missing or ambiguous.")
            amount = self._decimal(matching[0].get("positionAmt", 0), "position amount")
            signed_expected = expected if side == "BUY" else -expected
            tolerance = max(Decimal("1e-10"), abs(signed_expected) * Decimal("1e-8"))
            if expected <= 0 or abs(amount - signed_expected) > tolerance:
                raise OrderRejected("Exchange net position side/quantity does not match the durable risk ledger.")

            # Remove the single aggregate owner pair with exchange-confirmed
            # terminal state before sending the reduce-only net-position close.
            for item in protection.get("orders", []):
                if item.get("status") != "CONFIRMED":
                    raise OrderRejected("Protective order is not confirmed; close is halted for reconciliation.")
                await self.client.cancel_order(symbol=symbol, client_order_id=item["client_order_id"])
                final = await self.client.get_order(symbol=symbol, client_order_id=item["client_order_id"])
                status = str(final.get("status", "")).upper()
                if status not in {"CANCELED", "EXPIRED"}:
                    raise OrderRejected("Protective cancellation was not exchange-confirmed.")
                self.cancel_protection_confirmed(item["protection_id"], exchange_status=status)

            closed = await self.client.close_position_market_order(
                symbol=symbol,
                position_side=position_side,
                side=exit_side,
                quantity=float(abs(amount)),
                client_order_id=close_client_order_id,
            )
            close_order_id = closed.get("orderId")
            executed = self._decimal(closed.get("executedQty", 0), "close executed quantity")
            if close_order_id is None or str(closed.get("status", "")).upper() != "FILLED" or executed + tolerance < abs(amount):
                raise OrderRejected("Reduce-only close is not fully confirmed; durable reconciliation is required.")

            after = await self.client.get_position_risk(symbol=symbol)
            after_rows = [p for p in after if str(p.get("symbol", "")).upper() == symbol]
            if len(after_rows) != 1 or abs(self._decimal(after_rows[0].get("positionAmt", 0), "post-close position amount")) > tolerance:
                raise OrderRejected("Exchange has not confirmed a flat position after close.")

            entry_rows = manual_group_rows if is_manual_group else [row]
            entry_trades = []
            for entry_row in entry_rows:
                entry_order_id = entry_row.get("exchange_order_id")
                if not entry_order_id:
                    raise OrderRejected("A durable entry order ID is missing; aggregate realized P&L cannot be reconciled.")
                fills = await self.client.get_user_trades(symbol=symbol, order_id=entry_order_id)
                if not fills:
                    raise OrderRejected("Exchange entry trade history is incomplete; aggregate realized P&L cannot be finalized.")
                entry_trades.extend(fills)
            close_trades = await self.client.get_user_trades(symbol=symbol, order_id=close_order_id)
            if not close_trades:
                raise OrderRejected("Exchange close trade history is incomplete; realized P&L cannot be finalized.")
            net_pnl = Decimal("0")
            for trade in [*entry_trades, *close_trades]:
                realized = self._decimal(trade.get("realizedPnl", 0), "realized P&L")
                commission = self._decimal(trade.get("commission", 0), "trade commission")
                net_pnl += realized - commission
            if is_manual_group:
                result = self.risk_ledger.record_close_manual_group(
                    symbol, side,
                    close_client_order_id=close_client_order_id,
                    close_order_id=str(close_order_id),
                    net_pnl=float(net_pnl),
                    now_ms=now_ms,
                )
            else:
                result = self.close_position_confirmed(idempotency_key, net_pnl=float(net_pnl), now_ms=now_ms)
            return {
                "status": "CLOSED",
                "mode": "BINANCE_FUTURES_DEMO_ONLY",
                "symbol": symbol,
                "position_side": position_side,
                "closed_quantity": float(executed),
                "net_realized_pnl": float(net_pnl),
                "close_order": closed,
                "risk_ledger": result,
                "protection_cancelled": True,
                "exchange_position_flat": True,
            }
        except Exception as exc:
            if str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() != "MANUAL_DEMO":
                try:
                    self.risk_ledger.set_kill_switch(True, f"DEMO_POSITION_CLOSE_RECONCILIATION_FAILED:{idempotency_key}")
                except Exception:
                    pass
            if isinstance(exc, OrderRejected):
                raise
            if str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO":
                raise OrderRejected("Manual Demo position close outcome is uncertain; reconcile this position only. No autonomous global kill switch was changed.") from exc
            raise OrderRejected("Demo position close outcome is uncertain; durable kill switch activated for reconciliation.") from exc

    async def _resolve_unknown_if_exchange_confirms_absence(self, row: dict) -> bool:
        """Release an UNKNOWN reservation only after bounded account-wide evidence proves no order/fill exists."""
        symbol = str(row.get("symbol", "")).upper()
        client_id = str(row.get("client_order_id", ""))
        created_ms = int(row.get("created_ms") or 0)
        now_ms = int(time.time() * 1000)
        if not symbol or not client_id or created_ms <= 0 or created_ms < now_ms - 7 * 24 * 60 * 60 * 1000:
            raise OrderRejected("Unknown order is outside the verifiable Binance order-history window.")
        start_ms = max(0, created_ms - 1000)

        history = await self.client.get_all_orders(
            symbol=symbol, start_time_ms=start_ms, end_time_ms=now_ms, limit=1000
        )
        matches = [
            item for item in history
            if isinstance(item, dict)
            and str(item.get("clientOrderId") or item.get("origClientOrderId") or "") == client_id
        ]
        if len(matches) > 1:
            raise OrderRejected("Multiple exchange orders match the persisted client order ID.")
        if matches:
            return False

        # No matching order is not enough by itself: independently check fills,
        # open orders and the live position before releasing the reservation.
        if len(history) >= 1000:
            raise OrderRejected("Order-history window is truncated; absence cannot be proven.")
        trades = await self.client.get_user_trades(
            symbol=symbol, start_time_ms=start_ms, end_time_ms=now_ms, limit=1000
        )
        if len(trades) >= 1000:
            raise OrderRejected("Trade-history window is truncated; absence cannot be proven.")
        if trades:
            raise OrderRejected("Exchange trade activity exists in the unknown-order window; manual reconciliation is required.")

        amount = await self._symbol_position_amount_or_flat(symbol)
        if abs(amount) > Decimal("1e-12"):
            raise OrderRejected("A non-flat exchange position prevents unknown-order release.")

        open_orders = await self.client.get_open_orders(symbol=symbol)
        if open_orders:
            raise OrderRejected("Exchange still has open standard or conditional orders for this symbol.")

        self.reconcile_entry_unknown(
            str(row["idempotency_key"]),
            reconciliation_id=f"RESTART-ABSENT:{row['idempotency_key']}:{now_ms}",
            exchange_status="CANCELED",
            client_order_id=client_id,
            order_id=None,
            filled_quantity=0.0,
            filled_notional=0.0,
            now_ms=now_ms,
        )
        return True

    async def _reconcile_external_flattened_position(self, row: dict, *, now_ms: int | None = None) -> dict:
        """Close a durable OPEN reservation only when Binance Demo proves a full external close."""
        symbol = str(row.get("symbol", "")).upper()
        key = str(row["idempotency_key"])
        entry_order_id = str(row.get("exchange_order_id") or "")
        created_ms = int(row.get("created_ms") or 0)
        expected_qty = self._decimal(row.get("filled_quantity", 0), "durable filled quantity")
        if not entry_order_id or created_ms <= 0 or expected_qty <= 0:
            raise OrderRejected("External-close reconciliation lacks a verifiable entry order, timestamp, or filled quantity.")
        ts = int(now_ms if now_ms is not None else time.time() * 1000)
        if created_ms < ts - 7 * 24 * 60 * 60 * 1000:
            raise OrderRejected("External-close trade history is outside Binance's verifiable order-history window.")

        amount = await self._symbol_position_amount_or_flat(symbol)
        tolerance = max(Decimal("1e-10"), expected_qty * Decimal("1e-8"))
        if abs(amount) > tolerance:
            raise OrderRejected("External-close reconciliation requires Binance to confirm a flat position.")

        open_orders = await self.client.get_open_orders(symbol=symbol)
        if open_orders:
            raise OrderRejected("External-close reconciliation found outstanding symbol orders; protection/order state must be resolved first.")

        trades = await self.client.get_user_trades(
            symbol=symbol, start_time_ms=max(0, created_ms - 1000), end_time_ms=ts, limit=1000
        )
        if len(trades) >= 1000:
            raise OrderRejected("Trade-history window is truncated; external close cannot be proven.")
        if not trades:
            raise OrderRejected("Binance returned no trade evidence for the persisted position.")

        def trade_side(item):
            buyer = item.get("buyer")
            if buyer is True or str(buyer).lower() == "true":
                return "BUY"
            if buyer is False or str(buyer).lower() == "false":
                return "SELL"
            raise OrderRejected("Trade history contains an invalid buyer-side field.")

        entry_trades = [t for t in trades if str(t.get("orderId")) == entry_order_id]
        if not entry_trades:
            raise OrderRejected("Original entry fills are missing from Binance trade history.")
        expected_entry_side = str(row["side"]).upper()
        if any(trade_side(t) != expected_entry_side for t in entry_trades):
            raise OrderRejected("Original entry trade direction does not match the durable reservation.")
        entry_qty = sum((self._decimal(t.get("qty"), "entry trade quantity") for t in entry_trades), Decimal("0"))
        if abs(entry_qty - expected_qty) > tolerance:
            raise OrderRejected("Binance entry trade quantity does not match the durable filled quantity.")

        exit_trades = [t for t in trades if str(t.get("orderId")) != entry_order_id]
        if not exit_trades or any(trade_side(t) == expected_entry_side for t in exit_trades):
            raise OrderRejected("Closing trade evidence is missing or includes unexpected same-direction trades.")
        exit_qty = sum((self._decimal(t.get("qty"), "closing trade quantity") for t in exit_trades), Decimal("0"))
        if abs(exit_qty - expected_qty) > tolerance:
            raise OrderRejected("Closing trade quantity does not exactly offset the durable position.")

        net_pnl = Decimal("0")
        for trade in trades:
            realized = self._decimal(trade.get("realizedPnl", 0), "realized P&L")
            commission = self._decimal(trade.get("commission", 0), "trade commission")
            net_pnl += realized - commission

        protection = self.risk_ledger.protection_status(key)
        for item in protection.get("orders", []):
            exchange_order = await self.client.get_order(symbol=symbol, client_order_id=item["client_order_id"])
            status = str(exchange_order.get("status") or "").upper()
            exchange_id = str(exchange_order.get("orderId")) if exchange_order.get("orderId") is not None else None
            if not exchange_id or status not in {"CANCELED", "EXPIRED", "FILLED"}:
                raise OrderRejected("External-close protective order is not in an exchange-confirmed terminal state.")
            self.reconcile_protection(
                item["protection_id"],
                reconciliation_id=f"EXTERNAL-CLOSE:{item['protection_id']}:{status}:{exchange_id}",
                client_order_id=item["client_order_id"],
                exchange_status=status,
                exchange_order_id=exchange_id,
                now_ms=ts,
            )

        closed = self.close_position_confirmed(key, net_pnl=float(net_pnl), now_ms=ts)
        return {
            "status": "CLOSED",
            "symbol": symbol,
            "net_realized_pnl": float(net_pnl),
            "exchange_position_flat": True,
            "reconciliation": closed,
            "source": "BINANCE_DEMO_TRADE_HISTORY",
        }

    async def reconcile_persisted_state(self) -> dict:
        """Serialize REST reconciliation against in-flight protected entries."""
        async with self._exchange_state_lock:
            return await self._reconcile_persisted_state_locked()

    async def _reconcile_persisted_state_locked(self) -> dict:
        """Reconcile durable reservations and protections against Binance Demo.

        This is read/limited-cancel reconciliation only. It never opens a new
        position and never clears the kill switch. Missing credentials, missing
        orders, API errors, or any mismatch remain unresolved and fail closed.
        """
        snapshot = self.risk_ledger.recover_after_restart()
        # SQLite and PostgreSQL adapters expose the same active rows under
        # different legacy keys; normalize both so UNKNOWN reservations are
        # never skipped during startup recovery.
        reservations = snapshot.get("active_reservations")
        if reservations is None:
            reservations = snapshot.get("reservations", [])
        # Manual Demo orders are protected and audited per order at submission.
        # They must not enter the autonomous startup-recovery loop or cause
        # account-wide orphan checks to halt the autonomous engine.
        manual_open = [
            row for row in self.risk_ledger.get_open_positions()
            if row.get("status") == "OPEN" and row.get("execution_mode") == "MANUAL_DEMO"
        ]
        reservations = [
            row for row in reservations
            if str(row.get("execution_mode") or "AUTONOMOUS_DEMO") != "MANUAL_DEMO"
        ]
        if not getattr(self.client, "api_key", None) or not getattr(self.client, "api_secret", None):
            try:
                self.risk_ledger.set_kill_switch(True, "RESTART_RECONCILIATION_CREDENTIALS_UNAVAILABLE")
            except Exception:
                pass
            return {"attempted": False, "complete": False, "reconciled": 0, "failures": ["BINANCE_DEMO_CREDENTIALS_UNAVAILABLE"], "kill_switch_cleared": False}
        try:
            account_positions = await self.client.get_position_risk()
            account_open_orders = await self.client.get_all_open_orders()
        except Exception as exc:
            try:
                self.risk_ledger.set_kill_switch(True, "RESTART_RECONCILIATION_ACCOUNT_SNAPSHOT_FAILED")
            except Exception:
                pass
            return {"attempted": True, "complete": False, "reconciled": 0, "failures": [f"ACCOUNT_SNAPSHOT_FAILED:{type(exc).__name__}"], "kill_switch_cleared": False}

        if not reservations and not manual_open:
            orphan_positions = []
            invalid_position_rows = []
            for row in account_positions:
                try:
                    amount = self._decimal(row.get("positionAmt", 0), "account position amount")
                    if abs(amount) > Decimal("1e-12"):
                        orphan_positions.append(row)
                except OrderRejected:
                    invalid_position_rows.append(row)
            orphan_positions.extend(invalid_position_rows)
            if orphan_positions or account_open_orders:
                try:
                    self.risk_ledger.set_kill_switch(True, "ORPHANED_EXCHANGE_STATE_WITHOUT_DURABLE_RESERVATION")
                except Exception:
                    pass
                return {
                    "attempted": True,
                    "complete": False,
                    "reconciled": 0,
                    "failures": [{
                        "reason": "ORPHANED_EXCHANGE_STATE_WITHOUT_DURABLE_RESERVATION",
                        "position_symbols": [str(row.get("symbol")) for row in orphan_positions],
                        "open_order_count": len(account_open_orders),
                    }],
                    "kill_switch_cleared": False,
                    "mode": "BINANCE_FUTURES_DEMO_ONLY",
                }
            # Do not return early: historical CLOSED reservations with breach
            # markers must still be audited when there are no active reservations.

        failures = []
        reconciled = 0
        for original in reservations:
            key = original["idempotency_key"]
            symbol = original["symbol"]
            client_id = original["client_order_id"]
            try:
                row = self.risk_ledger.get_reservation(key)
                if row is None:
                    raise OrderRejected("Persisted reservation disappeared during reconciliation.")
                if row["status"] != "OPEN":
                    try:
                        order = await self.client.get_order(symbol=symbol, client_order_id=client_id)
                    except BinanceDemoError as lookup_error:
                        message = str(lookup_error)
                        if row["status"] not in {"UNKNOWN", "RESERVED"} or not ("-2013" in message or "Order does not exist" in message):
                            raise
                        # RESERVED may mean no exchange submission ever occurred.
                        # Move it to UNKNOWN, then require the same strict bounded
                        # order-history, trade-history, position and open-order proof.
                        if row["status"] == "RESERVED":
                            self.mark_entry_unknown(key)
                            row = self.risk_ledger.get_reservation(key)
                            if not row or row.get("status") != "UNKNOWN":
                                raise OrderRejected("Could not transition unsubmitted reservation into guarded reconciliation.")
                        absent = await self._resolve_unknown_if_exchange_confirms_absence(row)
                        if absent:
                            reconciled += 1
                            continue
                        # An order was found in the authoritative history; use
                        # that record rather than retrying the failing single-order lookup.
                        history = await self.client.get_all_orders(
                            symbol=symbol,
                            start_time_ms=max(0, int(row.get("created_ms") or 0) - 1000),
                            end_time_ms=int(time.time() * 1000),
                            limit=1000,
                        )
                        matches = [
                            item for item in history
                            if isinstance(item, dict)
                            and str(item.get("clientOrderId") or item.get("origClientOrderId") or "") == client_id
                        ]
                        if len(matches) != 1:
                            raise OrderRejected("Exchange order history did not return one authoritative matching order.")
                        order = matches[0]
                    status = str(order.get("status") or "").upper()
                    if status not in {"FILLED", "CANCELED", "REJECTED", "EXPIRED"}:
                        await self.client.cancel_order(symbol=symbol, order_id=order.get("orderId")) if order.get("orderId") is not None else await self.client.cancel_order(symbol=symbol, client_order_id=client_id)
                        order = await self.client.get_order(symbol=symbol, client_order_id=client_id)
                        status = str(order.get("status") or "").upper()
                    if status not in {"FILLED", "CANCELED", "REJECTED", "EXPIRED"}:
                        raise OrderRejected("Exchange order did not reach an authoritative terminal state.")
                    filled_qty = float(order.get("executedQty") or 0)
                    filled_quote = float(order.get("cumQuote") or 0)
                    order_id = str(order.get("orderId")) if order.get("orderId") is not None else None
                    if not order_id:
                        raise OrderRejected("Exchange reconciliation response omitted orderId.")
                    if row["status"] == "UNKNOWN":
                        self.reconcile_entry_unknown(
                            key,
                            reconciliation_id=f"RESTART:{key}:{status}:{order_id or client_id}",
                            exchange_status=status,
                            client_order_id=client_id,
                            order_id=order_id,
                            filled_quantity=filled_qty,
                            filled_notional=filled_quote,
                        )
                    else:
                        prior_qty = float(row.get("filled_quantity") or 0)
                        prior_quote = float(row.get("filled_notional") or 0)
                        delta_qty = filled_qty - prior_qty
                        delta_quote = filled_quote - prior_quote
                        if delta_qty < -1e-10 or delta_quote < -1e-7:
                            raise OrderRejected("Exchange cumulative fills are lower than the durable ledger.")
                        if delta_qty > 1e-12:
                            if delta_quote <= 0:
                                raise OrderRejected("Exchange fill quantity has no verifiable cumulative quote.")
                            self.record_entry_fill(
                                key,
                                fill_id=f"RESTART:{order_id or client_id}:{filled_qty:.12g}",
                                quantity=delta_qty,
                                notional=delta_quote,
                                order_id=order_id,
                            )
                        if status in {"CANCELED", "REJECTED", "EXPIRED"}:
                            self.release_entry_confirmed(
                                key,
                                reason="Restart reconciliation confirmed terminal exchange order state.",
                                exchange_status=status,
                                client_order_id=client_id,
                                reconciliation_id=f"RESTART:{key}:{status}:{order_id or client_id}",
                            )
                        elif filled_qty + max(1e-12, float(row["quantity"]) * 1e-9) < float(row["quantity"]):
                            raise OrderRejected("Exchange reports FILLED below the reserved quantity.")
                    row = self.risk_ledger.get_reservation(key)

                if row and row["status"] == "OPEN":
                    amount = float(await self._symbol_position_amount_or_flat(symbol))
                    expected = float(row["filled_quantity"]) * (1 if row["side"] == "BUY" else -1)
                    tolerance = max(1e-10, abs(expected) * 1e-8)
                    if abs(amount - expected) > tolerance:
                        if abs(amount) <= tolerance:
                            external_close = await self._reconcile_external_flattened_position(row)
                            row = self.risk_ledger.get_reservation(key)
                            if not row or row.get("status") != "CLOSED":
                                raise OrderRejected("External-close evidence was processed but durable closure was not confirmed.")
                            reconciled += 1
                            continue
                        raise OrderRejected("Exchange position quantity/side does not match the durable ledger.")

                    protection = self.risk_ledger.protection_status(key)
                    if protection.get("missing_roles"):
                        raise OrderRejected("Persisted stop-loss/take-profit protection plan is incomplete.")
                    for item in protection["orders"]:
                        if not item.get("exchange_order_id"):
                            raise OrderRejected("Persisted protective order has no Binance Algo order ID.")
                        expected_type = "STOP_MARKET" if item["role"] == "STOP_LOSS" else "TAKE_PROFIT_MARKET"
                        verified = await self.client.verify_protective_algo_order(
                            symbol=symbol, algo_id=item["exchange_order_id"],
                            client_algo_id=item["client_order_id"],
                            expected_side=item["side"], expected_type=expected_type,
                            expected_trigger=float(item["trigger_price"]),
                        )
                        stored = item.get("exchange_trigger_price")
                        if stored is None or not math.isclose(float(stored), float(verified["verified_values"]["trigger_price"]), rel_tol=1e-9, abs_tol=1e-10):
                            raise OrderRejected("Restart protection evidence does not match the persisted exchange verification record.")
                        self.reconcile_protection(
                            item["protection_id"],
                            reconciliation_id=f"RESTART:{item['protection_id']}:{verified['status']}:{item['exchange_order_id']}",
                            client_order_id=item["client_order_id"],
                            exchange_status=verified["status"],
                            exchange_order_id=item["exchange_order_id"],
                        )
                    if not self.protection_status(key).get("protected"):
                        raise OrderRejected("Exchange does not confirm both active protective orders.")
                reconciled += 1
            except Exception as exc:
                failures.append({"idempotency_key": key, "symbol": symbol, "reason": str(exc)[:240]})
                try:
                    self.risk_ledger.set_kill_switch(True, f"RESTART_RECONCILIATION_FAILED:{key}")
                except Exception:
                    pass

        # Account-wide reconciliation detects orphaned positions and open
        # orders that have no durable reservation/protection record.
        try:
            if manual_open:
                # Binance account-wide snapshots contain the operator's manual
                # positions and Algo exits too. Do not misclassify them as
                # autonomous orphan exposure or activate the autonomous halt.
                return {
                    "attempted": True, "complete": not failures,
                    "reconciled": reconciled, "failures": failures,
                    "manual_open_positions_excluded": len(manual_open),
                    "kill_switch_cleared": False,
                    "mode": "BINANCE_FUTURES_DEMO_ONLY",
                }
            ledger_active = self.risk_ledger.get_open_positions()
            expected_open_symbols = {
                str(row.get("symbol", "")).upper()
                for row in ledger_active if row.get("status") == "OPEN"
            }
            actual_open_positions = set()
            invalid_position_symbols = []
            for row in account_positions:
                try:
                    amount = self._decimal(row.get("positionAmt", 0), "account position amount")
                    if abs(amount) > Decimal("1e-12"):
                        actual_open_positions.add(str(row.get("symbol", "")).upper())
                except OrderRejected:
                    invalid_position_symbols.append(str(row.get("symbol", "")))
            if invalid_position_symbols:
                failures.append({"reason":"INVALID_ACCOUNT_POSITION_AMOUNT","symbols":invalid_position_symbols})
            if actual_open_positions != expected_open_symbols:
                failures.append({
                    "reason": "ACCOUNT_POSITION_SET_MISMATCH",
                    "expected": sorted(expected_open_symbols),
                    "actual": sorted(actual_open_positions),
                })
            expected_protection_ids = set()
            for row in ledger_active:
                if row.get("status") != "OPEN":
                    continue
                protection = self.risk_ledger.protection_status(row["idempotency_key"])
                if not protection.get("protected"):
                    failures.append({"idempotency_key": row["idempotency_key"], "reason": "PROTECTIVE_COVERAGE_NOT_CONFIRMED"})
                for item in protection.get("orders", []):
                    if item.get("status") == "CONFIRMED":
                        expected_protection_ids.add(str(item.get("client_order_id")))
            actual_open_order_ids = {
                str(row.get("clientOrderId") or row.get("origClientOrderId") or "")
                for row in account_open_orders
            }
            if actual_open_order_ids != expected_protection_ids:
                # Keep a non-secret, bounded evidence summary so an operator can
                # distinguish missing Algo exits from valid-but-unrecorded exits.
                # Never treat these rows as protection until they are matched to
                # the durable plan and independently verified by algo ID.
                actual_algo_summary = [{
                    "symbol": str(item.get("symbol") or "").upper(),
                    "algo_id": str(item.get("orderId") or ""),
                    "client_algo_id": str(item.get("clientOrderId") or ""),
                    "type": str(item.get("type") or "").upper(),
                    "side": str(item.get("side") or "").upper(),
                    "status": str(item.get("status") or "").upper(),
                    "trigger_price": str(item.get("stopPrice") or ""),
                    "close_position": bool(item.get("closePosition", False)),
                    "reduce_only": bool(item.get("reduceOnly", False)),
                    "position_side": str(item.get("positionSide") or "").upper(),
                    "working_type": str(item.get("workingType") or "").upper(),
                } for item in account_open_orders if item.get("isAlgoOrder")][:20]
                failures.append({
                    "reason": "ACCOUNT_OPEN_ORDER_SET_MISMATCH",
                    "expected": sorted(expected_protection_ids),
                    "actual": sorted(actual_open_order_ids),
                    "actual_algo_order_evidence": actual_algo_summary,
                })
        except Exception as exc:
            failures.append({"reason": "ACCOUNT_WIDE_RECONCILIATION_FAILED", "detail": type(exc).__name__})

        active_state_complete = not failures and reconciled == len(reservations)
        historical_breaches = []
        historical_breach_read_error = None
        historical_resolution_read_error = None
        resolutions_by_key = {}
        list_resolutions = getattr(self.risk_ledger, "list_historical_breach_resolutions", None)
        if callable(list_resolutions):
            try:
                resolutions_by_key = {
                    str(row.get("idempotency_key")): row
                    for row in list_resolutions()
                    if isinstance(row, dict) and row.get("idempotency_key")
                       and row.get("resolution_status") == "RESOLVED"
                }
            except Exception as exc:
                historical_resolution_read_error = type(exc).__name__
        else:
            historical_resolution_read_error = "HISTORICAL_BREACH_RESOLUTION_QUERY_UNAVAILABLE"

        list_breaches = getattr(self.risk_ledger, "list_historical_risk_breaches", None)
        if callable(list_breaches):
            try:
                for breach in list_breaches():
                    # Read-only audit: compare the closed reservation to
                    # Binance order/trade history and Algo Service protection
                    # history. Never mutate or fabricate historical ledger rows.
                    item = {
                        "idempotency_key": str(breach.get("idempotency_key") or ""),
                        "symbol": str(breach.get("symbol") or ""),
                        "side": str(breach.get("side") or ""),
                        "status": str(breach.get("status") or ""),
                        "exchange_order_id": str(breach.get("exchange_order_id") or ""),
                        "risk_breach_reason": str(breach.get("risk_breach_reason") or ""),
                        "filled_quantity": float(breach.get("filled_quantity") or 0),
                        "filled_notional": float(breach.get("filled_notional") or 0),
                        "exchange_order_audit": "NOT_CHECKED",
                        "trade_history_audit": "NOT_CHECKED",
                        "protective_order_audit": "NOT_CHECKED",
                        "exchange_trade_count": 0,
                        "protection_candidates": [],
                        "audit_status": "PENDING_AUTHORITATIVE_EXCHANGE_AND_PROTECTION_AUDIT",
                        "resolution_status": "PENDING",
                    }
                    resolution = resolutions_by_key.get(item["idempotency_key"])
                    if resolution:
                        # A resolution is a separate immutable incident record.
                        # It never edits the original breach marker or claims
                        # that the missing historical stop-loss existed.
                        item.update({
                            "resolution_status": "RESOLVED",
                            "resolution_notes": resolution.get("resolution_notes"),
                            "resolved_at": resolution.get("resolved_at"),
                            "exchange_resolution_evidence": resolution.get("exchange_snapshot"),
                            "audit_status": "RESOLVED_INCIDENT_EXCHANGE_FLAT_AND_ORDERS_RECONCILED",
                        })
                        historical_breaches.append(item)
                        continue
                    try:
                        symbol = item["symbol"]
                        order_id = item["exchange_order_id"]
                        if not symbol or not order_id:
                            raise OrderRejected("Historical breach is missing symbol or exchange order ID.")
                        order = await self.client.get_order(symbol=symbol, order_id=order_id)
                        order_status = str(order.get("status") or "").upper()
                        exchange_qty = self._decimal(order.get("executedQty", 0), "historical executed quantity")
                        exchange_quote = self._decimal(order.get("cumQuote", 0), "historical cumulative quote")
                        qty_matches = abs(exchange_qty - self._decimal(item["filled_quantity"], "ledger filled quantity")) <= max(Decimal("1e-10"), exchange_qty * Decimal("1e-8"))
                        quote_matches = abs(exchange_quote - self._decimal(item["filled_notional"], "ledger filled notional")) <= max(Decimal("1e-8"), exchange_quote * Decimal("1e-8"))
                        item["exchange_order_audit"] = "MATCHED" if order_status == "FILLED" and qty_matches and quote_matches else "MISMATCH"
                        trades = await self.client.get_user_trades(symbol=symbol, order_id=order_id, limit=1000)
                        if not isinstance(trades, list) or not trades or len(trades) >= 1000:
                            raise OrderRejected("Historical Binance trade history is missing or truncated.")
                        trade_qty = sum((self._decimal(t.get("qty"), "historical trade quantity") for t in trades), Decimal("0"))
                        trade_quote = sum((self._decimal(t.get("quoteQty", self._decimal(t.get("qty"), "trade quantity") * self._decimal(t.get("price"), "trade price")), "historical trade quote") for t in trades), Decimal("0"))
                        item["exchange_trade_count"] = len(trades)
                        trade_qty_matches = abs(trade_qty - exchange_qty) <= max(Decimal("1e-10"), exchange_qty * Decimal("1e-8"))
                        trade_quote_matches = abs(trade_quote - exchange_quote) <= max(Decimal("1e-8"), exchange_quote * Decimal("1e-8"))
                        item["trade_history_audit"] = "MATCHED" if trade_qty_matches and trade_quote_matches else "MISMATCH"
                        reservation_created_ms = int(breach.get("created_ms") or 0)
                        reservation_updated_ms = int(breach.get("updated_ms") or 0)
                        # Search a wider bounded window around the trade, rather
                        # than only the reservation timestamps. Protective Algo
                        # orders can be created before/after ledger transitions.
                        now_ms = int(time.time() * 1000)
                        if reservation_created_ms <= 0:
                            raise OrderRejected("Historical breach has no trustworthy creation timestamp.")
                        start_ms = max(0, reservation_created_ms - 24 * 60 * 60 * 1000)
                        end_ms = min(now_ms, max(reservation_updated_ms, reservation_created_ms + 24 * 60 * 60 * 1000))
                        item["algo_history_window"] = {"start_time_ms": start_ms, "end_time_ms": end_ms}
                        algo_orders = await self.client.get_all_algo_orders(symbol=symbol, start_time_ms=start_ms, end_time_ms=end_ms, limit=1000)
                        legacy_orders = await self.client.get_all_orders(symbol=symbol, start_time_ms=start_ms, end_time_ms=end_ms, limit=1000)
                        if len(algo_orders) >= 1000 or len(legacy_orders) >= 1000:
                            raise OrderRejected("Historical conditional/order history is truncated.")
                        item["algo_history_count"] = len(algo_orders)
                        item["legacy_order_history_count"] = len(legacy_orders)
                        item["algo_history_types"] = sorted({
                            str(x.get("type") or x.get("orderType") or "UNKNOWN").upper()
                            for x in algo_orders if isinstance(x, dict)
                        })
                        # Keep a bounded, non-secret evidence summary for every
                        # returned Algo order so an unexpected schema/type or
                        # side does not silently disappear from the audit.
                        item["algo_history_evidence"] = [{
                            "algo_id": str(x.get("orderId") or x.get("algoId") or ""),
                            "type": str(x.get("type") or x.get("orderType") or ""),
                            "side": str(x.get("side") or ""),
                            "status": str(x.get("status") or x.get("algoStatus") or ""),
                            "trigger_price": str(x.get("stopPrice") or x.get("triggerPrice") or ""),
                            "quantity": str(x.get("quantity") or ""),
                            "create_time_ms": x.get("createTime"),
                            "update_time_ms": x.get("updateTime"),
                            "trigger_time_ms": x.get("triggerTime"),
                        } for x in algo_orders[:100]]
                        item["legacy_order_history_evidence"] = [{
                            "order_id": str(x.get("orderId") or ""),
                            "type": str(x.get("type") or ""),
                            "side": str(x.get("side") or ""),
                            "status": str(x.get("status") or ""),
                            "stop_price": str(x.get("stopPrice") or ""),
                            "quantity": str(x.get("origQty") or ""),
                            "time_ms": x.get("time"),
                            "update_time_ms": x.get("updateTime"),
                        } for x in legacy_orders[:100]]
                        expected_side = "BUY" if item["side"] == "SELL" else "SELL"
                        entry_avg = (trade_quote / trade_qty) if trade_qty > 0 else Decimal("0")
                        candidates = []
                        for algo in [*algo_orders, *legacy_orders]:
                            kind = str(algo.get("type") or algo.get("orderType") or "").upper()
                            side_value = str(algo.get("side") or "").upper()
                            # Binance Algo Service represents conditional market
                            # exits as STOP / TAKE_PROFIT in some API responses;
                            # other responses expose the *_MARKET variants.
                            if kind not in {"STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET"}:
                                continue
                            if side_value != expected_side:
                                continue
                            protection_kind = "STOP_LOSS" if kind in {"STOP", "STOP_MARKET"} else "TAKE_PROFIT"
                            candidates.append({
                                "algo_id": str(algo.get("orderId") or ""),
                                "client_algo_id": str(algo.get("clientOrderId") or ""),
                                "type": kind,
                                "protection_kind": protection_kind,
                                "side": side_value,
                                "status": str(algo.get("status") or "").upper(),
                                "trigger_price": str(algo.get("stopPrice") or algo.get("triggerPrice") or ""),
                                "quantity": str(algo.get("quantity") or ""),
                                "close_position": bool(algo.get("closePosition", False)),
                                "reduce_only": bool(algo.get("reduceOnly", False)),
                                "create_time_ms": algo.get("createTime"),
                                "update_time_ms": algo.get("updateTime"),
                                "actual_order_id": str(algo.get("actualOrderId") or ""),
                                "trigger_time_ms": algo.get("triggerTime"),
                            })
                        item["protection_candidates"] = candidates
                        stop_candidates = [x for x in candidates if x["protection_kind"] == "STOP_LOSS"]
                        take_candidates = [x for x in candidates if x["protection_kind"] == "TAKE_PROFIT"]
                        # Historical presence is discovery evidence only. Even a
                        # matching STOP + TAKE_PROFIT pair may be terminal,
                        # stale, wrong-quantity, or unrelated to this position.
                        # Never translate history candidates into protection
                        # coverage; only the independent active-order verifier
                        # may confirm current protection.
                        item["protection_candidate_count"] = len(candidates)
                        item["active_protection_candidate_count"] = sum(
                            1 for x in candidates
                            if x["status"] in {"NEW", "ACTIVE", "WORKING", "PENDING", "TRIGGERING"}
                        )
                        item["protective_order_audit"] = "MISSING_OR_UNVERIFIED"
                        item["historical_average_fill_price"] = str(entry_avg)
                        if item["exchange_order_audit"] == "MATCHED" and item["trade_history_audit"] == "MATCHED" and len(stop_candidates) == 1 and len(take_candidates) == 1:
                            item["audit_status"] = "EXCHANGE_EVIDENCE_COLLECTED_PROTECTION_MAPPING_REQUIRES_REVIEW"
                    except Exception as exc:
                        item["audit_error"] = str(exc)[:240]
                    historical_breaches.append(item)
            except Exception as exc:
                historical_breach_read_error = type(exc).__name__
        else:
            historical_breach_read_error = "HISTORICAL_BREACH_QUERY_UNAVAILABLE"

        unresolved_historical_breaches = [
            item for item in historical_breaches
            if item.get("resolution_status") != "RESOLVED"
        ]
        historical_breach_audit_complete = (
            historical_breach_read_error is None
            and historical_resolution_read_error is None
            and len(unresolved_historical_breaches) == 0
        )
        complete = active_state_complete and historical_breach_audit_complete
        if not complete:
            try:
                self.risk_ledger.set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
            except Exception:
                pass
        return {
            "attempted": True,
            "complete": complete,
            "active_state_complete": active_state_complete,
            "active_positions_or_reservations": len(reservations),
            "reconciled": reconciled,
            "reservation_count": len(reservations),
            "historical_breach_audit_complete": historical_breach_audit_complete,
            "historical_breach_count": len(historical_breaches),
            "unresolved_historical_breach_count": len(unresolved_historical_breaches),
            "historical_breaches": historical_breaches,
            "historical_breach_read_error": historical_breach_read_error,
            "historical_resolution_read_error": historical_resolution_read_error,
            "failures": failures,
            "kill_switch_cleared": False,
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
        }

    async def resolve_historical_breach(self, *, idempotency_key: str,
                                        resolution_notes: str,
                                        resolved_by: str = "authenticated_control_operator") -> dict:
        """Record incident containment only after a fresh read-only Demo exchange check.

        The original breach remains on the reservation forever. This method
        does not clear a kill switch or enable execution.
        """
        notes = str(resolution_notes or "").strip()
        if len(notes) < 10 or len(notes) > 2000:
            raise OrderRejected("Resolution notes must contain 10 to 2,000 characters.")
        row = self.risk_ledger.get_reservation(idempotency_key)
        if not row or not row.get("risk_breach_reason"):
            raise OrderRejected("No historical risk breach exists for this reservation.")
        if str(row.get("status") or "").upper() != "CLOSED":
            raise OrderRejected("Only a CLOSED reservation can be marked contained; reconcile or close it first.")
        symbol = str(row.get("symbol") or "").upper()
        if not symbol:
            raise OrderRejected("Historical breach is missing its symbol.")
        if not getattr(self.client, "api_key", None) or not getattr(self.client, "api_secret", None):
            raise OrderRejected("Binance Futures Demo credentials are required for fresh containment verification.")

        positions = await self.client.get_position_risk(symbol=symbol)
        matching = [p for p in positions if str(p.get("symbol", "")).upper() == symbol]
        if len(matching) != 1:
            raise OrderRejected("Containment verification requires exactly one authoritative symbol position row.")
        position_amount = self._decimal(matching[0].get("positionAmt", 0), "exchange position amount")
        if abs(position_amount) > Decimal("1e-12"):
            raise OrderRejected("Historical breach cannot be resolved while the Binance Demo position is non-flat.")

        open_orders = await self.client.get_open_orders(symbol=symbol)
        if not isinstance(open_orders, list) or open_orders:
            raise OrderRejected("Historical breach cannot be resolved while standard open orders remain.")

        now_ms = int(time.time() * 1000)
        algo_history = await self.client.get_all_algo_orders(
            symbol=symbol,
            start_time_ms=max(0, int(row.get("created_ms") or now_ms) - 24 * 60 * 60 * 1000),
            end_time_ms=now_ms,
            limit=1000,
        )
        if not isinstance(algo_history, list) or len(algo_history) >= 1000:
            raise OrderRejected("Conditional-order history is unavailable or truncated; containment cannot be verified.")
        active_algo_orders = [
            item for item in algo_history
            if str(item.get("status") or item.get("algoStatus") or "").upper()
            in {"NEW", "ACTIVE", "WORKING", "PENDING", "TRIGGERING"}
        ]
        if active_algo_orders:
            raise OrderRejected("Historical breach cannot be resolved while active conditional orders remain.")

        snapshot = {
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "verified_at_ms": now_ms,
            "symbol": symbol,
            "reservation_status": str(row["status"]),
            "exchange_position": {
                "positionAmt": str(position_amount),
                "entryPrice": str(matching[0].get("entryPrice") or ""),
                "markPrice": str(matching[0].get("markPrice") or ""),
                "unRealizedProfit": str(matching[0].get("unRealizedProfit") or ""),
            },
            "standard_open_order_count": len(open_orders),
            "conditional_order_history_count": len(algo_history),
            "active_conditional_order_count": 0,
            "original_stop_loss_breach_preserved": True,
        }
        record = getattr(self.risk_ledger, "record_historical_breach_resolution", None)
        if not callable(record):
            raise OrderRejected("Durable historical breach resolution storage is unavailable.")
        return record(
            idempotency_key=idempotency_key,
            symbol=symbol,
            breach_reason=str(row["risk_breach_reason"]),
            resolution_notes=notes,
            exchange_snapshot=snapshot,
            resolved_by=resolved_by,
        )

    async def place_market_order(self, *, symbol: str, side: str, quantity: float) -> dict:
        # Intentionally fail closed. Order submission stays disabled until the
        # full risk reservation, fill, protective-order, and reconciliation
        # lifecycle is integrated and certified.
        raise OrderRejected("Demo execution is safety-locked pending verified risk and protective-order integration (Stage 6.7).")
