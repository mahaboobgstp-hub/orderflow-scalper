
import asyncio
import math
import logging
import sqlite3
import time
from decimal import Decimal, InvalidOperation

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError, BinanceDemoOrderNotFound
from app.execution.risk_ledger import RiskLimits, ReservationRejected, SQLiteRiskLedger


logger = logging.getLogger(__name__)


class OrderRejected(ValueError):
    pass


class DemoOrderService:
    def __init__(self, *, client=None, risk_ledger=None):
        self.client = client or BinanceDemoClient()
        self.risk_ledger = risk_ledger or SQLiteRiskLedger()
        # Reconciliation is exclusive with entry-to-protection lifecycles,
        # while independent symbols may execute concurrently. Same-symbol work
        # remains serialized to prevent conflicting one-way positions.
        self._reconciliation_lock = asyncio.Lock()
        # Serialize exchange-state reads and symbol-scoped exit reconciliation.
        self._exchange_state_lock = asyncio.Lock()
        self._lifecycle_condition = asyncio.Condition()
        self._active_lifecycles = 0
        self._reconciliation_active = False
        self._reconciliation_waiters = 0
        self._symbol_locks = {}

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
        cached_lookup = getattr(self.client, "get_cached_exchange_symbol_info", None)
        if cached_lookup is not None:
            try:
                symbol_info = cached_lookup(sym)
            except BinanceDemoError as exc:
                raise OrderRejected(str(exc)) from exc
        else:
            symbol_lookup = getattr(self.client, "get_exchange_symbol_info", None)
            if symbol_lookup is not None:
                symbol_info = await symbol_lookup(sym)
            else:
                exchange_info = await self.client.get_exchange_info()
                symbol_info = next((item for item in exchange_info.get("symbols", []) if item.get("symbol") == sym), None)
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
            "max_notional": float(self._decimal(notional_filter.get("maxNotional", 0), "maximum notional")) if notional_filter and notional_filter.get("filterType") == "NOTIONAL" and notional_filter.get("applyMaxToMarket", False) else 0.0,
            "symbol_status": symbol_info.get("status"),
        }

    async def _validate_exchange_rules(
        self,
        symbol: str,
        quantity: Decimal,
    ) -> None:
        # Reuse the client's indexed exchangeInfo snapshot when available.
        cached_lookup = getattr(self.client, "get_cached_exchange_symbol_info", None)
        if cached_lookup is not None:
            try:
                symbol_info = cached_lookup(symbol)
            except BinanceDemoError as exc:
                raise OrderRejected(str(exc)) from exc
        else:
            symbol_lookup = getattr(self.client, "get_exchange_symbol_info", None)
            if symbol_lookup is not None:
                symbol_info = await symbol_lookup(symbol)
            else:
                exchange_info = await self.client.get_exchange_info()
                symbol_info = next((item for item in exchange_info.get("symbols", []) if item.get("symbol") == symbol), None)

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
        started = time.perf_counter()
        try:
            result = getattr(self.risk_ledger, method_name)(*args, **kwargs)
            logger.info(
                "DEMO_RISK_LEDGER operation=%s elapsed_ms=%.2f outcome=OK",
                method_name, (time.perf_counter() - started) * 1000,
            )
            return result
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

    async def process_exit_trade_event(self, event: dict) -> dict:
        """Reconcile reduce-side fills from complete Binance Demo REST trade history.

        The private-stream event is only a wake-up signal. Its last-fill fields
        are never trusted; every exit is sourced and deduplicated by Binance's
        authoritative user-trade ID.
        """
        if not isinstance(event, dict) or str(event.get("e") or "") != "ORDER_TRADE_UPDATE":
            return {"status": "IGNORED", "reason": "NOT_AN_ORDER_TRADE_UPDATE"}
        order_event = event.get("o")
        if not isinstance(order_event, dict):
            raise OrderRejected("Binance order event is missing its order payload.")
        symbol = str(order_event.get("s") or "").strip().upper()
        if not symbol:
            raise OrderRejected("Binance order event omitted symbol.")

        rows = [
            row for row in self.risk_ledger.get_open_positions()
            if str(row.get("symbol") or "").upper() == symbol
            and str(row.get("status") or "").upper() == "OPEN"
            and self._decimal(row.get("filled_quantity", 0), "durable filled quantity") > 0
        ]
        if not rows:
            return {"status": "IGNORED", "reason": "NO_OPEN_RESERVATIONS_FOR_SYMBOL", "symbol": symbol}

        # A flat Binance position is the event-driven trigger for immediate,
        # symbol-scoped reservation closure. Reuse the same strict close workflow
        # as manual execution; never launch account-wide reconciliation here.
        async with self._exchange_state_lock:
            exchange_amount = self._decimal(
                await self._symbol_position_amount_or_flat(symbol),
                "Binance net position amount",
            )
            flat_tolerance = max(
                Decimal("1e-10"),
                sum((self._decimal(row.get("remaining_quantity", row.get("filled_quantity", 0)), "remaining quantity") for row in rows), Decimal("0")) * Decimal("1e-8"),
            )
            if abs(exchange_amount) <= flat_tolerance:
                # The reconciler re-reads all same-symbol lots and independently
                # verifies complete Binance trade history, zero net position,
                # no open standard/Algo orders, and terminal protection states.
                # It allocates FIFO exits and closes every fully exited lot.
                result = await self._reconcile_external_flattened_position(rows[0])
                closed = result.get("closed_reservations", [])
                logger.info(
                    "EVENT_DRIVEN_RESERVATION_RECONCILIATION symbol=%s status=%s closed_count=%s",
                    symbol, result.get("status"), len(closed),
                )
                return {
                    **result,
                    "trigger": "BINANCE_PRIVATE_ORDER_TRADE_UPDATE",
                    "latency_target": "SECONDS",
                }

        now_ms = int(time.time() * 1000)
        oldest_created = min(int(row.get("created_ms") or 0) for row in rows)
        if oldest_created <= 0 or oldest_created < now_ms - 7 * 24 * 60 * 60 * 1000:
            raise OrderRejected("Exit trade-history window is outside Binance's verifiable seven-day window.")

        # Binance's endpoint is capped at 1,000 rows. A full page is ambiguous,
        # so fail closed rather than claiming complete history or partially rebasing.
        trades = await self.client.get_user_trades(
            symbol=symbol, start_time_ms=max(0, oldest_created - 1000),
            end_time_ms=now_ms, limit=1000,
        )
        if not isinstance(trades, list) or len(trades) >= 1000:
            raise OrderRejected("Exit trade history is missing, malformed, or truncated; risk rebase is blocked.")

        def side_of(trade):
            buyer = trade.get("buyer")
            if buyer is True or str(buyer).lower() == "true":
                return "BUY"
            if buyer is False or str(buyer).lower() == "false":
                return "SELL"
            raise OrderRejected("Binance trade history contains an invalid buyer-side field.")

        parsed = []
        for trade in trades:
            if not isinstance(trade, dict) or trade.get("id") is None or trade.get("orderId") is None:
                raise OrderRejected("Binance trade history omitted a unique trade or order ID.")
            qty = self._decimal(trade.get("qty"), "trade quantity")
            price = self._decimal(trade.get("price"), "trade price")
            trade_time = self._decimal(trade.get("time"), "trade timestamp")
            pnl = self._decimal(trade.get("realizedPnl", 0), "realized P&L")
            commission = self._decimal(trade.get("commission", 0), "commission")
            if qty <= 0 or price <= 0 or trade_time <= 0 or commission < 0:
                raise OrderRejected("Binance trade history contains invalid exit economics.")
            position_side = str(trade.get("positionSide") or "BOTH").upper()
            if position_side not in {"BOTH", "LONG", "SHORT"}:
                raise OrderRejected("Binance trade history contains an ambiguous position side.")
            parsed.append({
                "trade_id": str(trade["id"]), "order_id": str(trade["orderId"]),
                "side": side_of(trade), "position_side": position_side,
                "quantity": qty, "price": price, "trade_time_ms": int(trade_time),
                "realized_pnl": pnl, "commission": commission,
            })

        entry_orders = {str(row.get("exchange_order_id") or "") for row in rows}
        if "" in entry_orders:
            raise OrderRejected("An open reservation is missing its authoritative entry order ID.")
        expected_sides = {str(row.get("side") or "").upper() for row in rows}
        if len(expected_sides) != 1:
            raise OrderRejected("Mixed-direction open reservations make exit attribution ambiguous.")
        expected_entry_side = next(iter(expected_sides))
        if expected_entry_side not in {"BUY", "SELL"}:
            raise OrderRejected("Open reservation has an invalid entry direction.")

        # Verify every durable entry against the same complete history snapshot
        # before writing any exit event.
        for row in rows:
            order_id = str(row["exchange_order_id"])
            entry_trades = [item for item in parsed if item["order_id"] == order_id]
            if not entry_trades or any(item["side"] != expected_entry_side for item in entry_trades):
                raise OrderRejected("Original entry fills are missing or directionally inconsistent in Binance history.")
            entry_qty = sum((item["quantity"] for item in entry_trades), Decimal("0"))
            expected_qty = self._decimal(row.get("filled_quantity", 0), "durable filled quantity")
            tolerance = max(Decimal("1e-10"), expected_qty * Decimal("1e-8"))
            if abs(entry_qty - expected_qty) > tolerance:
                raise OrderRejected("Binance entry fills do not reconcile to the durable reservation quantity.")

        exits = [
            item for item in parsed
            if item["order_id"] not in entry_orders and item["side"] != expected_entry_side
        ]
        expected_position_side = "LONG" if expected_entry_side == "BUY" else "SHORT"
        if any(item["position_side"] not in {"BOTH", expected_position_side} for item in exits):
            raise OrderRejected("Exit history positionSide does not match the durable entry direction.")

        total_remaining = sum((
            self._decimal(row.get("remaining_quantity", row.get("filled_quantity", 0)), "remaining quantity")
            for row in rows
        ), Decimal("0"))
        total_exit = sum((item["quantity"] for item in exits), Decimal("0"))
        tolerance = max(Decimal("1e-10"), total_remaining * Decimal("1e-8"))
        if total_exit > total_remaining + tolerance:
            raise OrderRejected("Binance exit history exceeds the aggregate remaining reservation quantity.")

        allocations = []
        for item in sorted(exits, key=lambda value: (value["trade_time_ms"], value["trade_id"])):
            result = self.risk_ledger.record_exit_trade(
                trade_id=item["trade_id"], symbol=symbol,
                closing_side=item["side"], quantity=float(item["quantity"]),
                price=float(item["price"]), realized_pnl=float(item["realized_pnl"]),
                commission=float(item["commission"]), trade_time_ms=item["trade_time_ms"],
                history_complete=True, position_side=item["position_side"],
                order_id=item["order_id"], client_order_id=None, now_ms=now_ms,
            )
            allocations.append(result)

        return {
            "status": "RECONCILED" if allocations else "NO_EXIT_TRADES",
            "symbol": symbol, "exit_trade_count": len(allocations),
            "allocations": allocations, "history_complete": True,
            "source": "BINANCE_DEMO_USER_TRADES",
        }

    async def process_private_order_event(self, event: dict) -> dict:
        """Dispatch a private order update to authoritative entry and exit reconciliation."""
        entry_result = await self.process_entry_fill_event(event)
        if entry_result.get("status") != "IGNORED":
            return {"entry": entry_result, "exit": {"status": "NOT_REQUIRED"}}
        exit_result = await self.process_exit_trade_event(event)
        return {"entry": entry_result, "exit": exit_result}

    async def process_entry_fill_event(self, event: dict) -> dict:
        """Apply a Binance Demo entry event using authoritative order and trade REST data.

        WebSocket payloads are treated as wake-up signals only. Trade IDs from
        Binance are the durable idempotency keys; cumulative order totals are
        independently reconciled before the method returns.
        """
        if not isinstance(event, dict) or str(event.get("e") or "") != "ORDER_TRADE_UPDATE":
            return {"status": "IGNORED", "reason": "NOT_AN_ENTRY_ORDER_EVENT"}
        order_event = event.get("o")
        if not isinstance(order_event, dict):
            raise OrderRejected("Binance order event is missing its order payload.")
        symbol = str(order_event.get("s") or "").strip().upper()
        order_id = order_event.get("i")
        client_order_id = str(order_event.get("c") or "").strip()
        if not symbol or order_id is None:
            raise OrderRejected("Binance order event omitted symbol or exchange order ID.")

        rows = self.risk_ledger.get_open_positions()
        matches = [
            row for row in rows
            if str(row.get("symbol") or "").upper() == symbol
            and (
                str(row.get("exchange_order_id") or "") == str(order_id)
                or (client_order_id and str(row.get("client_order_id") or "") == client_order_id)
            )
            and str(row.get("execution_mode") or "").upper() == "MANUAL_DEMO"
        ]
        if not matches:
            return {"status": "IGNORED", "reason": "NO_MATCHING_MANUAL_DEMO_ENTRY"}
        if len(matches) != 1:
            raise OrderRejected("Binance entry event matches multiple Manual Demo reservations.")

        row = matches[0]
        key = str(row["idempotency_key"])
        # Fetch the order by the durable exchange order ID; never book event
        # last-fill fields directly because events can be duplicated or reordered.
        authoritative = await self.client.get_order(symbol=symbol, order_id=order_id)
        status = str(authoritative.get("status") or "").upper()
        filled_qty = self._decimal(authoritative.get("executedQty", "0"), "cumulative executed quantity")
        filled_quote = self._decimal(authoritative.get("cumQuote", "0"), "cumulative filled notional")

        fill_audit = None
        if filled_qty > 0:
            if filled_quote <= 0:
                average = self._decimal(authoritative.get("avgPrice", "0"), "authoritative average fill price")
                if average <= 0:
                    self.mark_entry_unknown(key)
                    raise OrderRejected("Binance reports a partial fill without a verifiable cumulative notional.")
                filled_quote = filled_qty * average
            fill_audit = await self._persist_authoritative_order_fills(
                symbol=symbol,
                order_id=str(order_id),
                expected_quantity=filled_qty,
                expected_notional=filled_quote,
                idempotency_key=key,
            )

        if status in {"CANCELED", "REJECTED", "EXPIRED"}:
            result = self.release_entry_confirmed(
                key,
                reason="Terminal Binance Demo entry event reconciled against authoritative order and trade history.",
                exchange_status=status,
                client_order_id=str(row.get("client_order_id") or client_order_id),
                reconciliation_id=f"WS-ENTRY:{order_id}:{status}:{filled_qty}:{filled_quote}",
            )
            return {"status": result.get("status"), "order_status": status,
                    "fill_audit": fill_audit, "reservation": result}

        if status == "FILLED":
            current = self.risk_ledger.get_reservation(key)
            if not current or current.get("status") != "OPEN":
                self.mark_entry_unknown(key)
                raise OrderRejected("Fully filled Binance order is not reflected as OPEN in the durable risk ledger.")
        elif status == "PARTIALLY_FILLED":
            current = self.risk_ledger.get_reservation(key)
            if not current or current.get("status") not in {"PARTIAL", "OPEN"}:
                self.mark_entry_unknown(key)
                raise OrderRejected("Partial Binance fill is not reflected in the durable risk ledger.")
        elif status not in {"NEW", "PENDING_NEW"}:
            self.mark_entry_unknown(key)
            raise OrderRejected("Binance entry event has an unsupported or ambiguous order state.")

        current = self.risk_ledger.get_reservation(key)
        if filled_qty > 0:
            actual_qty = self._decimal(current.get("filled_quantity", 0), "ledger cumulative filled quantity")
            actual_quote = self._decimal(current.get("filled_notional", 0), "ledger cumulative filled notional")
            tolerance_qty = max(Decimal("1e-12"), filled_qty * Decimal("1e-9"))
            tolerance_quote = max(Decimal("1e-8"), filled_quote * Decimal("1e-9"))
            if abs(actual_qty - filled_qty) > tolerance_qty or abs(actual_quote - filled_quote) > tolerance_quote:
                self.mark_entry_unknown(key)
                raise OrderRejected("Post-fill ledger totals do not match Binance cumulative order totals.")
            average = self._decimal(current.get("entry_price"), "ledger weighted-average entry price")
            expected_average = filled_quote / filled_qty
            if abs(average - expected_average) > max(Decimal("1e-8"), abs(expected_average) * Decimal("1e-9")):
                self.mark_entry_unknown(key)
                raise OrderRejected("Post-fill ledger average entry price does not match Binance trade history.")
        return {"status": current.get("status"), "order_status": status,
                "fill_audit": fill_audit, "reservation": current}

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

    def close_position_confirmed(self, idempotency_key: str, *, net_pnl: float, now_ms: int | None = None, require_exit_allocations: bool = False) -> dict:
        if require_exit_allocations:
            row = self.risk_ledger.get_reservation(idempotency_key)
            if not row:
                raise OrderRejected("Cannot close an unknown durable reservation.")
            filled = self._decimal(row.get("filled_quantity", 0), "filled quantity")
            remaining = self._decimal(row.get("remaining_quantity", row.get("filled_quantity", 0)), "remaining quantity")
            remaining_risk = self._decimal(row.get("remaining_risk_cash", row.get("filled_risk_cash", 0)), "remaining risk")
            tolerance = max(Decimal("1e-10"), filled * Decimal("1e-8"))
            allocations = self.risk_ledger.get_exit_allocations()
            allocated = sum((
                self._decimal(item.get("quantity", 0), "allocated exit quantity")
                for item in allocations if item.get("idempotency_key") == idempotency_key
            ), Decimal("0"))
            if remaining > tolerance or remaining_risk > tolerance or abs(allocated - filled) > tolerance:
                raise OrderRejected("POSITION_CLOSE_REQUIRES_ZERO_REMAINING_QUANTITY_AND_COMPLETE_DURABLE_EXIT_ALLOCATIONS")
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

    async def reconcile_unknown_protections(self) -> dict:
        """Verify existing Demo protections only after the exchange position matches the ledger.

        A flat position is routed through the existing strict external-close
        reconciliation; it is never treated as an active position merely because
        its reservation row still says OPEN. This worker never opens or cancels
        orders and never clears a kill switch.
        """
        rows = [
            row for row in self.risk_ledger.get_open_positions()
            if str(row.get("status") or "").upper() == "OPEN"
            and self._decimal(row.get("filled_quantity", 0), "filled quantity") > 0
        ]
        by_symbol = {}
        for row in rows:
            by_symbol.setdefault(str(row.get("symbol") or "").upper(), []).append(row)

        checked = 0
        confirmed = 0
        unresolved = []
        flat_reconciled = 0
        for symbol, symbol_rows in by_symbol.items():
            sides = {str(row.get("side") or "").upper() for row in symbol_rows}
            if len(sides) != 1 or not sides.issubset({"BUY", "SELL"}):
                unresolved.append({"symbol": symbol, "reason": "DURABLE_POSITION_DIRECTION_AMBIGUOUS"})
                continue
            sign = Decimal("1") if next(iter(sides)) == "BUY" else Decimal("-1")
            expected = sum((
                self._decimal(row.get("remaining_quantity", row.get("filled_quantity", 0)), "remaining quantity") * sign
                for row in symbol_rows
            ), Decimal("0"))
            try:
                actual = self._decimal(await self._symbol_position_amount_or_flat(symbol), "Binance net position amount")
            except Exception as exc:
                unresolved.append({"symbol": symbol, "reason": f"BINANCE_POSITION_READ_FAILED:{type(exc).__name__}"})
                continue
            tolerance = max(Decimal("1e-10"), abs(expected) * Decimal("1e-8"))
            if abs(actual - expected) > tolerance:
                unresolved.append({"symbol": symbol, "reason": "BINANCE_POSITION_DOES_NOT_MATCH_DURABLE_REMAINING_QUANTITY"})
                continue
            if abs(actual) <= tolerance and abs(expected) <= tolerance:
                try:
                    result = await self.process_exit_trade_event({
                        "e": "ORDER_TRADE_UPDATE",
                        "o": {"s": symbol, "i": "TARGETED-FLAT-POSITION-RECOVERY"},
                    })
                    if str(result.get("status") or "").upper() == "CLOSED":
                        flat_reconciled += len(symbol_rows)
                    else:
                        unresolved.append({"symbol": symbol, "reason": f"FLAT_POSITION_RECONCILIATION:{result.get('status') or 'INCOMPLETE'}"})
                except Exception as exc:
                    unresolved.append({"symbol": symbol, "reason": f"FLAT_POSITION_RECONCILIATION_FAILED:{type(exc).__name__}"})
                continue

            for row in symbol_rows:
                key = str(row.get("idempotency_key") or "")
                if not key:
                    unresolved.append({"symbol": symbol, "reason": "RESERVATION_IDENTITY_MISSING"})
                    continue
                coverage = self.risk_ledger.protection_status(key)
                for item in coverage.get("orders", []):
                    if str(item.get("status") or "").upper() != "UNKNOWN":
                        continue
                    checked += 1
                    exchange_id = str(item.get("exchange_order_id") or "").strip()
                    client_id = str(item.get("client_order_id") or "").strip()
                    if not exchange_id or not client_id:
                        unresolved.append({"symbol": symbol, "role": item.get("role"), "reason": "EXCHANGE_OR_CLIENT_ORDER_ID_MISSING"})
                        continue
                    expected_type = "STOP_MARKET" if str(item.get("role")).upper() == "STOP_LOSS" else "TAKE_PROFIT_MARKET"
                    try:
                        verified = await self.client.verify_protective_algo_order(
                            symbol=symbol, algo_id=exchange_id, client_algo_id=client_id,
                            expected_side=str(item.get("side") or ""),
                            expected_type=expected_type,
                            expected_trigger=float(item.get("trigger_price")),
                        )
                        self.reconcile_protection(
                            item["protection_id"],
                            reconciliation_id=f"TARGETED-UNKNOWN-PROTECTION:{item['protection_id']}:{verified['status']}:{exchange_id}",
                            client_order_id=client_id,
                            exchange_status=str(verified["status"]),
                            exchange_order_id=exchange_id,
                        )
                        confirmed += 1
                    except Exception as exc:
                        unresolved.append({
                            "symbol": symbol, "role": str(item.get("role") or ""),
                            "reason": f"BINANCE_PROTECTION_VERIFICATION_FAILED:{type(exc).__name__}",
                        })
                        detail = " ".join(str(exc).split())[:180]
                        logger.warning(
                            "DEMO_UNKNOWN_PROTECTION_REMAINS_UNRESOLVED symbol=%s role=%s error=%s detail=%s",
                            symbol, item.get("role"), type(exc).__name__, detail,
                        )
        result = {
            "status": "COMPLETE" if not unresolved else "INCOMPLETE",
            "checked": checked, "confirmed": confirmed,
            "flat_reconciled_reservations": flat_reconciled,
            "unresolved": unresolved,
            "orders_placed": 0, "orders_cancelled": 0, "kill_switch_cleared": False,
        }
        logger.info("DEMO_TARGETED_PROTECTION_RECOVERY result=%s", result)
        return result

    @staticmethod
    def _classify_exchange_reservation_presence(exchange_amount: Decimal, reservation_amount: Decimal) -> str:
        """Classify presence without treating an exchange-only position as a ledger mismatch.

        Binance is authoritative for live exchange positions. The PostgreSQL
        risk ledger represents reservations created by this service only; it is
        not a complete inventory of positions owned by other execution engines.
        """
        tolerance = max(
            Decimal("1e-10"),
            max(abs(exchange_amount), abs(reservation_amount)) * Decimal("1e-8"),
        )
        exchange_present = abs(exchange_amount) > tolerance
        reservation_present = abs(reservation_amount) > tolerance
        if exchange_present and not reservation_present:
            return "EXCHANGE_ONLY"
        if reservation_present and not exchange_present:
            return "RESERVATION_ONLY"
        if not exchange_present and not reservation_present:
            return "BOTH_FLAT"
        if abs(exchange_amount - reservation_amount) > tolerance:
            return "QUANTITY_MISMATCH"
        return "MATCHED"

    async def reconcile_account_snapshot(self) -> dict:
        """Read-only account-wide reconciliation of Demo positions and both Flow protection legs.

        This method never creates/cancels orders and never clears a kill switch.
        Unknown exchange positions, ledger mismatches, missing legs and ambiguous
        protection records remain unresolved and therefore block entry.
        """
        started = time.perf_counter()
        unresolved = []
        checked_positions = 0
        checked_legs = 0
        verified_legs = 0
        try:
            exchange_rows = await self.client.get_position_risk()
            if not isinstance(exchange_rows, list):
                raise OrderRejected("BINANCE_POSITION_SNAPSHOT_INVALID")
            exchange_by_symbol = {}
            for item in exchange_rows:
                if not isinstance(item, dict):
                    raise OrderRejected("BINANCE_POSITION_ROW_INVALID")
                symbol = str(item.get("symbol") or "").upper()
                if not symbol:
                    raise OrderRejected("BINANCE_POSITION_SYMBOL_MISSING")
                amount = self._decimal(item.get("positionAmt", 0), "exchange position amount")
                if abs(amount) > Decimal("1e-12"):
                    if symbol in exchange_by_symbol:
                        raise OrderRejected("BINANCE_DUPLICATE_NONZERO_POSITION_ROWS")
                    exchange_by_symbol[symbol] = amount

            ledger_rows = self.risk_ledger.get_open_positions()
            if not isinstance(ledger_rows, list):
                raise OrderRejected("DURABLE_LEDGER_SNAPSHOT_INVALID")
            active = [row for row in ledger_rows
                      if str(row.get("status") or "").upper() in {"OPEN", "PARTIAL"}
                      and self._decimal(row.get("remaining_quantity", row.get("filled_quantity", 0)),
                                        "durable remaining quantity") > Decimal("1e-12")]
            ledger_by_symbol = {}
            for row in active:
                symbol = str(row.get("symbol") or "").upper()
                side = str(row.get("side") or "").upper()
                if not symbol or side not in {"BUY", "SELL"}:
                    unresolved.append({"symbol": symbol or "UNKNOWN", "reason": "DURABLE_POSITION_IDENTITY_OR_SIDE_INVALID"})
                    continue
                sign = Decimal("1") if side == "BUY" else Decimal("-1")
                ledger_by_symbol[symbol] = ledger_by_symbol.get(symbol, Decimal("0")) + (
                    self._decimal(row.get("remaining_quantity", row.get("filled_quantity", 0)),
                                  "durable remaining quantity") * sign
                )

            for symbol in sorted(set(exchange_by_symbol) | set(ledger_by_symbol)):
                actual = exchange_by_symbol.get(symbol, Decimal("0"))
                expected = ledger_by_symbol.get(symbol, Decimal("0"))
                checked_positions += 1
                presence = self._classify_exchange_reservation_presence(actual, expected)
                if presence == "EXCHANGE_ONLY":
                    # This service's PostgreSQL reservations are not a complete
                    # inventory of positions created by Flow or other engines.
                    # Keep the position unresolved here; its owning engine must
                    # verify it directly against Binance. Never call it a
                    # quantity mismatch or infer that Binance is flat.
                    unresolved.append({
                        "symbol": symbol,
                        "reason": "EXCHANGE_POSITION_NOT_IN_STAGE6_RESERVATIONS",
                        "exchange_amount": str(actual),
                        "ledger_amount": "0",
                        "position_authority": "BINANCE",
                    })
                    logger.info(
                        "DEMO_EXCHANGE_POSITION_OUTSIDE_STAGE6_RESERVATIONS symbol=%s exchange_amount=%s",
                        symbol, actual,
                    )
                    continue
                if presence == "RESERVATION_ONLY":
                    unresolved.append({
                        "symbol": symbol,
                        "reason": "STAGE6_RESERVATION_WITHOUT_EXCHANGE_POSITION",
                        "exchange_amount": "0",
                        "ledger_amount": str(expected),
                    })
                    continue
                if presence == "QUANTITY_MISMATCH":
                    unresolved.append({"symbol": symbol, "reason": "STAGE6_EXCHANGE_RESERVATION_QUANTITY_MISMATCH",
                                       "exchange_amount": str(actual), "ledger_amount": str(expected)})
                    continue
                if presence == "BOTH_FLAT":
                    continue
                symbol_rows = [row for row in active if str(row.get("symbol") or "").upper() == symbol]
                for row in symbol_rows:
                    key = str(row.get("idempotency_key") or "")
                    if not key:
                        unresolved.append({"symbol": symbol, "reason": "RESERVATION_IDENTITY_MISSING"})
                        continue
                    coverage = self.risk_ledger.protection_status(key)
                    orders = coverage.get("orders", []) if isinstance(coverage, dict) else []
                    by_role = {}
                    for order in orders:
                        role = str(order.get("role") or "").upper()
                        if role in {"STOP_LOSS", "TAKE_PROFIT"}:
                            by_role.setdefault(role, []).append(order)
                    for role in ("STOP_LOSS", "TAKE_PROFIT"):
                        candidates = by_role.get(role, [])
                        if len(candidates) != 1:
                            unresolved.append({"symbol": symbol, "role": role,
                                               "reason": "PROTECTION_LEG_MISSING_OR_AMBIGUOUS"})
                            continue
                        item = candidates[0]
                        checked_legs += 1
                        exchange_id = str(item.get("exchange_order_id") or "").strip()
                        client_id = str(item.get("client_order_id") or "").strip()
                        try:
                            trigger = self._decimal(item.get("trigger_price"), "protective trigger price")
                            if not exchange_id or not client_id or trigger <= 0:
                                raise OrderRejected("PROTECTION_ID_OR_TRIGGER_MISSING")
                            expected_type = "STOP_MARKET" if role == "STOP_LOSS" else "TAKE_PROFIT_MARKET"
                            verified = await self.client.verify_protective_algo_order(
                                symbol=symbol, algo_id=exchange_id, client_algo_id=client_id,
                                expected_side=str(item.get("side") or ""),
                                expected_type=expected_type, expected_trigger=float(trigger),
                            )
                            status = str(verified.get("status") or "").upper()
                            if status not in {"NEW", "ACTIVE", "WORKING", "PENDING"}:
                                raise OrderRejected("PROTECTIVE_ORDER_NOT_ACTIVE")
                            if str(item.get("status") or "").upper() == "UNKNOWN":
                                self.reconcile_protection(
                                    item["protection_id"],
                                    reconciliation_id=f"ACCOUNT-SNAPSHOT:{item['protection_id']}:{status}:{exchange_id}",
                                    client_order_id=client_id, exchange_status=status,
                                    exchange_order_id=exchange_id,
                                )
                            verified_legs += 1
                        except Exception as exc:
                            unresolved.append({"symbol": symbol, "role": role,
                                               "reason": f"PROTECTION_VERIFICATION_FAILED:{type(exc).__name__}"})
            result = {
                "status": "COMPLETE" if not unresolved and checked_positions == len(set(exchange_by_symbol) | set(ledger_by_symbol))
                          and verified_legs == checked_legs else "INCOMPLETE",
                "mode": "BINANCE_FUTURES_DEMO_ONLY",
                "checked_positions": checked_positions,
                "exchange_nonzero_positions": len(exchange_by_symbol),
                "durable_open_symbols": len(ledger_by_symbol),
                "checked_protection_legs": checked_legs,
                "verified_protection_legs": verified_legs,
                "unresolved": unresolved,
                "orders_placed": 0, "orders_cancelled": 0, "kill_switch_cleared": False,
                "duration_ms": round((time.perf_counter() - started) * 1000, 3),
            }
        except Exception as exc:
            result = {
                "status": "INCOMPLETE", "mode": "BINANCE_FUTURES_DEMO_ONLY",
                "checked_positions": checked_positions, "checked_protection_legs": checked_legs,
                "verified_protection_legs": verified_legs,
                "unresolved": unresolved + [{"reason": f"ACCOUNT_SNAPSHOT_FAILED:{type(exc).__name__}"}],
                "orders_placed": 0, "orders_cancelled": 0, "kill_switch_cleared": False,
                "duration_ms": round((time.perf_counter() - started) * 1000, 3),
            }
        logger.info("DEMO_ACCOUNT_RECONCILIATION result=%s", result)
        return result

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
        """Run protected execution with per-symbol exclusion and reconciliation fencing."""
        lifecycle_started = time.perf_counter()
        outcome = "ERROR"
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise OrderRejected("A valid symbol is required for execution.")
        symbol_lock = self._symbol_locks.setdefault(sym, asyncio.Lock())
        async with symbol_lock:
            async with self._lifecycle_condition:
                while self._reconciliation_active or self._reconciliation_waiters:
                    await self._lifecycle_condition.wait()
                self._active_lifecycles += 1
            try:
                result = await self._execute_protected_demo_order_locked(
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
                outcome = str(result.get("status", "UNKNOWN")) if isinstance(result, dict) else "UNKNOWN"
                return result
            finally:
                async with self._lifecycle_condition:
                    self._active_lifecycles = max(0, self._active_lifecycles - 1)
                    self._lifecycle_condition.notify_all()
                logger.info(
                    "DEMO_ORDER_LIFECYCLE symbol=%s mode=%s outcome=%s elapsed_ms=%.2f",
                    sym, execution_mode, outcome,
                    (time.perf_counter() - lifecycle_started) * 1000,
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
        timeout_seconds = max(0.1, min(3.0, float(preflight_timeout_seconds)))
        preflight_started = time.monotonic()
        preflight_deadline = preflight_started + timeout_seconds

        async def preflight_call(stage: str, awaitable):
            stage_started = time.perf_counter()
            remaining = preflight_deadline - time.monotonic()
            if remaining <= 0:
                raise OrderRejected(
                    f"Demo preflight total deadline exceeded before {stage} "
                    f"({timeout_seconds:.2f}s budget)."
                )
            try:
                result = await asyncio.wait_for(awaitable, timeout=remaining)
                logger.info(
                    "DEMO_EXECUTION_STAGE stage=%s symbol=%s elapsed_ms=%.2f outcome=OK",
                    stage, sym, (time.perf_counter() - stage_started) * 1000,
                )
                return result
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

        # All independent read-only Binance preflight checks share one bounded
        # deadline and run concurrently. Serial symbol-rule/filter reads used to
        # consume the same short execution window before position/book checks.
        _, protection_filters, mode, position_amount, open_orders, quote = await preflight_batch([
            ("EXCHANGE_SYMBOL_RULES", self._validate_exchange_rules(sym, qty)),
            ("PROTECTION_PRICE_TICK", self.get_symbol_filters(sym)),
            ("POSITION_MODE", self.client.get_position_mode()),
            ("POSITION_RISK", self._symbol_position_amount_or_flat(sym)),
            ("OPEN_ORDERS_STANDARD_AND_ALGO", self.client.get_open_orders(symbol=sym)),
            ("EXECUTABLE_BOOK_TICKER", self.client.get_book_ticker(sym)),
        ])
        if bool(mode.get("dualSidePosition")):
            raise OrderRejected("Hedge mode is unsupported by the Stage 6.7 one-way Demo coordinator.")
        # One-way execution cannot add a second manual trade to an active net
        # position. The autonomous coordinator is also flat-only at this entry
        # boundary; opposing orders are rejected rather than treated as hedges.
        if abs(position_amount) > Decimal("1e-12"):
            active_direction = "BUY" if position_amount > 0 else "SELL"
            reason = "DUPLICATE_SAME_DIRECTION_POSITION" if active_direction == direction else "CONFLICTING_DIRECTION_ACTIVE_FOR_SYMBOL"
            raise OrderRejected(reason)
        if execution_mode != "MANUAL_DEMO":
            if abs(position_amount) > Decimal("1e-12"):
                raise OrderRejected("A verified flat one-way Demo position is required before entry.")
            if open_orders:
                raise OrderRejected("Existing Demo open orders must be reconciled before a new entry.")
        slip_limit = self._decimal(max_slippage_pct, "maximum slippage percentage")
        if slip_limit <= 0 or slip_limit > Decimal("2"):
            raise OrderRejected("Maximum slippage must be greater than zero and no more than 2%.")
        executable = self._decimal(quote.get("askPrice" if direction == "BUY" else "bidPrice"), "executable book price")
        if executable <= 0:
            raise OrderRejected("Executable bid/ask is unavailable; entry is blocked.")
        adverse = ((executable - entry) / entry * 100) if direction == "BUY" else ((entry - executable) / entry * 100)
        if adverse > slip_limit:
            raise OrderRejected("Pre-trade slippage guard rejected the executable price.")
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
        signed_expected = expected_amount if direction == "BUY" else -expected_amount
        position_tolerance = max(Decimal("1e-10"), abs(signed_expected) * Decimal("1e-8"))
        if expected_amount <= 0 or abs(live_amount - signed_expected) > position_tolerance:
            activate_global_halt(f"PROTECTION_POSITION_COVERAGE_MISMATCH:{idempotency_key}")
            raise OrderRejected("Binance live position quantity does not match the filled quantity; protection coverage cannot be certified.")
        actual_entry = float(position["entry_price"])
        # Percentage exits are anchored to the authoritative weighted-average
        # trade fill, not the pre-entry quote. Both manual and autonomous paths
        # use this shared coordinator, so Binance receives identical protection.
        if stop_pct is not None:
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
                    # Fail closed for autonomous execution, then attempt a verified
                    # reduce-only emergency close. Manual failures remain order-scoped.
                    halt_note = "manual order remains isolated for order-specific reconciliation" if execution_mode == "MANUAL_DEMO" else "persistent autonomous halt remains active"
                    try:
                        activate_global_halt(f"PROTECTION_FAILURE:{idempotency_key}:{role}")
                        live = await self.client.get_position_risk(symbol=sym)
                        matches = [p for p in live if str(p.get("symbol", "")).upper() == sym]
                        if len(matches) != 1:
                            raise OrderRejected("Emergency close could not establish a unique exchange position.")
                        amount = self._decimal(matches[0].get("positionAmt", 0), "emergency position amount")
                        expected_amount = self._decimal(position.get("filled_quantity", 0), "filled quantity")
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
                        raise OrderRejected(f"{role} verification failed and emergency close is unconfirmed; {halt_note}: {close_exc}") from exc
                    raise OrderRejected(f"{role} verification failed; emergency reduce-only close was confirmed; {halt_note}.") from exc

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
        }

    async def close_protected_demo_position(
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
        protection = self.protection_status(idempotency_key)
        if not protection.get("protected") or protection.get("missing_roles"):
            raise OrderRejected("Both confirmed protective orders are required before closing a Demo position.")
        try:
            positions = await self.client.get_position_risk(symbol=symbol)
            matching = [p for p in positions if str(p.get("symbol", "")).upper() == symbol]
            if len(matching) != 1:
                raise OrderRejected("Exchange position snapshot is missing or ambiguous.")
            amount = self._decimal(matching[0].get("positionAmt", 0), "position amount")
            expected = self._decimal(row.get("filled_quantity", 0), "durable filled quantity")
            signed_expected = expected if side == "BUY" else -expected
            tolerance = max(Decimal("1e-10"), abs(signed_expected) * Decimal("1e-8"))
            if expected <= 0 or abs(amount - signed_expected) > tolerance:
                raise OrderRejected("Exchange position side/quantity does not match the durable risk ledger.")

            # Remove both protective orders with exchange-confirmed terminal state
            # before sending the reduce-only market close.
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

            entry_order_id = row.get("exchange_order_id")
            if not entry_order_id:
                raise OrderRejected("Durable entry order ID is missing; realized P&L cannot be reconciled.")
            entry_trades = await self.client.get_user_trades(symbol=symbol, order_id=entry_order_id)
            close_trades = await self.client.get_user_trades(symbol=symbol, order_id=close_order_id)
            if not entry_trades or not close_trades:
                raise OrderRejected("Exchange trade history is incomplete; realized P&L cannot be finalized.")
            net_pnl = Decimal("0")
            for trade in [*entry_trades, *close_trades]:
                realized = self._decimal(trade.get("realizedPnl", 0), "realized P&L")
                commission = self._decimal(trade.get("commission", 0), "trade commission")
                net_pnl += realized - commission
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
            manual_execution = str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO"
            if not manual_execution:
                try:
                    self.risk_ledger.set_kill_switch(True, f"DEMO_POSITION_CLOSE_RECONCILIATION_FAILED:{idempotency_key}")
                except Exception:
                    pass
            if isinstance(exc, OrderRejected):
                raise
            if manual_execution:
                raise OrderRejected("Manual Demo position close outcome is uncertain; this order remains isolated for order-specific reconciliation.") from exc
            raise OrderRejected("Autonomous Demo position close outcome is uncertain; durable kill switch activated for reconciliation.") from exc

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
        """Reconcile one flat one-way symbol across all durable same-direction entry lots."""
        symbol = str(row.get("symbol", "")).upper()
        ts = int(now_ms if now_ms is not None else time.time() * 1000)
        recovery_reader = getattr(self.risk_ledger, "get_exit_recovery_positions", None)
        candidate_rows = recovery_reader() if callable(recovery_reader) else []
        # The recovery reader intentionally omits fully allocated OPEN lots.
        # They still need their terminal protections verified and their status
        # transitioned to CLOSED after Binance confirms the symbol is flat.
        open_reader = getattr(self.risk_ledger, "get_open_positions", None)
        if callable(open_reader):
            known = {str(item.get("idempotency_key") or "") for item in candidate_rows}
            for item in open_reader():
                key = str(item.get("idempotency_key") or "")
                if (key and key not in known
                        and str(item.get("symbol") or "").upper() == symbol
                        and str(item.get("status") or "").upper() in {"OPEN", "PARTIAL"}):
                    candidate_rows.append(item)
                    known.add(key)
        active_rows = [
            item for item in candidate_rows
            if str(item.get("symbol") or "").upper() == symbol
            and str(item.get("status") or "").upper() in {"OPEN", "PARTIAL", "CLOSED"}
            and self._decimal(item.get("filled_quantity", 0), "durable filled quantity") > 0
        ]
        if not active_rows:
            current = self.risk_ledger.get_reservation(str(row["idempotency_key"]))
            if current and current.get("status") == "CLOSED" and self._decimal(current.get("remaining_quantity", 0), "closed remaining quantity") <= Decimal("1e-10"):
                return {"status": "CLOSED", "symbol": symbol, "idempotent_replay": True}
            raise OrderRejected("No active durable lots remain for external-close reconciliation.")
        sides = {str(item.get("side") or "").upper() for item in active_rows}
        if len(sides) != 1 or not sides.issubset({"BUY", "SELL"}):
            raise OrderRejected("Mixed or invalid entry directions make one-way flat-close attribution ambiguous.")
        entry_side = next(iter(sides))
        position_side = "LONG" if entry_side == "BUY" else "SHORT"
        oldest_created = min(int(item.get("created_ms") or 0) for item in active_rows)
        if oldest_created <= 0 or oldest_created < ts - 7 * 24 * 60 * 60 * 1000:
            raise OrderRejected("External-close trade history is outside Binance's verifiable seven-day window.")
        for item in active_rows:
            if not item.get("exchange_order_id"):
                raise OrderRejected("A same-symbol entry lot is missing its authoritative Binance order ID.")

        amount = await self._symbol_position_amount_or_flat(symbol)
        aggregate_remaining = sum((
            self._decimal(item.get("remaining_quantity", item.get("filled_quantity", 0)), "durable remaining quantity")
            for item in active_rows
        ), Decimal("0"))
        tolerance = max(Decimal("1e-10"), aggregate_remaining * Decimal("1e-8"))
        if abs(amount) > tolerance:
            raise OrderRejected("External-close reconciliation requires Binance to confirm a flat aggregate position.")
        open_orders = await self.client.get_open_orders(symbol=symbol)
        if open_orders:
            raise OrderRejected("External-close reconciliation found outstanding symbol orders; protection/order state must be resolved first.")

        trades = await self.client.get_user_trades(
            symbol=symbol, start_time_ms=max(0, oldest_created - 1000), end_time_ms=ts, limit=1000
        )
        if not isinstance(trades, list) or len(trades) >= 1000:
            raise OrderRejected("Trade-history window is missing, malformed, or truncated; external close cannot be proven.")
        if not trades:
            raise OrderRejected("Binance returned no trade evidence for the persisted position.")

        def trade_side(item):
            buyer = item.get("buyer")
            if buyer is True or str(buyer).lower() == "true":
                return "BUY"
            if buyer is False or str(buyer).lower() == "false":
                return "SELL"
            raise OrderRejected("Trade history contains an invalid buyer-side field.")

        entry_order_ids = {str(item["exchange_order_id"]) for item in active_rows}
        for item in active_rows:
            order_id = str(item["exchange_order_id"])
            entry_trades = [trade for trade in trades if str(trade.get("orderId")) == order_id]
            if not entry_trades or any(trade_side(trade) != entry_side for trade in entry_trades):
                raise OrderRejected("Original entry fills are missing or directionally inconsistent in Binance history.")
            entry_qty = sum((self._decimal(trade.get("qty"), "entry trade quantity") for trade in entry_trades), Decimal("0"))
            expected_entry_qty = self._decimal(item.get("filled_quantity", 0), "durable filled quantity")
            if abs(entry_qty - expected_entry_qty) > max(Decimal("1e-10"), expected_entry_qty * Decimal("1e-8")):
                raise OrderRejected("Binance entry trade quantity does not match its durable reservation quantity.")

        # Replay the complete exchange chronology as one-way net exposure.
        # An unreserved same-direction order is safely ignorable only when the
        # durable lots have already returned the symbol to flat, the external
        # order starts from flat, and later opposite-side fills close that
        # external segment exactly before any other entry begins. Its fills are
        # deliberately excluded from durable-lot exit allocation.
        ordered_trades = sorted(
            trades,
            key=lambda item: (int(item.get("time") or 0), str(item.get("id") or "")),
        )
        net_quantity = Decimal("0")
        segment_kind = None
        segment_order_id = None
        durable_exit_trades = []
        isolated_external_orders = set()
        isolated_external_trade_ids = set()
        for trade in ordered_trades:
            order_id = str(trade.get("orderId") or "")
            trade_id = str(trade.get("id") or "")
            if not order_id or not trade_id:
                raise OrderRejected("Binance trade history omitted a stable order/trade ID.")
            side = trade_side(trade)
            qty = self._decimal(trade.get("qty"), "chronology trade quantity")
            trade_time = self._decimal(trade.get("time"), "chronology trade timestamp")
            trade_position_side = str(trade.get("positionSide") or "BOTH").upper()
            if qty <= 0 or trade_time <= 0 or trade_position_side not in {"BOTH", position_side}:
                raise OrderRejected("Binance trade chronology contains invalid quantity, timestamp, or position side.")
            if order_id in entry_order_ids:
                if side != entry_side or segment_kind == "external":
                    raise OrderRejected("Durable entry order overlaps an isolated external round trip.")
                if segment_kind is None:
                    segment_kind = "durable"
                    segment_order_id = None
                net_quantity += qty
                continue
            if side == entry_side:
                if net_quantity == 0:
                    segment_kind = "external"
                    segment_order_id = order_id
                    isolated_external_orders.add(order_id)
                elif segment_kind == "external" and order_id == segment_order_id:
                    pass
                else:
                    raise OrderRejected(
                        "Unattributed same-direction Binance entry "
                        f"order_id={order_id} overlaps an existing one-way position; "
                        "safe lot ownership cannot be proven."
                    )
                isolated_external_orders.add(order_id)
                isolated_external_trade_ids.add(trade_id)
                net_quantity += qty
                continue
            # Opposite-side fill reduces whichever isolated chronology segment
            # is currently open. It is assigned to durable lots only in a
            # durable segment; external round trips never enter their allocator.
            if net_quantity <= 0 or qty > net_quantity + max(Decimal("1e-10"), net_quantity * Decimal("1e-8")):
                raise OrderRejected("Binance opposite-side fill over-closes the chronological one-way position.")
            if segment_kind == "external":
                isolated_external_trade_ids.add(trade_id)
            else:
                durable_exit_trades.append(trade)
            net_quantity -= qty
            if abs(net_quantity) <= Decimal("1e-10"):
                net_quantity = Decimal("0")
                segment_kind = None
                segment_order_id = None
        if net_quantity != 0 or segment_kind is not None:
            if segment_kind == "external":
                raise OrderRejected(
                    "Unattributed same-direction Binance entry remains unmatched; "
                    f"order_id={segment_order_id}."
                )
            raise OrderRejected(
                "Closing trade quantity does not exactly offset aggregate durable entry quantity "
                "from complete exchange history."
            )
        exit_trades = durable_exit_trades
        if not exit_trades:
            raise OrderRejected("Closing trade evidence for the durable reservation is missing.")
        for order_id in sorted(isolated_external_orders):
            logger.warning(
                "Isolated fully closed external Binance round trip: symbol=%s order_id=%s trade_ids=%s",
                symbol, order_id, sorted(isolated_external_trade_ids),
            )
        exit_qty = sum((self._decimal(trade.get("qty"), "closing trade quantity") for trade in exit_trades), Decimal("0"))
        aggregate_filled = sum((
            self._decimal(item.get("filled_quantity", 0), "durable filled quantity")
            for item in active_rows
        ), Decimal("0"))
        full_close_tolerance = max(Decimal("1e-10"), aggregate_filled * Decimal("1e-8"))
        if abs(exit_qty - aggregate_filled) > full_close_tolerance:
            raise OrderRejected("Closing trade quantity does not exactly offset aggregate durable entry quantity from complete exchange history.")

        # Record all exchange exits first. The allocator applies FIFO across every
        # same-direction OPEN/PARTIAL lot and rebases each lot atomically.
        persisted_exits = []
        for trade in sorted(exit_trades, key=lambda item: (int(item.get("time") or 0), str(item.get("id") or ""))):
            if trade.get("id") is None or trade.get("orderId") is None:
                raise OrderRejected("Binance closing trade omitted its stable trade/order ID.")
            trade_position_side = str(trade.get("positionSide") or "BOTH").upper()
            if trade_position_side not in {"BOTH", position_side}:
                raise OrderRejected("Closing trade positionSide does not match the durable entry direction.")
            qty = self._decimal(trade.get("qty"), "closing trade quantity")
            price = self._decimal(trade.get("price"), "closing trade price")
            trade_time = self._decimal(trade.get("time"), "closing trade timestamp")
            realized = self._decimal(trade.get("realizedPnl", 0), "closing realized P&L")
            commission = self._decimal(trade.get("commission", 0), "closing trade commission")
            if qty <= 0 or price <= 0 or trade_time <= 0 or commission < 0:
                raise OrderRejected("Binance closing trade contains invalid economics.")
            persisted_exits.append(self.risk_ledger.record_exit_trade(
                trade_id=str(trade["id"]), symbol=symbol, closing_side=trade_side(trade),
                quantity=float(qty), price=float(price), realized_pnl=float(realized),
                commission=float(commission), trade_time_ms=int(trade_time),
                history_complete=True, position_side=trade_position_side,
                order_id=str(trade["orderId"]), client_order_id=trade.get("clientOrderId"),
                now_ms=ts,
            ))

        # Resolve every persisted protection using the client's ordinary+Algo
        # order lookup, then close each lot only after all its protections are terminal.
        for lot in active_rows:
            key = str(lot["idempotency_key"])
            protection = self.risk_ledger.protection_status(key)
            for item in protection.get("orders", []):
                try:
                    exchange_order = await self.client.get_order(
                        symbol=symbol, client_order_id=item["client_order_id"]
                    )
                except BinanceDemoOrderNotFound as missing_order:
                    # Absence is actionable only after the caller has already
                    # proven a flat symbol, zero standard+Algo open orders, and
                    # complete exit trades exactly covering the durable lots.
                    # Also require the protection to be young enough that
                    # Binance's retention rules cannot explain a missing row.
                    created_ms = int(item.get("created_ms") or 0)
                    age_ms = ts - created_ms
                    if created_ms <= 0 or age_ms < 0 or age_ms > 3 * 24 * 60 * 60 * 1000:
                        raise OrderRejected(
                            "Protective order is absent from retained Algo history, but its age is outside "
                            "the conclusive absence window; reservation remains unresolved."
                        ) from missing_order
                    if str(item.get("status") or "").upper() not in {"PLANNED", "SUBMITTED", "UNKNOWN"}:
                        raise OrderRejected(
                            "A previously CONFIRMED protective order is absent from Binance history; "
                            "the exchange/ledger contradiction requires investigation."
                        ) from missing_order
                    self.mark_protection_failed(
                        item["protection_id"],
                        reason=(
                            "EXCHANGE_ORDER_ABSENT_AFTER_COMPLETE_ALGO_HISTORY;"
                            "SYMBOL_FLAT;NO_OPEN_STANDARD_OR_ALGO_ORDERS;"
                            "COMPLETE_EXIT_TRADE_EVIDENCE"
                        ),
                        now_ms=ts,
                    )
                    logger.warning(
                        "Protective order reconciled absent after flat-position proof: symbol=%s protection_id=%s client_order_id=%s",
                        symbol, item["protection_id"], item["client_order_id"],
                    )
                    continue
                status = str(exchange_order.get("status") or "").upper()
                exchange_id = str(exchange_order.get("orderId")) if exchange_order.get("orderId") is not None else None
                if not exchange_id or status not in {"CANCELED", "EXPIRED", "FILLED", "FINISHED", "REJECTED", "TRIGGERED"}:
                    raise OrderRejected("External-close protective order is not in an exchange-confirmed terminal state.")
                self.reconcile_protection(
                    item["protection_id"],
                    reconciliation_id=f"EXTERNAL-CLOSE:{item['protection_id']}:{status}:{exchange_id}",
                    client_order_id=item["client_order_id"], exchange_status=status,
                    exchange_order_id=exchange_id, now_ms=ts,
                )

        closed_rows = []
        for lot in active_rows:
            key = str(lot["idempotency_key"])
            allocations = [
                allocation
                for trade in exit_trades
                for allocation in self.risk_ledger.get_exit_allocations(str(trade["id"]))
                if allocation.get("idempotency_key") == key
            ]
            allocated_qty = sum((self._decimal(item.get("quantity"), "allocated exit quantity") for item in allocations), Decimal("0"))
            lot_qty = self._decimal(lot.get("filled_quantity", 0), "lot filled quantity")
            if abs(allocated_qty - lot_qty) > max(Decimal("1e-10"), lot_qty * Decimal("1e-8")):
                raise OrderRejected("FIFO exit allocations do not fully cover a reservation lot; closure is blocked.")
            entry_fees = sum((
                self._decimal(trade.get("commission", 0), "entry commission")
                for trade in trades if str(trade.get("orderId")) == str(lot["exchange_order_id"])
            ), Decimal("0"))
            lot_net_pnl = sum((
                self._decimal(item.get("realized_pnl", 0), "allocated realized P&L")
                - self._decimal(item.get("commission", 0), "allocated exit commission")
                for item in allocations
            ), Decimal("0")) - entry_fees
            if str(lot.get("status") or "").upper() == "CLOSED":
                refreshed = self.risk_ledger.get_reservation(key)
                if not refreshed or self._decimal(refreshed.get("remaining_quantity", 0), "recovered closed quantity") > max(Decimal("1e-10"), lot_qty * Decimal("1e-8")):
                    raise OrderRejected("Previously closed reservation retains residual quantity after FIFO recovery.")
                closed_rows.append({"idempotency_key": key, "status": "CLOSED", "recovered": True})
            else:
                closed_rows.append(self.close_position_confirmed(key, net_pnl=float(lot_net_pnl), now_ms=ts, require_exit_allocations=True))

        return {
            "status": "CLOSED", "symbol": symbol, "exchange_position_flat": True,
            "exit_trade_count": len(persisted_exits), "exit_allocations": persisted_exits,
            "closed_reservations": closed_rows, "source": "BINANCE_DEMO_TRADE_HISTORY",
        }

    async def reconcile_persisted_state(self) -> dict:
        """Run account-wide reconciliation only when no protected entry is in flight."""
        async with self._reconciliation_lock:
            async with self._lifecycle_condition:
                self._reconciliation_waiters += 1
                try:
                    while self._active_lifecycles or self._reconciliation_active:
                        await self._lifecycle_condition.wait()
                    self._reconciliation_active = True
                finally:
                    self._reconciliation_waiters = max(0, self._reconciliation_waiters - 1)
                    self._lifecycle_condition.notify_all()
            try:
                return await self._reconcile_persisted_state_locked()
            finally:
                async with self._lifecycle_condition:
                    self._reconciliation_active = False
                    self._lifecycle_condition.notify_all()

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
        # Closed reservations with positive residual quantity are not ordinary
        # active positions, but they still require authoritative exit-history
        # recovery. Include them explicitly so restart does not silently skip
        # the exact failure mode this lifecycle must repair.
        recovery_reader = getattr(self.risk_ledger, "get_exit_recovery_positions", None)
        if callable(recovery_reader):
            known_keys = {str(item.get("idempotency_key")) for item in reservations}
            for item in recovery_reader():
                key = str(item.get("idempotency_key") or "")
                if key and key not in known_keys and str(item.get("status") or "").upper() == "CLOSED":
                    reservations.append(item)
                    known_keys.add(key)
        # Manual Demo reservations are part of the same durable exchange
        # lifecycle: reconcile them on startup and on every private-stream
        # wake-up. Keep their failures separately classified so a manual-only
        # discrepancy does not trip the autonomous engine's global halt.
        manual_active = [
            row for row in reservations
            if str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO"
        ]
        autonomous_reservation_rows = [
            row for row in reservations
            if str(row.get("execution_mode") or "AUTONOMOUS_DEMO").upper() != "MANUAL_DEMO"
        ]
        if not getattr(self.client, "api_key", None) or not getattr(self.client, "api_secret", None):
            # Manual-only reservations remain isolated: missing credentials make
            # those individual orders unresolved, but must not trip the global
            # autonomous kill switch. Keep the global halt for autonomous state
            # or an account with no manual-only attribution.
            if not manual_active or autonomous_reservation_rows:
                try:
                    self.risk_ledger.set_kill_switch(True, "RESTART_RECONCILIATION_CREDENTIALS_UNAVAILABLE")
                except Exception:
                    pass
            diagnostic = {"attempted": False, "complete": False, "failures": ["BINANCE_DEMO_CREDENTIALS_UNAVAILABLE"], "autonomous_failures": [], "historical_breach_read_error": None, "historical_resolution_read_error": None, "account_state_mismatches": []}
            logger.warning("Binance Demo REST reconciliation result: %s", diagnostic)
            return {"attempted": False, "complete": False, "reconciled": 0, "failures": diagnostic["failures"], "kill_switch_cleared": False}
        try:
            account_positions = await self.client.get_position_risk()
            account_open_orders = await self.client.get_all_open_orders()
        except Exception as exc:
            # A manual-only recovery failure is scoped to its own reservation.
            # Autonomous state (or unattributed account state) still fails closed.
            if not manual_active or autonomous_reservations:
                try:
                    self.risk_ledger.set_kill_switch(True, "RESTART_RECONCILIATION_ACCOUNT_SNAPSHOT_FAILED")
                except Exception:
                    pass
            diagnostic = {"attempted": True, "complete": False, "failures": [f"ACCOUNT_SNAPSHOT_FAILED:{type(exc).__name__}"], "autonomous_failures": [], "historical_breach_read_error": None, "historical_resolution_read_error": None, "account_state_mismatches": []}
            logger.warning("Binance Demo REST reconciliation result: %s", diagnostic)
            return {"attempted": True, "complete": False, "reconciled": 0, "failures": diagnostic["failures"], "kill_switch_cleared": False}

        if not reservations:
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
                orphan_failure = {
                    "reason": "ORPHANED_EXCHANGE_STATE_WITHOUT_DURABLE_RESERVATION",
                    "position_symbols": [str(row.get("symbol")) for row in orphan_positions],
                    "open_order_count": len(account_open_orders),
                }
                logger.warning(
                    "Binance Demo REST reconciliation result: %s",
                    {"attempted": True, "complete": False, "failures": [orphan_failure],
                     "autonomous_failures": [], "historical_breach_read_error": None,
                     "historical_resolution_read_error": None,
                     "account_state_mismatches": [orphan_failure]},
                )
                return {
                    "attempted": True, "complete": False, "reconciled": 0,
                    "failures": [orphan_failure], "kill_switch_cleared": False,
                    "mode": "BINANCE_FUTURES_DEMO_ONLY",
                }
            # Do not return early: historical CLOSED reservations with breach
            # markers must still be audited when there are no active reservations.

        # Recover any exit trades missed while the process was offline before
        # comparing the durable ledger with the exchange's current net position.
        # The REST history, not private-stream event payloads, is authoritative.
        open_rows_by_symbol = {}
        for candidate in reservations:
            if str(candidate.get("status") or "").upper() == "OPEN":
                open_rows_by_symbol.setdefault(str(candidate.get("symbol") or "").upper(), []).append(candidate)
        exit_history_failures = {}
        for sym in sorted(open_rows_by_symbol):
            try:
                await self.process_exit_trade_event({
                    "e": "ORDER_TRADE_UPDATE", "o": {"s": sym, "i": "RESTART-RECOVERY"}
                })
            except Exception as exc:
                exit_history_failures[sym] = f"EXIT_HISTORY_RECOVERY_FAILED:{type(exc).__name__}"

        # Refresh reservation snapshots because the atomic allocator may have
        # rebased remaining quantities while replaying missed exchange trades.
        reservations = [
            self.risk_ledger.get_reservation(item["idempotency_key"]) or item
            for item in reservations
        ]
        open_rows_by_symbol = {}
        for candidate in reservations:
            if str(candidate.get("status") or "").upper() == "OPEN":
                open_rows_by_symbol.setdefault(str(candidate.get("symbol") or "").upper(), []).append(candidate)

        # Binance one-way mode exposes one net position per symbol, while the
        # durable ledger can contain several independent same-direction entries.
        # Use exit-adjusted remaining quantities, never immutable original fills.
        expected_net_by_symbol = {}
        for sym, symbol_rows in open_rows_by_symbol.items():
            sides = {str(item.get("side") or "").upper() for item in symbol_rows}
            if len(sides) != 1 or not sides.issubset({"BUY", "SELL"}):
                expected_net_by_symbol[sym] = None
                continue
            signed_qty = sum(
                (self._decimal(item.get("remaining_quantity", item.get("filled_quantity", 0)), "durable same-symbol remaining quantity")
                 * (Decimal("1") if str(item.get("side")).upper() == "BUY" else Decimal("-1"))
                 for item in symbol_rows),
                Decimal("0"),
            )
            expected_net_by_symbol[sym] = signed_qty

        failures = [
            {"symbol": sym, "reason": reason}
            for sym, reason in exit_history_failures.items()
        ]
        manual_failures = []
        autonomous_failures = []
        reconciled = 0
        manual_reconciled = 0
        autonomous_reconciled = 0
        for original in reservations:
            key = original["idempotency_key"]
            symbol = original["symbol"]
            client_id = original["client_order_id"]
            try:
                row = self.risk_ledger.get_reservation(key)
                if row is None:
                    raise OrderRejected("Persisted reservation disappeared during reconciliation.")
                if str(row.get("status") or "").upper() == "CLOSED" and self._decimal(row.get("remaining_quantity", 0), "closed remaining quantity") > max(Decimal("1e-10"), self._decimal(row.get("filled_quantity", 0), "closed filled quantity") * Decimal("1e-8")):
                    recovery = await self._reconcile_external_flattened_position(row)
                    refreshed = self.risk_ledger.get_reservation(key)
                    if not refreshed or self._decimal(refreshed.get("remaining_quantity", 0), "recovered remaining quantity") > max(Decimal("1e-10"), self._decimal(refreshed.get("filled_quantity", 0), "recovered filled quantity") * Decimal("1e-8")):
                        raise OrderRejected("Closed reservation still has unallocated exchange exposure after recovery.")
                    reconciled += 1
                    if str(original.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO":
                        manual_reconciled += 1
                    else:
                        autonomous_reconciled += 1
                    continue
                # Exit-history recovery above may already have closed this row
                # after proving the flat exchange position, complete trade
                # chronology, and terminal protection state. Do not then query
                # its original entry order and compare that entry fill against
                # the now-closed reservation as though it were still active.
                if str(row.get("status") or "").upper() == "CLOSED":
                    remaining = self._decimal(
                        row.get("remaining_quantity", 0),
                        "closed remaining quantity",
                    )
                    filled = self._decimal(
                        row.get("filled_quantity", 0),
                        "closed filled quantity",
                    )
                    tolerance = max(Decimal("1e-10"), filled * Decimal("1e-8"))
                    if remaining > tolerance:
                        raise OrderRejected(
                            "Closed reservation retains residual quantity after exit-history recovery."
                        )
                    reconciled += 1
                    if str(original.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO":
                        manual_reconciled += 1
                    else:
                        autonomous_reconciled += 1
                    continue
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
                            if str(original.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO":
                                manual_reconciled += 1
                            else:
                                autonomous_reconciled += 1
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
                    amount = self._decimal(await self._symbol_position_amount_or_flat(symbol), "Binance net position amount")
                    expected = expected_net_by_symbol.get(str(symbol).upper())
                    if expected is None:
                        raise OrderRejected("MULTIPLE_OPEN_RESERVATIONS_HAVE_CONFLICTING_DIRECTIONS_ON_ONE_WAY_SYMBOL.")
                    tolerance = max(Decimal("1e-10"), abs(expected) * Decimal("1e-8"))
                    row_remaining = self._decimal(
                        row.get("remaining_quantity", row.get("filled_quantity", 0)),
                        "durable remaining quantity",
                    )
                    if abs(amount) <= tolerance and abs(expected) <= tolerance and row_remaining <= tolerance:
                        # Exit fills may already be fully allocated while the
                        # reservation remains OPEN. Verify terminal protections
                        # and close the FIFO lots from complete exchange history.
                        await self._reconcile_external_flattened_position(row)
                        refreshed = self.risk_ledger.get_reservation(key)
                        if not refreshed or refreshed.get("status") != "CLOSED" or self._decimal(refreshed.get("remaining_quantity", 0), "closed remaining quantity") > tolerance:
                            raise OrderRejected("Fully allocated flat reservation did not pass the strict close transition.")
                        reconciled += 1
                        if str(original.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO":
                            manual_reconciled += 1
                        else:
                            autonomous_reconciled += 1
                        continue
                    if abs(amount - expected) > tolerance:
                        if abs(amount) <= tolerance:
                            same_symbol_rows = open_rows_by_symbol.get(str(symbol).upper(), [])
                            if not same_symbol_rows:
                                raise OrderRejected("Flat exchange position has no matching durable reservation lots.")
                            external_close = await self._reconcile_external_flattened_position(row)
                            remaining_rows = [
                                self.risk_ledger.get_reservation(item["idempotency_key"])
                                for item in same_symbol_rows
                            ]
                            if any(not item or item.get("status") != "CLOSED"
                                   or self._decimal(item.get("remaining_quantity", 0), "closed remaining quantity") > tolerance
                                   for item in remaining_rows):
                                raise OrderRejected("Aggregate external-close evidence did not close every FIFO-allocated reservation lot.")
                            reconciled += 1
                            continue
                        if (amount * expected > 0 and abs(amount) < abs(expected) - tolerance):
                            raise OrderRejected(
                                "PARTIAL_EXIT_DETECTED; Binance net quantity is below the aggregate durable same-direction quantity. "
                                "Keep every affected reservation OPEN until exit fills can be attributed by exact exchange order/Algo IDs."
                            )
                        raise OrderRejected("AGGREGATE_SYMBOL_POSITION_DOES_NOT_MATCH_DURABLE_RESERVATIONS.")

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
                if str(original.get("execution_mode") or "AUTONOMOUS_DEMO").upper() == "MANUAL_DEMO":
                    manual_reconciled += 1
                else:
                    autonomous_reconciled += 1
            except Exception as exc:
                failure = {
                    "idempotency_key": key, "symbol": symbol,
                    "execution_mode": str(original.get("execution_mode") or "AUTONOMOUS_DEMO").upper(),
                    "reason": str(exc)[:240],
                }
                failures.append(failure)
                if failure["execution_mode"] == "MANUAL_DEMO":
                    manual_failures.append(failure)
                else:
                    autonomous_failures.append(failure)
                    try:
                        self.risk_ledger.set_kill_switch(True, f"RESTART_RECONCILIATION_FAILED:{key}")
                    except Exception:
                        pass

        # Account-wide reconciliation detects orphaned positions and open
        # orders that have no durable reservation/protection record.
        try:
            if manual_active:
                # Each Manual Demo reservation has already been checked against
                # its own authoritative order, position and protection records.
                # Account-wide open-order aggregation is not reservation-scoped
                # and can contain operator-managed orders; do not misclassify
                # those as autonomous orphans.
                account_wide_audit_skipped_for_manual_scope = True
            else:
                account_wide_audit_skipped_for_manual_scope = False
            if not manual_active:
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
        autonomous_reservations = len(reservations) - len(manual_active)
        autonomous_state_complete = (
            not autonomous_failures
            and autonomous_reconciled == autonomous_reservations
        )
        manual_state_complete = (
            not manual_failures
            and manual_reconciled == len(manual_active)
        )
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
                        "execution_mode": str(breach.get("execution_mode") or "AUTONOMOUS_DEMO").upper(),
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
                        item["protective_order_audit"] = "CANDIDATES_FOUND" if stop_candidates and take_candidates else "MISSING_OR_UNVERIFIED"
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
        autonomous_unresolved_historical_breaches = [
            item for item in unresolved_historical_breaches
            if str(item.get("execution_mode") or "AUTONOMOUS_DEMO").upper() != "MANUAL_DEMO"
        ]
        historical_breach_audit_complete = (
            historical_breach_read_error is None
            and historical_resolution_read_error is None
            and len(unresolved_historical_breaches) == 0
        )
        autonomous_historical_breach_audit_complete = (
            historical_breach_read_error is None
            and historical_resolution_read_error is None
            and len(autonomous_unresolved_historical_breaches) == 0
        )
        complete = active_state_complete and historical_breach_audit_complete
        # Clear only the two reconciliation-generated latches, and only after
        # a subsequent full account-wide pass. A pass containing manual active
        # reservations skips the account-wide order-set comparison, so it can
        # never clear the global latch. Operator/risk/incident halts are never
        # cleared by this automatic recovery path.
        kill_switch_cleared = False
        if (
            not manual_active
            and active_state_complete
            and autonomous_state_complete
            and autonomous_historical_breach_audit_complete
            and not autonomous_failures
        ):
            try:
                switch_reader = getattr(self.risk_ledger, "kill_switch_status", None)
                switch_state = switch_reader() if callable(switch_reader) else {}
                if (
                    switch_state.get("active")
                    and switch_state.get("reason") in {
                        "USER_STREAM_RECONCILIATION_INCOMPLETE",
                        "RESTART_RECONCILIATION_INCOMPLETE",
                    }
                ):
                    self.risk_ledger.set_kill_switch(
                        False, "AUTOMATIC_CLEAR_AFTER_VERIFIED_ACCOUNT_RECONCILIATION"
                    )
                    kill_switch_cleared = True
            except Exception:
                # Failure to read or clear the persistent latch is fail-closed.
                kill_switch_cleared = False
        # Manual historical incidents remain visible and keep the overall audit
        # incomplete, but only unresolved autonomous incidents can assert the
        # autonomous persistent global kill switch.
        if autonomous_failures or not autonomous_historical_breach_audit_complete:
            try:
                self.risk_ledger.set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
                kill_switch_cleared = False
            except Exception:
                pass
        result = {
            "attempted": True,
            "complete": complete,
            "active_state_complete": active_state_complete,
            "autonomous_state_complete": autonomous_state_complete,
            "manual_state_complete": manual_state_complete,
            "active_positions_or_reservations": len(reservations),
            "reconciled": reconciled,
            "reservation_count": len(reservations),
            "manual_reservation_count": len(manual_active),
            "manual_reconciled": manual_reconciled,
            "autonomous_reservation_count": autonomous_reservations,
            "autonomous_reconciled": autonomous_reconciled,
            "manual_failures": manual_failures,
            "autonomous_failures": autonomous_failures,
            "account_wide_audit_skipped_for_manual_scope": bool(manual_active),
            "historical_breach_audit_complete": historical_breach_audit_complete,
            "autonomous_historical_breach_audit_complete": autonomous_historical_breach_audit_complete,
            "historical_breach_count": len(historical_breaches),
            "unresolved_historical_breach_count": len(unresolved_historical_breaches),
            "unresolved_autonomous_historical_breach_count": len(autonomous_unresolved_historical_breaches),
            "historical_breaches": historical_breaches,
            "historical_breach_read_error": historical_breach_read_error,
            "historical_resolution_read_error": historical_resolution_read_error,
            "failures": failures,
            "kill_switch_cleared": kill_switch_cleared,
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
        }
        # Emit only bounded, non-secret reconciliation evidence. Keep account
        # mismatches explicit so operators can distinguish position/order drift
        # from historical-read failures without logging credentials or payloads.
        account_state_mismatches = [
            item for item in failures
            if isinstance(item, dict) and (
                str(item.get("reason", "")).startswith("ACCOUNT_")
                or item.get("reason") == "INVALID_ACCOUNT_POSITION_AMOUNT"
            )
        ]
        logger.info(
            "Binance Demo REST reconciliation result: %s",
            {
                "complete": result["complete"],
                "active_state_complete": result["active_state_complete"],
                "failures": result["failures"],
                "autonomous_failures": result["autonomous_failures"],
                "historical_breach_read_error": result["historical_breach_read_error"],
                "historical_resolution_read_error": result["historical_resolution_read_error"],
                "account_state_mismatches": account_state_mismatches,
            },
        )
        return result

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
