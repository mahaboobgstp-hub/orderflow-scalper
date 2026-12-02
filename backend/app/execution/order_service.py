
import sqlite3
from decimal import Decimal, InvalidOperation

from app.execution.binance_demo_client import BinanceDemoClient
from app.execution.risk_ledger import RiskLimits, ReservationRejected, SQLiteRiskLedger


class OrderRejected(ValueError):
    pass


class DemoOrderService:
    def __init__(self, *, client=None, risk_ledger=None):
        self.client = client or BinanceDemoClient()
        self.risk_ledger = risk_ledger or SQLiteRiskLedger()

    def reserve_entry_risk(self, *, idempotency_key: str, client_order_id: str, symbol: str, side: str, quantity: float, entry_price: float, stop_loss_price: float, leverage: float, equity: float, fee_rate: float = 0.0004, limits: RiskLimits = RiskLimits(), now_ms: int | None = None) -> dict:
        """Atomic service-level reservation; this does not submit an exchange order."""
        try:
            return self.risk_ledger.reserve_entry(
                idempotency_key=idempotency_key,
                client_order_id=client_order_id,
                symbol=symbol,
                side=side,
                quantity=quantity,
                entry_price=entry_price,
                stop_loss_price=stop_loss_price,
                leverage=leverage,
                equity=equity,
                fee_rate=fee_rate,
                limits=limits,
                now_ms=now_ms,
            )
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

    def _risk_action(self, method_name: str, *args, **kwargs):
        try:
            return getattr(self.risk_ledger, method_name)(*args, **kwargs)
        except ReservationRejected as exc:
            raise OrderRejected(str(exc)) from exc
        except sqlite3.Error as exc:
            raise OrderRejected("Risk ledger unavailable; fail closed. No order may be submitted.") from exc

    def mark_entry_submitted(self, idempotency_key: str, exchange_order_id: str, now_ms: int | None = None) -> dict:
        return self._risk_action("mark_submitted", idempotency_key, exchange_order_id, now_ms=now_ms)

    def mark_entry_unknown(self, idempotency_key: str, now_ms: int | None = None) -> dict:
        return self._risk_action("mark_unknown", idempotency_key, now_ms=now_ms)

    def record_entry_fill(self, idempotency_key: str, *, fill_id: str, quantity: float, notional: float, order_id: str | None = None, now_ms: int | None = None) -> dict:
        return self._risk_action("record_fill", idempotency_key, fill_id=fill_id, quantity=quantity, notional=notional, order_id=order_id, now_ms=now_ms)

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

    def confirm_protection(self, protection_id: str, *, exchange_order_id: str, exchange_status: str, now_ms: int | None = None) -> dict:
        return self._risk_action("confirm_protection", protection_id, exchange_order_id=exchange_order_id, exchange_status=exchange_status, now_ms=now_ms)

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

    async def place_market_order(self, *, symbol: str, side: str, quantity: float) -> dict:
        # Intentionally fail closed. Order submission stays disabled until the
        # full risk reservation, fill, protective-order, and reconciliation
        # lifecycle is integrated and certified.
        raise OrderRejected("Demo execution is safety-locked pending verified risk and protective-order integration (Stage 6.7).")
