"""Fail-closed startup, recovery and reconciliation for the isolated Live runtime."""
from __future__ import annotations

import logging
import re
import time
from decimal import Decimal
from typing import Any

from app.execution.risk_ledger import RiskLimits

logger = logging.getLogger(__name__)


async def rebuild_empty_live_ledger_from_exchange(order_service: Any) -> dict[str, Any]:
    """Rebuild current open Live positions only when the local ledger is truly empty.

    Recovery is deliberately narrow: each current one-way position must map to
    exactly one entry order in the final uninterrupted position segment and to
    exactly one active exchange SL and TP Algo order. The complete recent trade
    history is replayed so partial exits and their fees are restored FIFO.
    Ambiguous, truncated, multi-entry or unprotected state is never guessed.
    The Live kill switch remains latched after a successful import for operator
    review; this function never authorizes new orders.
    """
    client = getattr(order_service, "client", None)
    ledger = getattr(order_service, "risk_ledger", None)
    if str(getattr(client, "environment", "")).lower() != "live" or ledger is None:
        return {"status": "NOT_APPLICABLE", "complete": True, "rebuilt": 0}
    try:
        with ledger._connection() as conn:
            count = int(conn.execute("SELECT COUNT(*) FROM risk_reservations").fetchone()[0])
        if count:
            return {"status": "SKIPPED_NONEMPTY_LEDGER", "complete": True, "rebuilt": 0}
        positions = await client.get_position_risk()
        algo_orders = await client.get_open_algo_orders()
        standard_orders = await client.get_all_open_orders()
        active_positions = []
        for row in positions:
            amount = Decimal(str(row.get("positionAmt") or "0"))
            if amount != 0:
                active_positions.append((row, amount))
        if not active_positions and not algo_orders and not standard_orders:
            return {"status": "EMPTY_ACCOUNT_NO_REBUILD_REQUIRED", "complete": True, "rebuilt": 0}
        if not active_positions:
            raise RuntimeError("ORPHANED_OPEN_ORDERS_WITHOUT_OPEN_POSITION")
        if standard_orders:
            raise RuntimeError("UNRESOLVED_STANDARD_OPEN_ORDERS_DURING_LEDGER_REBUILD")
        active_symbols = {str(row.get("symbol") or "").upper() for row, _ in active_positions}
        if any(str(item.get("symbol") or "").upper() not in active_symbols for item in algo_orders):
            raise RuntimeError("ORPHANED_ALGO_ORDERS_OUTSIDE_ACTIVE_POSITION_SET")
        position_mode = await client.get_position_mode()
        if bool(position_mode.get("dualSidePosition")):
            raise RuntimeError("HEDGE_MODE_UNSUPPORTED_FOR_AUTOMATIC_LEDGER_REBUILD")
        account = await client.get_account()
        equity = float(account.get("totalWalletBalance") or account.get("totalMarginBalance") or 0)
        if equity <= 0:
            raise RuntimeError("LIVE_ACCOUNT_EQUITY_UNAVAILABLE_FOR_LEDGER_REBUILD")

        rebuilt = []
        now_ms = int(time.time() * 1000)
        limits = RiskLimits(
            max_daily_loss_pct=100.0,
            max_total_exposure_pct=500.0,
            max_position_notional_pct=100.0,
            max_total_open_risk_pct=100.0,
            max_trades_per_day=10000,
            max_open_positions=100,
            same_symbol_cooldown_seconds=0,
            max_consecutive_losses=100,
            max_leverage=20.0,
            max_risk_per_trade_pct=100.0,
            enforce_single_position_notional=False,
            enforce_total_exposure=False,
        )
        for position, signed_amount in active_positions:
            symbol = str(position.get("symbol") or "").upper()
            if not symbol:
                raise RuntimeError("LIVE_POSITION_SYMBOL_MISSING")
            if str(position.get("positionSide") or "BOTH").upper() != "BOTH":
                raise RuntimeError(f"LIVE_POSITION_HEDGE_SIDE_UNSUPPORTED:{symbol}")
            side = "BUY" if signed_amount > 0 else "SELL"
            exit_side = "SELL" if side == "BUY" else "BUY"
            expected_position_side = "LONG" if side == "BUY" else "SHORT"
            start_ms = now_ms - (7 * 24 * 60 * 60 * 1000 - 60000)
            trades = await client.get_user_trades(
                symbol=symbol, start_time_ms=start_ms, end_time_ms=now_ms, limit=1000
            )
            if not isinstance(trades, list) or not trades or len(trades) >= 1000:
                raise RuntimeError(f"LIVE_TRADE_HISTORY_MISSING_OR_TRUNCATED:{symbol}")
            ordered = sorted(trades, key=lambda item: (int(item.get("time") or 0), str(item.get("id") or "")))
            net = Decimal("0")
            segment_entries = []
            segment_exits = []
            for trade in ordered:
                if trade.get("id") is None or trade.get("orderId") is None:
                    raise RuntimeError(f"LIVE_TRADE_IDENTITY_INCOMPLETE:{symbol}")
                quantity = Decimal(str(trade.get("qty") or "0"))
                price = Decimal(str(trade.get("price") or "0"))
                buyer = trade.get("buyer")
                trade_side = "BUY" if buyer is True or str(buyer).lower() == "true" else "SELL" if buyer is False or str(buyer).lower() == "false" else ""
                if quantity <= 0 or price <= 0 or not trade_side:
                    raise RuntimeError(f"LIVE_TRADE_ROW_INVALID:{symbol}")
                if str(trade.get("commissionAsset") or "USDT").upper() != "USDT":
                    raise RuntimeError(f"LIVE_NON_USDT_COMMISSION_REQUIRES_HISTORICAL_FX:{symbol}")
                signed = quantity if trade_side == "BUY" else -quantity
                if net == 0:
                    segment_entries = [trade]
                    segment_exits = []
                    net = signed
                    continue
                if (net > 0) == (signed > 0):
                    segment_entries.append(trade)
                    net += signed
                else:
                    if quantity > abs(net):
                        raise RuntimeError(f"LIVE_POSITION_SEGMENT_CROSSED_THROUGH_FLAT:{symbol}")
                    segment_exits.append(trade)
                    net += signed
                    if net == 0:
                        segment_entries = []
                        segment_exits = []
            tolerance = max(Decimal("1e-10"), abs(signed_amount) * Decimal("1e-8"))
            if abs(net - signed_amount) > tolerance:
                raise RuntimeError(f"LIVE_TRADE_HISTORY_NET_POSITION_MISMATCH:{symbol}")
            if not segment_entries:
                raise RuntimeError(f"LIVE_ACTIVE_POSITION_ENTRY_SEGMENT_MISSING:{symbol}")
            entry_order_ids = {str(item.get("orderId")) for item in segment_entries}
            if len(entry_order_ids) != 1:
                raise RuntimeError(f"LIVE_ACTIVE_POSITION_HAS_MULTIPLE_ENTRY_ORDERS:{symbol}")
            entry_order_id = next(iter(entry_order_ids))
            entry_quantity = sum((Decimal(str(item["qty"])) for item in segment_entries), Decimal("0"))
            entry_notional = sum((Decimal(str(item["qty"])) * Decimal(str(item["price"])) for item in segment_entries), Decimal("0"))
            if entry_quantity <= 0 or entry_notional <= 0:
                raise RuntimeError(f"LIVE_ENTRY_FILL_TOTAL_INVALID:{symbol}")
            entry_price = entry_notional / entry_quantity
            entry_commission_usdt = sum(
                (Decimal(str(item.get("commission") or "0")) for item in segment_entries
                 if str(item.get("commissionAsset") or "USDT").upper() == "USDT"),
                Decimal("0"),
            )
            recovered_fee_rate = float(entry_commission_usdt / entry_notional) if entry_commission_usdt > 0 else 0.0004
            order = await client.get_order(symbol=symbol, order_id=entry_order_id)
            client_order_id = str(order.get("clientOrderId") or order.get("origClientOrderId") or "")
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", client_order_id):
                raise RuntimeError(f"LIVE_ENTRY_CLIENT_ORDER_ID_INVALID:{symbol}")
            algo_for_symbol = [
                item for item in algo_orders
                if str(item.get("symbol") or "").upper() == symbol
                and str(item.get("status") or "").upper() in {"NEW", "ACTIVE", "WORKING"}
            ]
            stop_rows = [item for item in algo_for_symbol if str(item.get("type") or "").upper() == "STOP_MARKET" and str(item.get("side") or "").upper() == exit_side]
            take_rows = [item for item in algo_for_symbol if str(item.get("type") or "").upper() == "TAKE_PROFIT_MARKET" and str(item.get("side") or "").upper() == exit_side]
            if len(stop_rows) != 1 or len(take_rows) != 1 or len(algo_for_symbol) != 2:
                raise RuntimeError(f"LIVE_POSITION_PROTECTION_MISSING_OR_AMBIGUOUS:{symbol}")
            stop_row, take_row = stop_rows[0], take_rows[0]
            stop_trigger = float(stop_row.get("stopPrice") or 0)
            take_trigger = float(take_row.get("stopPrice") or 0)
            stop_id = str(stop_row.get("orderId") or "")
            take_id = str(take_row.get("orderId") or "")
            stop_client = str(stop_row.get("clientOrderId") or "")
            take_client = str(take_row.get("clientOrderId") or "")
            if not all((stop_id, take_id, stop_client, take_client, stop_trigger > 0, take_trigger > 0)):
                raise RuntimeError(f"LIVE_POSITION_PROTECTION_IDENTITY_INCOMPLETE:{symbol}")
            if str(stop_row.get("closePosition") or "").lower() != "true" or str(take_row.get("closePosition") or "").lower() != "true":
                raise RuntimeError(f"LIVE_PROTECTION_MUST_CLOSE_ENTIRE_POSITION:{symbol}")
            stop_verified = await client.verify_protective_algo_order(
                symbol=symbol, algo_id=stop_id, client_algo_id=stop_client,
                expected_side=exit_side, expected_type="STOP_MARKET", expected_trigger=stop_trigger,
            )
            take_verified = await client.verify_protective_algo_order(
                symbol=symbol, algo_id=take_id, client_algo_id=take_client,
                expected_side=exit_side, expected_type="TAKE_PROFIT_MARKET", expected_trigger=take_trigger,
            )
            key = f"RECOVERED-LIVE-{symbol}-{entry_order_id}"[:128]
            mode_leverage = min(20, max(1, int(float(position.get("leverage") or 1))))
            order_service.reserve_entry_risk(
                idempotency_key=key, client_order_id=client_order_id,
                symbol=symbol, side=side, quantity=float(entry_quantity),
                entry_price=float(entry_price), stop_loss_price=stop_trigger,
                leverage=float(mode_leverage), equity=equity, fee_rate=recovered_fee_rate,
                limits=limits, execution_mode="RECOVERED_LIVE", recovery_import=True,
            )
            order_service.mark_entry_submitted(key, entry_order_id)
            for trade in segment_entries:
                try:
                    order_service.record_entry_fill(
                        key, fill_id=f"LIVE-REBUILD-{symbol}-{trade['id']}",
                        quantity=float(trade["qty"]),
                        notional=float(Decimal(str(trade["qty"])) * Decimal(str(trade["price"]))),
                        order_id=entry_order_id, now_ms=int(trade["time"]),
                    )
                except Exception as exc:
                    if "POST_FILL_RISK_BREACH" not in str(exc):
                        raise
            ledger_position = ledger.get_reservation(key)
            if not ledger_position or ledger_position.get("status") != "OPEN":
                raise RuntimeError(f"LIVE_REBUILT_ENTRY_FILL_NOT_OPEN:{symbol}")
            ledger.rebase_filled_position_risk(
                key, entry_price=float(entry_price), stop_loss_price=stop_trigger, now_ms=now_ms
            )
            for role, trigger, client_id, algo_id, verified in (
                ("STOP_LOSS", stop_trigger, stop_client, stop_id, stop_verified),
                ("TAKE_PROFIT", take_trigger, take_client, take_id, take_verified),
            ):
                protection = order_service.register_protection(
                    key, role=role, side=exit_side, trigger_price=trigger, client_order_id=client_id
                )
                protection_id = str(protection.get("protection_id") or f"{key}:{role}")
                order_service.mark_protection_submitted(protection_id, algo_id)
                order_service.confirm_protection(
                    protection_id, exchange_order_id=algo_id,
                    exchange_status=str(verified.get("status") or "NEW"),
                    verified_values=verified["verified_values"],
                    position_quantity=float(abs(signed_amount)),
                )
            for trade in segment_exits:
                order_side = "SELL" if trade.get("buyer") is False or str(trade.get("buyer")).lower() == "false" else "BUY"
                ledger.record_exit_trade(
                    trade_id=str(trade["id"]), symbol=symbol, closing_side=order_side,
                    quantity=float(trade["qty"]), price=float(trade["price"]),
                    realized_pnl=float(trade.get("realizedPnl") or 0),
                    commission=float(trade.get("commission") or 0),
                    trade_time_ms=int(trade["time"]), history_complete=True,
                    position_side=str(trade.get("positionSide") or "BOTH"),
                    order_id=str(trade["orderId"]), now_ms=now_ms,
                )
            current = ledger.get_reservation(key)
            remaining = float(current.get("remaining_quantity") or 0)
            if abs(remaining - float(abs(signed_amount))) > max(1e-10, float(abs(signed_amount)) * 1e-8):
                raise RuntimeError(f"LIVE_REBUILT_REMAINING_QUANTITY_MISMATCH:{symbol}")
            rebuilt.append({"symbol": symbol, "idempotency_key": key, "entry_order_id": entry_order_id, "remaining_quantity": remaining, "protection_verified": True})
        ledger.set_kill_switch(True, "LIVE_LEDGER_REBUILT_OPERATOR_REVIEW_REQUIRED")
        return {
            "status": "REBUILT_OPERATOR_REVIEW_REQUIRED",
            "complete": True,
            "rebuilt": len(rebuilt),
            "positions": rebuilt,
            "live_order_submission_allowed": False,
        }
    except Exception as exc:
        try:
            ledger.set_kill_switch(True, "LIVE_LEDGER_REBUILD_INCOMPLETE")
        except Exception:
            logger.exception("LIVE_LEDGER_REBUILD_KILL_SWITCH_LATCH_FAILED")
        logger.exception("LIVE_LEDGER_REBUILD_INCOMPLETE")
        return {
            "status": "INCOMPLETE",
            "complete": False,
            "rebuilt": 0,
            "failures": [f"{type(exc).__name__}:{str(exc)[:200]}"],
            "live_order_submission_allowed": False,
        }


async def reconcile_live_runtime(order_service: Any) -> dict[str, Any]:
    """Reconcile the durable Live ledger against Binance before Live may start.

    The service implementation is read/limited-cancel reconciliation only. This
    wrapper deliberately never clears operator halts or enables submissions.
    """
    rebuild = await rebuild_empty_live_ledger_from_exchange(order_service)
    if rebuild.get("complete") is not True:
        ledger = getattr(order_service, "risk_ledger", None)
        try:
            if ledger is not None:
                ledger.set_kill_switch(True, "LIVE_LEDGER_REBUILD_INCOMPLETE")
        except Exception:
            logger.exception("LIVE_LEDGER_REBUILD_KILL_SWITCH_LATCH_FAILED")
        return {
            **rebuild,
            "status": "INCOMPLETE",
            "complete": False,
            "live_order_submission_allowed": False,
        }
    reconcile = getattr(order_service, "reconcile_persisted_state", None)
    if not callable(reconcile):
        return {
            "status": "INCOMPLETE",
            "complete": False,
            "attempted": False,
            "failures": ["LIVE_RECONCILIATION_SERVICE_UNAVAILABLE"],
            "live_order_submission_allowed": False,
        }
    try:
        result = await reconcile()
        if not isinstance(result, dict):
            raise TypeError("Live reconciliation returned a non-object result.")
        complete = result.get("complete") is True
        latch_persisted = None
        ledger = getattr(order_service, "risk_ledger", None)
        try:
            risk_state = ledger.kill_switch_status() if ledger is not None else {}
        except Exception:
            risk_state = {"active": True, "reason": "LIVE_RISK_STATE_UNAVAILABLE"}
        rebuild_review_required = (
            rebuild.get("status") == "REBUILT_OPERATOR_REVIEW_REQUIRED"
            or risk_state.get("reason") == "LIVE_LEDGER_REBUILT_OPERATOR_REVIEW_REQUIRED"
        )
        if rebuild_review_required:
            complete = False
            try:
                if ledger is not None:
                    ledger.set_kill_switch(True, "LIVE_LEDGER_REBUILT_OPERATOR_REVIEW_REQUIRED")
                    latch_persisted = True
            except Exception:
                latch_persisted = False
        if not complete and not rebuild_review_required:
            ledger = getattr(order_service, "risk_ledger", None)
            set_kill_switch = getattr(ledger, "set_kill_switch", None)
            if callable(set_kill_switch):
                try:
                    set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
                    latch_persisted = True
                except Exception:
                    latch_persisted = False
        failures = list(result.get("failures") or [])
        if latch_persisted is False:
            failures.append("LIVE_RECONCILIATION_KILL_SWITCH_PERSIST_FAILED")
        if rebuild_review_required:
            complete = False
            failures.append("LIVE_LEDGER_REBUILT_OPERATOR_REVIEW_REQUIRED")
        return {
            **result,
            "failures": failures,
            "rebuild": rebuild,
            "status": "COMPLETE" if complete else "INCOMPLETE",
            "complete": complete,
            "kill_switch_latch_persisted": latch_persisted,
            "live_order_submission_allowed": False,
        }
    except Exception as exc:
        latch_persisted = None
        ledger = getattr(order_service, "risk_ledger", None)
        set_kill_switch = getattr(ledger, "set_kill_switch", None)
        if callable(set_kill_switch):
            try:
                set_kill_switch(True, "RESTART_RECONCILIATION_INCOMPLETE")
                latch_persisted = True
            except Exception:
                latch_persisted = False
        failures = [f"LIVE_RECONCILIATION_FAILED:{type(exc).__name__}"]
        if latch_persisted is False:
            failures.append("LIVE_RECONCILIATION_KILL_SWITCH_PERSIST_FAILED")
        return {
            "status": "INCOMPLETE",
            "complete": False,
            "attempted": True,
            "failures": failures,
            "kill_switch_latch_persisted": latch_persisted,
            "live_order_submission_allowed": False,
        }
