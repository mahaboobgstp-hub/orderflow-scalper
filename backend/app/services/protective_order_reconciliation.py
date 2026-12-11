"""Authenticated, exchange-read-only reconciliation for unresolved Demo protections.

The Binance side of this operation performs GET requests only. PostgreSQL transitions
are written only after an exact client-ID, symbol, side, type, trigger and terminal
status match has been verified against Binance Futures Demo.
"""
from __future__ import annotations

import hashlib
import logging
import math
import time

from fastapi import Header, HTTPException, Request

logger = logging.getLogger(__name__)

TARGET_CLIENT_ORDER_IDS = (
    "mtest_7e8abeff9d52e650717c03f6_STOP",
    "mtest_d725924160e154918ec11020_STOP",
)
ACTIVE_STATUSES = {"NEW", "ACTIVE", "WORKING"}
PERSISTABLE_TERMINAL_STATUSES = {"CANCELED", "EXPIRED", "REJECTED"}


def attach_protective_reconciliation(router, authenticate):
    @router.post("/demo/protective-orders/reconcile-unknown")
    async def reconcile_unknown_protective_orders(
        request: Request,
        x_control_token: str | None = Header(default=None),
    ):
        """Read Binance Futures Demo order state; persist only exact terminal matches."""
        authenticate(x_control_token)
        state = request.app.state
        if (
            getattr(state, "demo_risk_storage_ready", False) is not True
            or getattr(state, "demo_risk_storage_provider", "") != "supabase_postgres"
        ):
            raise HTTPException(status_code=503, detail="Verified Supabase PostgreSQL risk storage is required.")
        service = getattr(state, "demo_order_service", None)
        if service is None:
            raise HTTPException(status_code=503, detail="Demo order service is unavailable.")
        client = service.client
        if getattr(client, "base_url", "") != "https://demo-fapi.binance.com":
            raise HTTPException(status_code=423, detail="Reconciliation is restricted to Binance Futures Demo.")
        ledger = state.demo_risk_ledger

        try:
            rows = ledger._request(
                "GET",
                "execution_risk_protective_orders",
                params={
                    "select": "*",
                    "status": "eq.UNKNOWN",
                    "client_order_id": "in.(" + ",".join(TARGET_CLIENT_ORDER_IDS) + ")",
                    "order": "created_ms.asc",
                },
            )
        except Exception as exc:
            logger.exception("Could not load unresolved protective-order records")
            raise HTTPException(status_code=503, detail="Could not read unresolved protective-order records.") from exc
        if not isinstance(rows, list):
            raise HTTPException(status_code=503, detail="Protective-order ledger returned an invalid response.")

        results = []
        for row in rows:
            client_id = str(row.get("client_order_id") or "")
            protection_id = str(row.get("protection_id") or "")
            key = str(row.get("idempotency_key") or "")
            if client_id not in TARGET_CLIENT_ORDER_IDS or not protection_id or not key:
                continue
            if str(row.get("status") or "").upper() != "UNKNOWN":
                results.append({"client_order_id": client_id, "status": "SKIPPED_NOT_UNKNOWN"})
                continue

            try:
                reservation = ledger.get_reservation(key)
                if not isinstance(reservation, dict):
                    raise RuntimeError("Matching durable reservation is unavailable.")
                symbol = str(reservation.get("symbol") or "").strip().upper()
                if not symbol:
                    raise RuntimeError("Matching reservation has no exchange symbol.")
                order = await client.get_order(symbol=symbol, client_order_id=client_id)
            except Exception as exc:
                # A miss or transport/auth/history error is not proof of absence.
                results.append({
                    "client_order_id": client_id,
                    "status": "UNRESOLVED",
                    "reason": type(exc).__name__,
                })
                continue

            expected_side = str(row.get("side") or "").upper()
            expected_type = "STOP_MARKET" if str(row.get("role") or "").upper() == "STOP_LOSS" else None
            expected_trigger = float(row.get("trigger_price") or 0)
            try:
                actual_trigger = float(order.get("stopPrice"))
            except (TypeError, ValueError, OverflowError):
                actual_trigger = math.nan
            identity_checks = {
                "symbol": str(order.get("symbol") or "").upper() == symbol,
                "client_order_id": str(order.get("clientOrderId") or order.get("clientAlgoId") or "") == client_id,
                "side": str(order.get("side") or "").upper() == expected_side,
                "type": expected_type is not None and str(order.get("type") or "").upper() == expected_type,
                "trigger_price": math.isfinite(actual_trigger) and math.isclose(
                    actual_trigger, expected_trigger, rel_tol=1e-9, abs_tol=1e-10
                ),
            }
            failed_checks = [name for name, passed in identity_checks.items() if not passed]
            if failed_checks:
                results.append({
                    "client_order_id": client_id,
                    "status": "UNRESOLVED_IDENTITY_MISMATCH",
                    "failed_checks": failed_checks,
                })
                continue

            exchange_status = str(order.get("status") or "").upper()
            exchange_order_id = order.get("orderId")
            if exchange_status in ACTIVE_STATUSES:
                results.append({
                    "client_order_id": client_id,
                    "symbol": symbol,
                    "status": "EXCHANGE_ORDER_STILL_ACTIVE",
                    "exchange_status": exchange_status,
                    "persisted": False,
                })
                continue
            if exchange_status not in PERSISTABLE_TERMINAL_STATUSES or exchange_order_id is None:
                # FILLED/FINISHED requires a separate position + trade-allocation
                # proof; never infer a trigger from a generic terminal label.
                results.append({
                    "client_order_id": client_id,
                    "symbol": symbol,
                    "status": "UNRESOLVED_TERMINAL_STATE",
                    "exchange_status": exchange_status or "MISSING",
                    "persisted": False,
                })
                continue

            update_time = order.get("updateTime") or order.get("time") or row.get("created_ms")
            evidence_material = "|".join((
                protection_id, client_id, str(exchange_order_id),
                exchange_status, str(update_time),
            ))
            reconciliation_id = "BINANCE-DEMO-PROTECTION:" + hashlib.sha256(
                evidence_material.encode("utf-8")
            ).hexdigest()[:48]
            try:
                persisted = ledger.reconcile_protection(
                    protection_id,
                    reconciliation_id=reconciliation_id,
                    client_order_id=client_id,
                    exchange_status=exchange_status,
                    exchange_order_id=str(exchange_order_id),
                    now_ms=int(time.time() * 1000),
                )
            except Exception as exc:
                logger.exception("Exchange-verified protective-order transition failed")
                results.append({
                    "client_order_id": client_id,
                    "symbol": symbol,
                    "status": "EXCHANGE_VERIFIED_BUT_NOT_PERSISTED",
                    "exchange_status": exchange_status,
                    "reason": type(exc).__name__,
                })
                continue
            results.append({
                "client_order_id": client_id,
                "symbol": symbol,
                "status": str(persisted.get("status") or "PERSISTED"),
                "exchange_status": exchange_status,
                "exchange_order_id": str(exchange_order_id),
                "persisted": True,
                "reconciliation_id": reconciliation_id,
            })

        found_ids = {str(row.get("client_order_id") or "") for row in rows}
        for client_id in TARGET_CLIENT_ORDER_IDS:
            if client_id not in found_ids:
                results.append({
                    "client_order_id": client_id,
                    "status": "NO_UNKNOWN_LEDGER_ROW",
                    "persisted": False,
                })
        return {
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "exchange_operations": "READ_ONLY",
            "database_operations": "PERSIST_EXCHANGE_VERIFIED_TERMINAL_STATES_ONLY",
            "orders_checked": len(results),
            "results": results,
            "new_demo_orders_submitted": False,
            "live_execution_enabled": False,
        }

    return router
