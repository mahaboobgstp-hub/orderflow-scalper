"""Server-only Postgres adapter for the Stage 6.1 Demo risk ledger.

All writes are routed through transactional SECURITY INVOKER RPCs. The adapter
never falls back to SQLite and rejects non-service-role credentials.
"""
from __future__ import annotations

import base64
import json
import os
import time
from datetime import datetime, timezone
from typing import Any

import httpx

from app.execution.risk_ledger import ReservationRejected, RiskLimits


class PostgresRiskLedgerError(RuntimeError):
    """Postgres risk ledger is unavailable or returned an invalid response."""


class PostgresRiskLedger:
    ACTIVE_STATES = ("RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL", "OPEN")

    def __init__(self, *, url: str | None = None, key: str | None = None,
                 schema: str | None = None, object_prefix: str = "",
                 timeout: float = 8.0, client: httpx.Client | None = None):
        self.url = (url if url is not None else os.getenv("SUPABASE_URL", "")).rstrip("/")
        self.key = key if key is not None else (
            os.getenv("SUPABASE_SERVICE_ROLE_KEY", "") or os.getenv("SUPABASE_SECRET_KEY", "")
        )
        self.schema = (schema if schema is not None else os.getenv("SUPABASE_DB_SCHEMA", "public")).strip()
        if not self.schema or not self.schema.replace("_", "").isalnum() or self.schema[0].isdigit():
            raise PostgresRiskLedgerError("SUPABASE_DB_SCHEMA must be a simple PostgreSQL schema identifier.")
        self.object_prefix = str(object_prefix or "")
        if self.object_prefix and (
            not self.object_prefix.endswith("_")
            or not self.object_prefix[:-1].replace("_", "").isalnum()
            or not self.object_prefix[0].isalpha()
        ):
            raise PostgresRiskLedgerError("Risk-ledger object prefix must be a safe lowercase SQL identifier prefix.")
        if self.object_prefix and self.object_prefix != self.object_prefix.lower():
            raise PostgresRiskLedgerError("Risk-ledger object prefix must be lowercase.")
        self.timeout = timeout
        if not self.url or not self._is_server_credential(self.key):
            raise PostgresRiskLedgerError("A verified server-side Supabase service-role credential is required.")
        self._headers = {"apikey": self.key, "Content-Type": "application/json",
                         "Accept-Profile": self.schema, "Content-Profile": self.schema}
        if not self.key.startswith("sb_secret_"):
            self._headers["Authorization"] = f"Bearer {self.key}"
        self._client = client or httpx.Client(timeout=timeout, headers=self._headers)
        self._owns_client = client is None

    @staticmethod
    def _is_server_credential(key: str) -> bool:
        if key.startswith("sb_secret_"):
            return True
        parts = key.split(".")
        if len(parts) != 3:
            return False
        try:
            segment = parts[1] + "=" * (-len(parts[1]) % 4)
            claims = json.loads(base64.urlsafe_b64decode(segment.encode()).decode())
            return claims.get("role") == "service_role"
        except Exception:
            return False

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _request(self, method: str, path: str, *, params=None, payload=None, headers=None):
        if self.object_prefix:
            if path.startswith("rpc/"):
                path = "rpc/" + self.object_prefix + path[4:]
            else:
                path = self.object_prefix + path
        try:
            request_headers = dict(self._headers)
            if headers:
                request_headers.update(headers)
            response = self._client.request(
                method, f"{self.url}/rest/v1/{path}", params=params, json=payload,
                headers=request_headers,
            )
            response.raise_for_status()
            if not response.content:
                return None
            data = response.json()
            return data
        except httpx.HTTPStatusError as exc:
            detail = exc.response.text[:500]
            raise PostgresRiskLedgerError(f"Postgres risk ledger rejected the request: {detail}") from exc
        except (httpx.HTTPError, ValueError) as exc:
            raise PostgresRiskLedgerError("Postgres risk ledger request failed; execution must remain halted.") from exc

    def _rpc(self, function: str, payload: dict[str, Any]):
        result = self._request("POST", f"rpc/{function}", payload={"p_payload": payload})
        if not isinstance(result, dict):
            raise PostgresRiskLedgerError(f"{function} returned an invalid response.")
        return result

    def _transition(self, action: str, **payload):
        try:
            return self._rpc("execution_risk_transition", {"action": action, **payload})
        except PostgresRiskLedgerError as exc:
            if any(token in str(exc) for token in ("INVALID_", "MISMATCH", "REQUIRES_", "EXCEEDS_", "ALREADY_", "ONLY_", "UNKNOWN_")):
                raise ReservationRejected(str(exc)) from exc
            raise

    def set_kill_switch(self, active: bool, reason: str = "OPERATOR_HALT", now_ms: int | None = None):
        return self._transition("set_kill_switch", active=bool(active), reason=reason, now_ms=now_ms)

    def set_kill_switch_enabled(self, enabled: bool, now_ms: int | None = None):
        """Persist the operator master toggle; disabling clears every persistent latch/cooldown."""
        return self._rpc("execution_risk_set_kill_switch_enabled",
                         {"enabled": bool(enabled), "now_ms": now_ms})

    def kill_switch_status(self):
        rows = self._request("GET", "execution_risk_control_state", params={"select": "*", "singleton_id": "eq.1"})
        if not isinstance(rows, list) or len(rows) != 1:
            raise PostgresRiskLedgerError("Risk control singleton is missing; fail closed.")
        row = rows[0]
        enabled = bool(row.get("kill_switch_enabled", True))
        cooldown_until = int(row["cooldown_until_ms"]) if enabled and row.get("cooldown_until_ms") is not None else None
        now_ms = self._now_ms()
        return {"enabled": enabled, "active": bool(row["kill_switch_active"]) if enabled else False,
                "reason": row.get("kill_switch_reason") if enabled else None,
                "updated_ms": int(row["updated_ms"]),
                "cooldown_started_ms": int(row["cooldown_started_ms"]) if enabled and row.get("cooldown_started_ms") is not None else None,
                "cooldown_until_ms": cooldown_until,
                "cooldown_remaining_seconds": max(0, int((cooldown_until-now_ms+999)//1000)) if cooldown_until is not None else None}
    
    def release_consecutive_loss_cooldown(self, *, automatic: bool = False, now_ms: int | None = None):
        """Release only the dedicated consecutive-loss cooldown through its guarded Postgres RPC."""
        payload = {"automatic": bool(automatic), "now_ms": now_ms}
        try:
            result = self._rpc("execution_risk_release_consecutive_loss_cooldown", payload)
        except PostgresRiskLedgerError as exc:
            if any(token in str(exc) for token in (
                "ONLY_CONSECUTIVE_LOSS_COOLDOWN", "NOT_EXPIRED", "UNRESOLVED_RESERVATIONS",
                "UNPROTECTED_POSITIONS",
            )):
                raise ReservationRejected(str(exc)) from exc
            raise
        return result

    def cooldown_release_readiness(self):
        """Read durable order/protection state before timed or early cooldown release."""
        active = self.get_open_positions()
        unresolved = [row for row in active if str(row.get("status", "")).upper() in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL"}]
        protections = self._request("GET", "execution_risk_protective_orders", params={
            "select": "idempotency_key,role,status"
        })
        if not isinstance(protections, list):
            raise PostgresRiskLedgerError("Could not verify protective orders for cooldown release.")
        by_key = {}
        for item in protections:
            by_key.setdefault(str(item.get("idempotency_key") or ""), {})[str(item.get("role") or "").upper()] = str(item.get("status") or "").upper()
        unprotected = []
        for row in active:
            if str(row.get("status", "")).upper() == "OPEN":
                roles = by_key.get(str(row.get("idempotency_key") or ""), {})
                if roles.get("STOP_LOSS") != "CONFIRMED" or roles.get("TAKE_PROFIT") != "CONFIRMED":
                    unprotected.append(str(row.get("symbol") or "UNKNOWN"))
        return {"ready": not unresolved and not unprotected,
                "unresolved_reservations": len(unresolved),
                "unprotected_positions": sorted(set(unprotected))}

    def reserve_entry(self, *, idempotency_key: str, client_order_id: str, symbol: str,
                      side: str, quantity: float, entry_price: float, stop_loss_price: float,
                      leverage: float, equity: float, fee_rate: float = 0.0004,
                      limits: RiskLimits = RiskLimits(), now_ms: int | None = None, execution_mode: str = "AUTONOMOUS_DEMO"):
        payload = {
            "idempotency_key": idempotency_key, "client_order_id": client_order_id,
            "execution_mode": execution_mode,
            "symbol": symbol, "side": side, "quantity": quantity, "entry_price": entry_price,
            "stop_loss_price": stop_loss_price, "leverage": leverage, "equity": equity,
            "fee_rate": fee_rate, "now_ms": now_ms,
            "max_daily_loss_pct": limits.max_daily_loss_pct,
            "max_total_exposure_pct": limits.max_total_exposure_pct,
            "max_position_notional_pct": limits.max_position_notional_pct,
            "max_total_open_risk_pct": limits.max_total_open_risk_pct,
            "max_trades_per_day": limits.max_trades_per_day,
            "max_open_positions": limits.max_open_positions,
            "same_symbol_cooldown_seconds": limits.same_symbol_cooldown_seconds,
            "max_consecutive_losses": limits.max_consecutive_losses,
            "max_leverage": limits.max_leverage,
            "max_risk_per_trade_pct": limits.max_risk_per_trade_pct,
            "enforce_single_position_notional": limits.enforce_single_position_notional,
            "enforce_total_exposure": limits.enforce_total_exposure,
        }
        try:
            return self._rpc("execution_risk_reserve_entry", payload)
        except PostgresRiskLedgerError as exc:
            raise ReservationRejected(str(exc)) from exc

    def mark_submission_started(self, key, now_ms=None):
        return self._rpc("execution_risk_mark_submission_started", {
            "key": key, "now_ms": now_ms,
        })

    def release_pre_submission(self, key, *, reason, preflight_completed,
                               submission_not_started, now_ms=None):
        return self._rpc("execution_risk_release_pre_submission", {
            "key": key, "reason": reason,
            "preflight_completed": preflight_completed,
            "submission_not_started": submission_not_started,
            "now_ms": now_ms,
        })

    def mark_submitted(self, key, order_id, now_ms=None):
        return self._transition("mark_submitted", key=key, order_id=order_id, now_ms=now_ms)

    def mark_unknown(self, key, now_ms=None):
        return self._transition("mark_unknown", key=key, now_ms=now_ms)

    def confirm_fill(self, key, *, quantity, notional, order_id=None, now_ms=None, fill_id=None):
        return self.record_fill(key, fill_id=fill_id or f"FULL:{key}", quantity=quantity,
                                notional=notional, order_id=order_id, now_ms=now_ms)

    def record_fill(self, key, *, fill_id, quantity, notional, order_id=None, now_ms=None):
        return self._transition("record_fill", key=key, fill_id=fill_id, quantity=quantity,
                                notional=notional, order_id=order_id, now_ms=now_ms)

    def release_confirmed(self, key, *, reason, exchange_status, client_order_id,
                          reconciliation_id, now_ms=None):
        return self._transition("release_confirmed", key=key, reason=reason,
                                exchange_status=exchange_status, client_order_id=client_order_id,
                                reconciliation_id=reconciliation_id, now_ms=now_ms)

    def resolve_unknown(self, key, *, reconciliation_id, exchange_status, client_order_id,
                        order_id=None, filled_quantity, filled_notional, now_ms=None):
        return self._transition("resolve_unknown", key=key, reconciliation_id=reconciliation_id,
                                exchange_status=exchange_status, client_order_id=client_order_id,
                                order_id=order_id, filled_quantity=filled_quantity,
                                filled_notional=filled_notional, now_ms=now_ms)

    def rebase_filled_position_risk(self, key, *, entry_price, stop_loss_price, now_ms=None):
        """Atomically rebase confirmed fill risk through the durable Postgres RPC."""
        payload = {
            "key": str(key),
            "entry_price": float(entry_price),
            "stop_loss_price": float(stop_loss_price),
            "now_ms": now_ms,
        }
        try:
            return self._rpc("execution_risk_rebase_filled_position", payload)
        except PostgresRiskLedgerError as exc:
            if any(token in str(exc) for token in (
                "INVALID_", "MISMATCH", "REQUIRES_", "BREACHED", "NOT_PROTECTIVE",
                "CALCULATION_INVALID", "AUTHORITATIVE_FILLS",
            )):
                raise ReservationRejected(str(exc)) from exc
            raise

    def register_protection(self, key, *, role, side, trigger_price, client_order_id, now_ms=None):
        return self._transition("register_protection", key=key, role=role, side=side,
                                trigger_price=trigger_price, client_order_id=client_order_id,
                                now_ms=now_ms)

    def mark_protection_submitted(self, protection_id, exchange_order_id, now_ms=None):
        return self._transition("mark_protection_submitted", protection_id=protection_id,
                                exchange_order_id=exchange_order_id, now_ms=now_ms)

    def confirm_protection(self, protection_id, *, exchange_order_id, exchange_status, verified_values, position_quantity, now_ms=None):
        payload={"protection_id":protection_id,"exchange_order_id":exchange_order_id,"exchange_status":exchange_status,
                 "verified_values":verified_values,"position_quantity":position_quantity,"now_ms":now_ms}
        return self._rpc("execution_risk_confirm_protection_verified", payload)

    def mark_protection_unknown(self, protection_id, now_ms=None):
        return self._transition("mark_protection_unknown", protection_id=protection_id, now_ms=now_ms)

    def mark_protection_failed(self, protection_id, *, reason, now_ms=None):
        return self._transition("mark_protection_failed", protection_id=protection_id,
                                reason=reason, now_ms=now_ms)

    def cancel_protection_confirmed(self, protection_id, *, exchange_status, now_ms=None):
        return self._transition("cancel_protection_confirmed", protection_id=protection_id,
                                exchange_status=exchange_status, now_ms=now_ms)

    def reconcile_protection(self, protection_id, *, reconciliation_id, client_order_id,
                             exchange_status, exchange_order_id=None, now_ms=None):
        return self._transition("reconcile_protection", protection_id=protection_id,
                                reconciliation_id=reconciliation_id, client_order_id=client_order_id,
                                exchange_status=exchange_status, exchange_order_id=exchange_order_id,
                                now_ms=now_ms)

    def protection_status(self, key):
        return self._transition("protection_status", key=key)

    def record_exit_trade(self, *, trade_id, symbol, closing_side, quantity, price,
                          realized_pnl, commission, trade_time_ms, history_complete,
                          position_side="BOTH", order_id=None, client_order_id=None, now_ms=None):
        """Atomically persist and FIFO-allocate one authoritative Binance exit trade."""
        payload = {
            "action": "record_exit_trade", "trade_id": str(trade_id),
            "symbol": str(symbol).upper(), "closing_side": str(closing_side).upper(),
            "quantity": quantity, "price": price, "realized_pnl": realized_pnl,
            "commission": commission, "trade_time_ms": trade_time_ms,
            "history_complete": history_complete, "position_side": position_side,
            "order_id": order_id, "client_order_id": client_order_id, "now_ms": now_ms,
        }
        try:
            return self._rpc("execution_risk_allocate_exit", payload)
        except PostgresRiskLedgerError as exc:
            if any(token in str(exc) for token in (
                "EXIT_", "AMBIGUOUS_", "MIXED_", "INVALID_", "MISMATCH",
            )):
                raise ReservationRejected(str(exc)) from exc
            raise

    def get_exit_allocations(self, trade_id=None):
        params = {"select": "*", "order": "created_ms.asc,trade_id.asc,allocation_sequence.asc"}
        if trade_id is not None:
            params["trade_id"] = f"eq.{trade_id}"
        rows = self._request("GET", "execution_risk_exit_allocations", params=params)
        if not isinstance(rows, list):
            raise PostgresRiskLedgerError("Could not read durable exit allocations.")
        return rows

    def record_close(self, key, *, net_pnl, now_ms=None):
        return self._transition("record_close", key=key, net_pnl=net_pnl, now_ms=now_ms)

    def recover_after_restart(self, now_ms=None):
        return self._transition("recover_after_restart", now_ms=now_ms)

    def get_open_positions(self):
        rows = self._request("GET", "execution_risk_reservations", params={
            "select": "*", "status": "in.(RESERVED,SUBMITTED,UNKNOWN,PARTIAL,OPEN)",
            "order": "created_ms.asc",
        })
        if not isinstance(rows, list):
            raise PostgresRiskLedgerError("Could not read active reservations.")
        return rows

    def get_exit_recovery_positions(self):
        """Read open and closed lots that still lack durable exit allocations."""
        rows = self._request("GET", "execution_risk_reservations", params={
            "select": "*", "status": "in.(OPEN,PARTIAL,CLOSED)",
            "order": "created_ms.asc",
        })
        if not isinstance(rows, list):
            raise PostgresRiskLedgerError("Could not read exit-recovery reservations.")
        allocations = self.get_exit_allocations()
        allocated = {}
        for item in allocations:
            key = str(item.get("idempotency_key") or "")
            allocated[key] = allocated.get(key, 0.0) + float(item.get("quantity") or 0)
        result = []
        for row in rows:
            filled = float(row.get("filled_quantity") or 0)
            exited = allocated.get(str(row.get("idempotency_key") or ""), 0.0)
            tolerance = max(1e-10, filled * 1e-8)
            status = str(row.get("status") or "").upper()
            remaining = float(row.get("remaining_quantity") or 0)
            if (status in {"OPEN", "PARTIAL"} and filled - exited > tolerance) or (status == "CLOSED" and remaining > tolerance):
                result.append({**row, "allocated_exit_quantity": exited})
        return result

    def list_historical_risk_breaches(self):
        """Return closed/released reservations that retain a post-fill breach marker."""
        rows = self._request("GET", "execution_risk_reservations", params={
            "select": "*", "risk_breach_reason": "not.is.null",
            "order": "updated_ms.asc",
        })
        if not isinstance(rows, list):
            raise PostgresRiskLedgerError("Could not read historical risk breaches.")
        return rows

    def list_historical_breach_resolutions(self):
        rows = self._request("GET", "execution_risk_breach_resolutions", params={
            "select": "*", "order": "resolved_at.asc",
        })
        if not isinstance(rows, list):
            raise PostgresRiskLedgerError("Could not read historical breach resolutions.")
        return rows

    def record_historical_breach_resolution(self, *, idempotency_key, symbol, breach_reason,
                                            resolution_notes, exchange_snapshot,
                                            resolved_by="authenticated_control_operator"):
        payload = {
            "idempotency_key": str(idempotency_key),
            "symbol": str(symbol).upper(),
            "breach_reason": str(breach_reason),
            "resolution_status": "RESOLVED",
            "resolution_notes": str(resolution_notes),
            "reservation_closed": True,
            "exchange_position_flat": True,
            "no_open_orders": True,
            "exchange_snapshot": exchange_snapshot,
            "resolved_by": str(resolved_by)[:128],
        }
        try:
            rows = self._request("POST", "execution_risk_breach_resolutions",
                                 payload=[payload],
                                 headers={"Prefer": "return=representation"})
            if isinstance(rows, list) and len(rows) == 1:
                return rows[0]
        except PostgresRiskLedgerError as exc:
            # Idempotent retry is allowed only when the existing record exactly
            # matches the original incident and evidence. Resolution rows are immutable.
            if "409" not in str(exc) and "duplicate" not in str(exc).lower() and "unique" not in str(exc).lower():
                raise
        existing = self._request("GET", "execution_risk_breach_resolutions", params={
            "select": "*", "idempotency_key": f"eq.{idempotency_key}", "limit": "1",
        })
        if isinstance(existing, list) and len(existing) == 1:
            row = existing[0]
            if (row.get("symbol") == str(symbol).upper()
                    and row.get("breach_reason") == str(breach_reason)
                    and row.get("resolution_notes") == str(resolution_notes)
                    and row.get("exchange_snapshot") == exchange_snapshot):
                return row
        raise PostgresRiskLedgerError("Historical breach resolution already exists with different evidence.")

    def get_reservation(self, key):
        rows = self._request("GET", "execution_risk_reservations",
                             params={"select": "*", "idempotency_key": f"eq.{key}", "limit": "1"})
        if not isinstance(rows, list):
            raise PostgresRiskLedgerError("Could not read reservation.")
        return rows[0] if rows else None

    def load_simulated_positions(self):
        rows = self._request(
            "GET",
            "phase6_simulated_positions",
            params={"select":"position_id,symbol,status,updated_ms,payload","order":"updated_ms.asc"},
        )
        if not isinstance(rows, list):
            raise PostgresRiskLedgerError("Simulated position store returned an invalid response.")
        return [row.get("payload") for row in rows if isinstance(row, dict) and isinstance(row.get("payload"), dict)]

    def save_simulated_position(self, position: dict[str, Any], *, expected_updated_ms: int | None = None):
        if not isinstance(position, dict) or not position.get("position_id") or not position.get("symbol"):
            raise PostgresRiskLedgerError("Simulated position record is invalid.")
        row = {
            "position_id": str(position["position_id"]),
            "symbol": str(position["symbol"]).upper(),
            "status": str(position.get("status", "")),
            "updated_ms": int(position.get("updated_at_ms", self._now_ms())),
            "payload": position,
        }
        if expected_updated_ms is None:
            self._request(
                "POST",
                "phase6_simulated_positions",
                params={"on_conflict":"position_id"},
                payload=[row],
                headers={"Prefer":"resolution=merge-duplicates,return=minimal"},
            )
            return True
        result = self._request(
            "PATCH",
            "phase6_simulated_positions",
            params={
                "position_id":f"eq.{row['position_id']}",
                "updated_ms":f"eq.{int(expected_updated_ms)}",
            },
            payload=row,
            headers={"Prefer":"return=representation"},
        )
        if not isinstance(result, list) or len(result) != 1:
            raise PostgresRiskLedgerError("Concurrent simulated-position update detected; stale mutation rejected.")
        return True

    def closed_trades_today(self, now_ms=None):
        """Fetch only today's UTC closed-trade outcomes for reporting."""
        now = int(now_ms if now_ms is not None else self._now_ms())
        utc_day_start = datetime.fromtimestamp(now / 1000, timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        day_start_ms = int(utc_day_start.timestamp() * 1000)
        closed = self._request("GET", "execution_risk_closed_trades",
                               params={
                                   "select": "symbol,net_pnl,closed_ms",
                                   "closed_ms": f"gte.{day_start_ms}",
                                   "order": "closed_ms.asc",
                               })
        return closed or []

    def status(self, now_ms=None):
        # Risk sizing needs the current UTC day's realized outcomes, not the
        # entire lifetime trade history. Returning every historical close on
        # every Stage 3 risk snapshot caused unbounded response/memory growth.
        active = self.get_open_positions()
        closed = self.closed_trades_today(now_ms=now_ms)
        control = self.kill_switch_status()
        return {"kill_switch": control, "active_reservations": len(active),
                "open_positions": sum(1 for row in active if row["status"] == "OPEN"),
                "reservations": active, "closed_trades": closed}
