"""Process-local strategy store used while Supabase is unavailable.

The store is intentionally volatile. It is suitable for strategy configuration,
decision evidence and temporary metrics, but it is NOT a durable risk ledger.
Binance Demo remains authoritative for actual positions and exchange protection.
"""
from __future__ import annotations

import asyncio
import copy
import time
from datetime import datetime, timezone
from typing import Any


class InMemoryStrategyStore:
    """Async-compatible temporary adapter for the Independent Flow persistence API."""

    volatile = True
    provider = "process_memory"

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._config: dict[str, Any] | None = None
        self._positions: dict[str, dict[str, Any]] = {}
        self._events: dict[str, dict[str, Any]] = {}
        self._generation_started_at_ms = int(time.time() * 1000)

    async def save_independent_flow_config(
        self, *, watchlist: list[str], margin_usdt: float, leverage: int
    ) -> None:
        async with self._lock:
            self._config = {
                "watchlist": list(watchlist),
                "margin_usdt": float(margin_usdt),
                "leverage": int(leverage),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }

    async def load_independent_flow_config(self) -> dict[str, Any] | None:
        async with self._lock:
            return copy.deepcopy(self._config)

    async def record_independent_flow_event(
        self, *, event_id: str, event_type: str, symbol: str, side: str,
        order_id: str | None = None, metadata: dict[str, Any] | None = None
    ) -> None:
        async with self._lock:
            self._events[str(event_id)] = {
                "event_id": str(event_id), "event_type": str(event_type).upper(),
                "symbol": str(symbol).upper(), "side": str(side).upper(),
                "order_id": str(order_id) if order_id is not None else None,
                "occurred_at": datetime.now(timezone.utc).isoformat(),
                "metadata": copy.deepcopy(metadata or {}),
            }

    async def save_independent_flow_position(
        self, *, order_id: str, symbol: str, side: str, quantity: float,
        entry_price: float | None, metadata: dict[str, Any] | None = None
    ) -> None:
        async with self._lock:
            existing = self._positions.get(str(order_id), {})
            self._positions[str(order_id)] = {
                **existing, "order_id": str(order_id), "symbol": str(symbol).upper(),
                "side": str(side).upper(), "quantity": float(quantity),
                "entry_price": entry_price, "status": "ACTIVE",
                "opened_at": existing.get("opened_at") or datetime.now(timezone.utc).isoformat(),
                "closed_at": None, "close_reason": None,
                "metadata": {**copy.deepcopy(existing.get("metadata") or {}),
                             **copy.deepcopy(metadata or {})},
            }

    async def persist_independent_flow_fill(
        self, *, order_id: str, event_id: str, symbol: str, side: str,
        quantity: float, entry_price: float, metadata: dict[str, Any] | None = None
    ) -> None:
        # Single critical section mirrors the database RPC's atomic position/event write.
        async with self._lock:
            if str(order_id) in self._positions:
                prior = self._positions[str(order_id)]
                if prior.get("status") == "ACTIVE":
                    raise ValueError(f"Duplicate active fill for order {order_id}")
            now = datetime.now(timezone.utc).isoformat()
            self._positions[str(order_id)] = {
                "order_id": str(order_id), "symbol": str(symbol).upper(),
                "side": str(side).upper(), "quantity": float(quantity),
                "entry_price": float(entry_price), "status": "ACTIVE",
                "opened_at": now, "closed_at": None, "close_reason": None,
                "metadata": copy.deepcopy(metadata or {}),
            }
            self._events[str(event_id)] = {
                "event_id": str(event_id), "event_type": "FILLED",
                "symbol": str(symbol).upper(), "side": str(side).upper(),
                "order_id": str(order_id), "occurred_at": now,
                "metadata": copy.deepcopy(metadata or {}),
            }

    async def save_independent_flow_exit_state(
        self, *, order_id: str, exit_state: dict[str, Any]
    ) -> bool:
        async with self._lock:
            row = self._positions.get(str(order_id))
            if not row or row.get("status") != "ACTIVE":
                return False
            metadata = row.get("metadata")
            if not isinstance(metadata, dict):
                metadata = {"legacy_metadata": metadata}
            row["metadata"] = {**metadata, "flow_exit_state": copy.deepcopy(exit_state)}
            return True

    async def close_independent_flow_position(
        self, *, order_id: str, reason: str = "EXCHANGE_EXTERNAL_CLOSE_UNKNOWN",
        exit_metadata: dict[str, Any] | None = None
    ) -> bool:
        async with self._lock:
            row = self._positions.get(str(order_id))
            if not row or row.get("status") != "ACTIVE":
                return False
            metadata = row.get("metadata")
            if not isinstance(metadata, dict):
                metadata = {"legacy_metadata": metadata}
            row.update({
                "status": "CLOSED", "closed_at": datetime.now(timezone.utc).isoformat(),
                "close_reason": str(reason or "UNKNOWN")[:120],
                "metadata": {**metadata, **copy.deepcopy(exit_metadata or {})},
            })
            return True

    async def independent_flow_scorecard_rows(self, start_at: str, end_at: str) -> dict[str, list[dict[str, Any]]]:
        """Return process-memory Flow position rows in the requested window."""
        async with self._lock:
            opened = [row for row in self._positions.values()
                      if start_at <= str(row.get("opened_at") or "") < end_at]
            closed = [row for row in self._positions.values()
                      if row.get("status") == "CLOSED"
                      and start_at <= str(row.get("closed_at") or "") < end_at]
            opened.sort(key=lambda row: row.get("opened_at") or "", reverse=True)
            closed.sort(key=lambda row: row.get("closed_at") or "", reverse=True)
            return {"opened": copy.deepcopy(opened[:500]),
                    "closed": copy.deepcopy(closed[:500])}

    async def load_independent_flow_active_positions(self) -> list[dict[str, Any]]:
        async with self._lock:
            rows = [row for row in self._positions.values() if row.get("status") == "ACTIVE"]
            return copy.deepcopy(sorted(rows, key=lambda row: row.get("opened_at") or ""))

    async def independent_flow_metrics_24h(self) -> dict[str, Any]:
        async with self._lock:
            active = sum(row.get("status") == "ACTIVE" for row in self._positions.values())
            closed = sum(row.get("status") == "CLOSED" for row in self._positions.values())
            identified = sum(row.get("event_type") in {"IDENTIFIED", "OPPORTUNITY"} for row in self._events.values())
            taken = sum(row.get("event_type") == "FILLED" for row in self._events.values())
            return {"identified": identified, "taken": taken, "closed": closed,
                    "active": active, "window": "24h", "storage": "VOLATILE_PROCESS_MEMORY"}

    async def independent_flow_metrics(self, start_at: str, end_at: str) -> dict[str, Any]:
        async with self._lock:
            active = sum(row.get("status") == "ACTIVE" for row in self._positions.values())
            events = [row for row in self._events.values()
                      if start_at <= str(row.get("occurred_at", "")) < end_at]
            closed_rows = [row for row in self._positions.values()
                           if row.get("status") == "CLOSED"
                           and start_at <= str(row.get("closed_at", "")) < end_at]
            return {
                "identified": sum(row.get("event_type") in {"IDENTIFIED", "OPPORTUNITY"} for row in events),
                "taken": sum(row.get("event_type") == "FILLED" for row in events),
                "closed": len(closed_rows), "active": active,
                "skipped": sum(row.get("event_type") == "SKIPPED" for row in events),
                "rejected": sum(row.get("event_type") == "REJECTED" for row in events),
            }

    async def independent_flow_exit_reason_breakdown(
        self, start_at: str, end_at: str
    ) -> list[dict[str, Any]]:
        async with self._lock:
            rows = [row for row in self._positions.values()
                    if row.get("status") == "CLOSED"
                    and start_at <= str(row.get("closed_at", "")) < end_at]
            counts: dict[str, int] = {}
            for row in rows:
                reason = str(row.get("close_reason") or "UNKNOWN").upper()
                counts[reason] = counts.get(reason, 0) + 1
            total = max(len(rows), 1)
            return [{"exit_reason": reason, "count": count,
                     "percentage": round(count * 100 / total, 2)}
                    for reason, count in sorted(counts.items(), key=lambda item: (-item[1], item[0]))]

    async def independent_flow_opportunity_outcomes(
        self, start_at: str, end_at: str, limit: int = 50
    ) -> list[dict[str, Any]]:
        async with self._lock:
            rows = [row for row in self._events.values()
                    if start_at <= str(row.get("occurred_at", "")) < end_at
                    and row.get("event_type") in {"SKIPPED", "REJECTED"}]
            rows.sort(key=lambda row: row.get("occurred_at", ""), reverse=True)
            return copy.deepcopy(rows[:max(1, min(int(limit), 100))])

    async def clear(self) -> None:
        """Test/support operation; clearing memory never touches Binance."""
        async with self._lock:
            self._config = None
            self._positions.clear()
            self._events.clear()
            self._generation_started_at_ms = int(time.time() * 1000)
