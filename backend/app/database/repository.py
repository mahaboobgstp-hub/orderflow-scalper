"""Persistence repository for OrderFlow operational/trading records.

This module intentionally provides only backend-side methods. It is not exposed as a
public CRUD API and never accepts arbitrary table names from HTTP callers.
"""
from __future__ import annotations

from typing import Any
from datetime import datetime, timezone

from app.database.supabase_client import database
from app.database.in_memory_strategy_store import InMemoryStrategyStore


class OrderFlowRepository:
    def __init__(self, db=database):
        self.db = db

    async def load_exchange_rule_snapshot(self, exchange: str = "BINANCE", market_type: str = "USD_M_FUTURES") -> dict[str, Any] | None:
        rows = await self.db.select("exchange_rule_snapshots", columns="snapshot_version,fetched_at,payload,symbol_count",
            filters={"exchange": f"eq.{exchange}", "market_type": f"eq.{market_type}"},
            limit=1, order="fetched_at.desc")
        return rows[0] if rows else None

    async def save_exchange_rule_snapshot(self, *, exchange: str, market_type: str,
                                          snapshot_version: str, fetched_at: str,
                                          payload: dict[str, Any], symbol_count: int) -> bool:
        try:
            await self.db.upsert("exchange_rule_snapshots", {
                "exchange": exchange, "market_type": market_type,
                "snapshot_version": snapshot_version, "fetched_at": fetched_at,
                "payload": payload, "symbol_count": int(symbol_count),
            }, on_conflict="exchange,market_type,snapshot_version")
            return True
        except Exception:
            return False

    async def system_log(self, level: str, message: str, component: str | None = None,
                       details: dict[str, Any] | None = None) -> bool:
        try:
            await self.db.insert("system_logs", {
                "level": str(level).upper()[:16],
                "component": component,
                "message": str(message)[:2000],
                "details": details or {},
            })
            return True
        except Exception:
            return False

    async def engine_state(self, *, mode: str = "DEMO_PAPER_ONLY", status: str = "running",
                          execution_enabled: bool = False, config_version: int | None = None,
                          state: dict[str, Any] | None = None) -> bool:
        # The database check constraint accepts only paper/demo/live.
        # This runtime is intentionally paper-only: normalize legacy labels and
        # prevent persistence from ever advertising live execution.
        normalized_mode = str(mode or "demo").strip().lower()
        if normalized_mode not in {"paper", "demo"}:
            normalized_mode = "demo"
        payload = {
            "mode": normalized_mode,
            "status": status,
            "execution_enabled": False,
            "active_config_version": config_version,
            "last_heartbeat_at": datetime.now(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "state_json": state or {},
        }
        try:
            rows = await self.db.select("engine_state", columns="id,state_json", limit=1, order="updated_at.desc")
            if rows:
                # Preserve paper_account snapshots when lifecycle/heartbeat updates
                # write operational metadata without an explicit account payload.
                prior_state = rows[0].get("state_json") or {}
                incoming_state = state or {}
                if isinstance(prior_state, dict) and isinstance(incoming_state, dict):
                    merged_state = dict(prior_state)
                    merged_state.update(incoming_state)
                    payload["state_json"] = merged_state
                await self.db.update("engine_state", payload, filters={"id": f"eq.{rows[0]['id']}"})
            else:
                await self.db.insert("engine_state", payload)
            return True
        except Exception:
            return False

    async def load_paper_state(self) -> dict[str, Any]:
        """Load latest persisted paper account snapshot and open position rows."""
        state_rows = await self.db.select("engine_state", columns="state_json,updated_at", limit=1, order="updated_at.desc")
        open_positions = await self.db.select("positions", columns="id,symbol,side,quantity,entry_price,mark_price,stop_loss,take_profit,trailing_stop_price,trailing_take_profit_price,position_data,opened_at", filters={"status":"eq.OPEN"}, limit=500)
        return {"snapshot": (state_rows[0].get("state_json") if state_rows else {}) or {}, "open_positions": open_positions or []}

    async def load_runtime_session(self) -> dict[str, Any] | None:
        """Read the last operator-authorized runtime session intent after a process restart."""
        rows = await self.db.select(
            "engine_state", columns="state_json,updated_at",
            limit=1, order="updated_at.desc"
        )
        if not rows:
            return None
        state_json = rows[0].get("state_json") or {}
        session = state_json.get("runtime_session") if isinstance(state_json, dict) else None
        return session if isinstance(session, dict) else None

    async def save_runtime_session(self, session: dict[str, Any], *, status: str | None = None) -> bool:
        """Persist session intent in the existing singleton engine-state JSON document."""
        if not isinstance(session, dict):
            return False
        return await self.engine_state(
            mode="BINANCE_FUTURES_DEMO_ONLY",
            status=status or str(session.get("state", "stopped")).lower(),
            execution_enabled=False,
            state={"runtime_session": session, "live_execution_enabled": False},
        )

    async def save_paper_state(self, snapshot: dict[str, Any]) -> bool:
        return await self.engine_state(mode="DEMO_PAPER_ONLY", status="running", execution_enabled=False, state={"paper_account":snapshot})

    async def save_monitoring_snapshot(self, snapshot: dict[str, Any], scan_count: int, last_successful_scan_at: str) -> bool:
        """Replace the single latest-scan snapshot; never append one row per scan."""
        try:
            await self.db.upsert("engine_monitoring_state", {"singleton_id": 1, "snapshot": snapshot,
                "scan_count": max(0, int(scan_count)), "last_successful_scan_at": last_successful_scan_at,
                "updated_at": datetime.now(timezone.utc).isoformat()}, on_conflict="singleton_id")
            return True
        except Exception:
            return False

    async def latest_monitoring_snapshot(self) -> dict[str, Any]:
        rows = await self.db.select("engine_monitoring_state", columns="snapshot,scan_count,last_successful_scan_at,updated_at",
            filters={"singleton_id": "eq.1"}, limit=1)
        return rows[0] if rows else {"snapshot": {"status": "NOT_SCANNED"}, "scan_count": 0,
            "last_successful_scan_at": None, "updated_at": None}

    async def demo_trade_audit(self, *, idempotency_key: str, symbol: str, side: str, candidate_id: str | None,
                               execution_status: str, config_version: int | None,
                               decision_snapshot: dict[str, Any]) -> bool:
        """Persist exact config and decision evidence for a protected Demo entry."""
        try:
            await self.db.upsert("demo_trade_audit", {"idempotency_key": idempotency_key, "symbol": symbol.upper(),
                "side": side.upper(), "candidate_id": candidate_id, "execution_status": execution_status,
                "config_version": config_version, "decision_snapshot": decision_snapshot,
                "updated_at": datetime.now(timezone.utc).isoformat()}, on_conflict="idempotency_key")
            return True
        except Exception:
            return False

    async def decision(self, symbol: str, decision: str, *, score: float | None = None,
                      layers: dict[str, Any] | list[Any] | None = None,
                      rationale: dict[str, Any] | list[Any] | None = None,
                      market_context: dict[str, Any] | None = None) -> Any:
        return await self.db.insert("decision_logs", {
            "symbol": symbol.upper(),
            "decision": decision,
            "final_score": score,
            "layer_results": layers or {},
            "rationale": rationale or {},
            "market_context": market_context or {},
        }, returning=True)

    async def signal(self, symbol: str, side: str, signal_type: str, *, confidence: float | None = None,
                    status: str = "candidate", data: dict[str, Any] | None = None,
                    decision_log_id: str | None = None) -> Any:
        return await self.db.insert("trade_signals", {
            "decision_log_id": decision_log_id,
            "symbol": symbol.upper(),
            "side": side,
            "signal_type": signal_type,
            "confidence": confidence,
            "status": status,
            "signal_data": data or {},
        }, returning=True)

    async def order(self, symbol: str, side: str, quantity: float, status: str, *,
                   order_type: str = "paper_market", price: float | None = None,
                   client_order_id: str | None = None, signal_id: str | None = None,
                   response: dict[str, Any] | None = None) -> Any:
        return await self.db.insert("orders", {
            "signal_id": signal_id,
            "client_order_id": client_order_id,
            "symbol": symbol.upper(),
            "side": side,
            "order_type": order_type,
            "quantity": quantity,
            "price": price,
            "status": status,
            "exchange_response": response or {"execution_mode": "PAPER"},
        }, returning=True)

    async def position(self, symbol: str, side: str, quantity: float, status: str, *,
                     entry_price: float | None = None, mark_price: float | None = None,
                     stop_loss: float | None = None, take_profit: float | None = None,
                     trailing_stop: float | None = None, trailing_take_profit: float | None = None,
                     data: dict[str, Any] | None = None) -> Any:
        return await self.db.insert("positions", {
            "symbol": symbol.upper(), "side": side, "quantity": quantity,
            "entry_price": entry_price, "mark_price": mark_price,
            "stop_loss": stop_loss, "take_profit": take_profit,
            "trailing_stop_price": trailing_stop,
            "trailing_take_profit_price": trailing_take_profit,
            "status": status, "position_data": data or {},
        }, returning=True)

    async def risk_event(self, event_type: str, *, symbol: str | None = None,
                         position_id: str | None = None, previous: float | None = None,
                         new: float | None = None, details: dict[str, Any] | None = None) -> bool:
        try:
            await self.db.insert("risk_events", {
                "position_id": position_id, "symbol": symbol,
                "event_type": event_type, "previous_value": previous,
                "new_value": new, "details": details or {},
            })
            return True
        except Exception:
            return False

    async def closed_trade(self, symbol: str, side: str, quantity: float, *,
                          entry_price: float | None = None, exit_price: float | None = None,
                          realized_pnl: float | None = None, fees: float | None = None,
                          exit_reason: str | None = None, position_id: str | None = None,
                          trade_data: dict[str, Any] | None = None) -> Any:
        return await self.db.insert("trade_history", {
            "position_id": position_id, "symbol": symbol.upper(), "side": side,
            "quantity": quantity, "entry_price": entry_price, "exit_price": exit_price,
            "realized_pnl": realized_pnl, "fees": fees, "exit_reason": exit_reason,
            "trade_data": trade_data or {},
        }, returning=True)

    async def market_snapshot(self, symbol: str, venue: str, snapshot_type: str,
                             payload: dict[str, Any]) -> bool:
        try:
            await self.db.insert("market_snapshots", {
                "symbol": symbol.upper(), "venue": venue, "snapshot_type": snapshot_type,
                "payload": payload,
            })
            return True
        except Exception:
            return False

    async def metrics(self, window: str, payload: dict[str, Any]) -> bool:
        try:
            await self.db.insert("performance_metrics", {
                "metric_window": window, "metrics": payload,
            })
            return True
        except Exception:
            return False



    async def save_independent_flow_config(self, *, watchlist: list[str], margin_usdt: float, leverage: int) -> None:
        await self.db.upsert("independent_flow_config", {
            "singleton_id": 1, "watchlist": watchlist, "margin_usdt": margin_usdt,
            "leverage": leverage, "updated_at": datetime.now(timezone.utc).isoformat(),
        }, on_conflict="singleton_id")

    async def load_independent_flow_config(self) -> dict[str, Any] | None:
        rows = await self.db.select("independent_flow_config",
            columns="watchlist,margin_usdt,leverage,updated_at",
            filters={"singleton_id": "eq.1"}, limit=1)
        return rows[0] if rows else None

    async def record_independent_flow_event(self, *, event_id: str, event_type: str,
            symbol: str, side: str, order_id: str | None = None,
            metadata: dict[str, Any] | None = None) -> None:
        await self.db.upsert("independent_flow_events", {
            "event_id": event_id, "event_type": event_type, "symbol": symbol.upper(),
            "side": side.upper(), "order_id": order_id,
            "occurred_at": datetime.now(timezone.utc).isoformat(), "metadata": metadata or {},
        }, on_conflict="event_id")

    async def save_independent_flow_position(self, *, order_id: str, symbol: str,
            side: str, quantity: float, entry_price: float | None,
            metadata: dict[str, Any] | None = None) -> None:
        await self.db.upsert("independent_flow_positions", {
            "order_id": str(order_id), "symbol": symbol.upper(), "side": side.upper(),
            "quantity": quantity, "entry_price": entry_price, "status": "ACTIVE",
            "closed_at": None, "close_reason": None, "metadata": metadata or {},
        }, on_conflict="order_id")

    async def persist_independent_flow_fill(self, *, order_id: str, event_id: str,
            symbol: str, side: str, quantity: float, entry_price: float,
            metadata: dict[str, Any] | None = None) -> None:
        """Atomically persist a confirmed fill and its execution event."""
        await self.db._request("POST", "rpc/persist_independent_flow_fill", payload={
            "p_order_id": str(order_id), "p_event_id": str(event_id),
            "p_symbol": symbol.upper(), "p_side": side.upper(),
            "p_quantity": quantity, "p_entry_price": entry_price,
            "p_metadata": metadata or {},
        })

    async def save_independent_flow_exit_state(self, *, order_id: str, exit_state: dict[str, Any]) -> bool:
        """Durably merge Flow exit/protection state without overwriting entry metadata."""
        try:
            rows = await self.db.select("independent_flow_positions", columns="metadata,status", filters={"order_id": f"eq.{order_id}"}, limit=1)
            if not rows or str(rows[0].get("status") or "").upper() != "ACTIVE":
                return False
            prior = rows[0].get("metadata") or {}
            if not isinstance(prior, dict):
                prior = {"legacy_metadata": prior}
            merged = {**prior, "flow_exit_state": exit_state}
            updated = await self.db.update("independent_flow_positions", {"metadata": merged}, filters={"order_id": f"eq.{order_id}", "status": "eq.ACTIVE"}, returning=True)
            return bool(updated)
        except Exception:
            return False

    async def close_independent_flow_position(self, *, order_id: str,
            reason: str = "EXCHANGE_EXTERNAL_CLOSE_UNKNOWN",
            exit_metadata: dict[str, Any] | None = None) -> bool:
        """Persist the actual exit cause and evidence without erasing entry metadata."""
        rows = await self.db.select(
            "independent_flow_positions", columns="metadata,status",
            filters={"order_id": f"eq.{order_id}"}, limit=1,
        )
        if not rows or str(rows[0].get("status") or "").upper() != "ACTIVE":
            return False
        metadata = rows[0].get("metadata") or {}
        if not isinstance(metadata, dict):
            metadata = {"legacy_metadata": metadata}
        metadata = {**metadata, **(exit_metadata or {})}
        updated = await self.db.update("independent_flow_positions", {
            "status": "CLOSED", "closed_at": datetime.now(timezone.utc).isoformat(),
            "close_reason": str(reason or "UNKNOWN")[:120], "metadata": metadata,
        }, filters={"order_id": f"eq.{order_id}", "status": "eq.ACTIVE"}, returning=True)
        return bool(updated)

    async def independent_flow_exit_reason_breakdown(self, start_at: str, end_at: str) -> list[dict[str, Any]]:
        """Return persisted Flow exit reasons for the requested closed-at window."""
        rows = await self.db.select(
            "independent_flow_positions",
            columns="close_reason,closed_at,metadata,symbol,side",
            filters={"status": "eq.CLOSED", "closed_at": f"gte.{start_at}",
                     "and": f"(closed_at.lt.{end_at})"},
            limit=5000,
            order="closed_at.desc",
        )
        counts: dict[str, int] = {}
        for row in rows or []:
            reason = str(row.get("close_reason") or "UNKNOWN").upper()
            counts[reason] = counts.get(reason, 0) + 1
        return [{"exit_reason": reason, "count": count,
                 "percentage": round(count * 100 / max(len(rows or []), 1), 2)}
                for reason, count in sorted(counts.items(), key=lambda item: (-item[1], item[0]))]

    async def load_independent_flow_active_positions(self) -> list[dict[str, Any]]:
        return await self.db.select("independent_flow_positions",
            columns="order_id,symbol,side,quantity,entry_price,opened_at,metadata",
            filters={"status": "eq.ACTIVE"}, limit=500, order="opened_at.asc")

    async def independent_flow_opportunity_outcomes(self, start_at: str, end_at: str, limit: int = 50) -> list[dict[str, Any]]:
        return await self.db.select(
            "independent_flow_events",
            columns="event_id,event_type,symbol,side,occurred_at,order_id,metadata",
            filters={
                "occurred_at": f"gte.{start_at}",
                "and": f"(occurred_at.lt.{end_at},event_type.in.(SKIPPED,REJECTED))",
            },
            limit=max(1, min(int(limit), 100)),
            order="occurred_at.desc",
        )

    async def independent_flow_metrics(self, start_at: str, end_at: str) -> dict[str, Any]:
        counts = await self.db._request(
            "POST", "rpc/independent_flow_metrics_range",
            payload={"p_start_at": start_at, "p_end_at": end_at},
        )
        active = await self.load_independent_flow_active_positions()
        return {**(counts or {}), "active": len(active)}

    async def independent_flow_metrics_24h(self) -> dict[str, Any]:
        from datetime import timedelta
        end_at = datetime.now(timezone.utc)
        start_at = end_at - timedelta(hours=24)
        counts = await self.independent_flow_metrics(start_at.isoformat(), end_at.isoformat())
        return {**counts, "window": "24h"}

    async def save_momentum_survival_sample(self, sample: dict[str, Any]) -> bool:
        """Persist one directional Stage 3 origin; never called from the execution path."""
        if not isinstance(sample, dict) or not sample.get("id"):
            return False
        try:
            payload = {
                "id": sample["id"],
                "symbol": str(sample.get("symbol", "")).upper(),
                "side": str(sample.get("side", "")).upper(),
                "observed_at_ms": int(sample["observed_at_ms"]),
                "origin_price": sample.get("origin_price"),
                "feature_vector": sample.get("feature_vector") or {},
                "decision_snapshot": sample.get("decision_snapshot") or {},
                "market_evidence": sample.get("market_evidence") or {},
                "label_status": str(sample.get("label_status", "PENDING")),
                "stage4_status": str(sample.get("stage4_status", "NOT_ATTEMPTED")),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            if payload["label_status"] == "PENDING" and (
                not payload["symbol"] or payload["side"] not in {"BUY", "SELL"}
                or payload["origin_price"] is None
            ):
                return False
            await self.db.insert("momentum_survival_samples", payload)
            return True
        except Exception:
            return False

    async def complete_momentum_survival_sample(self, sample: dict[str, Any]) -> bool:
        """Persist completed forward labels or an explicit incomplete-path outcome."""
        if not isinstance(sample, dict) or not sample.get("id"):
            return False
        status = str(sample.get("label_status", "")).upper()
        if status not in {"COMPLETE", "INCOMPLETE_GAP"}:
            return False
        payload = {
            "label_status": status,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        if status == "COMPLETE":
            payload["labels"] = sample.get("labels") or {}
            payload["labelled_at_ms"] = int(sample.get("labelled_at_ms") or 0)
        try:
            rows = await self.db.update(
                "momentum_survival_samples", payload,
                filters={"id": f"eq.{sample['id']}", "label_status": "eq.PENDING"},
                returning=True,
            )
            return bool(rows)
        except Exception:
            return False

    async def mark_interrupted_momentum_survival_samples(self) -> int:
        """Close PENDING origins after restart because their in-memory forward paths were lost."""
        try:
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            rows = await self.db.update(
                "momentum_survival_samples",
                {
                    "label_status": "INCOMPLETE_GAP",
                    "labelled_at_ms": now_ms,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
                filters={"label_status": "eq.PENDING"},
                returning=True,
            )
            return len(rows or [])
        except Exception:
            return -1

    async def load_momentum_survival_samples(self, symbol: str, limit: int = 500) -> list[dict[str, Any]] | None:
        """Load the newest completed, same-symbol examples for bounded model warm start."""
        try:
            rows = await self.db.select(
                "momentum_survival_samples",
                columns="id,symbol,side,observed_at_ms,origin_price,feature_vector,labels,label_status",
                filters={"symbol": f"eq.{str(symbol).upper()}", "label_status": "eq.COMPLETE"},
                limit=max(1, min(int(limit), 500)),
                order="observed_at_ms.desc",
            )
            return rows if isinstance(rows, list) else []
        except Exception:
            return None


    async def enqueue_momentum_survival_stage4_outcome(self, item: dict[str, Any]) -> bool:
        """Durably stage one Stage 4 outcome for idempotent delivery to its sample."""
        if not isinstance(item, dict) or not item.get("sample_id"):
            return False
        sample_id = str(item["sample_id"])
        try:
            await self.db.upsert(
                "momentum_survival_stage4_outbox",
                {
                    "sample_id": sample_id,
                    "status": str(item.get("status") or "UNKNOWN")[:64],
                    "outcome": item.get("outcome") or {},
                    "delivery_status": "PENDING",
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
                on_conflict="sample_id",
            )
            return True
        except Exception:
            return False

    async def load_pending_momentum_survival_stage4_outcomes(self, limit: int = 100) -> list[dict[str, Any]] | None:
        """Recover undelivered Stage 4 audit records after a process restart."""
        try:
            rows = await self.db.select(
                "momentum_survival_stage4_outbox",
                columns="sample_id,status,outcome,delivery_status",
                filters={"delivery_status": "eq.PENDING"},
                limit=max(1, min(int(limit), 500)),
                order="created_at.asc",
            )
            return rows if isinstance(rows, list) else []
        except Exception:
            return None

    async def mark_momentum_survival_stage4_outcome_delivered(self, sample_id: str) -> bool:
        if not sample_id:
            return False
        try:
            rows = await self.db.update(
                "momentum_survival_stage4_outbox",
                {"delivery_status": "DELIVERED", "delivered_at": datetime.now(timezone.utc).isoformat(),
                 "updated_at": datetime.now(timezone.utc).isoformat()},
                filters={"sample_id": f"eq.{sample_id}"},
                returning=True,
            )
            return bool(rows)
        except Exception:
            return False

    async def update_momentum_survival_stage4_outcome(self, sample_id: str, status: str,
                                                       outcome: dict[str, Any] | None = None) -> bool:
        """Attach the actual Stage 4 disposition to its originating research sample."""
        if not sample_id:
            return False
        try:
            rows = await self.db.update(
                "momentum_survival_samples",
                {"stage4_status": str(status or "UNKNOWN")[:64],
                 "stage4_outcome": outcome or {},
                 "updated_at": datetime.now(timezone.utc).isoformat()},
                filters={"id": f"eq.{sample_id}"},
                returning=True,
            )
            return bool(rows)
        except Exception:
            return False


    async def load_recent_momentum_survival_samples(self, limit: int = 500) -> list[dict[str, Any]] | None:
        """Load a bounded cross-symbol cohort for cold-start fallback."""
        try:
            rows = await self.db.select(
                "momentum_survival_samples",
                columns="id,symbol,side,observed_at_ms,origin_price,feature_vector,labels,label_status",
                filters={"label_status": "eq.COMPLETE"},
                limit=max(1, min(int(limit), 500)),
                order="observed_at_ms.desc",
            )
            return rows if isinstance(rows, list) else []
        except Exception:
            return None



class ResilientIndependentFlowRepository:
    """Use Supabase when healthy; fall back to process memory for Flow telemetry/state.

    This adapter deliberately covers only Independent Flow operational persistence.
    It does not replace the durable Stage 6.1 PostgreSQL risk ledger or relax its
    fail-closed execution requirements. Memory mode is sticky until process restart
    so a recovering database cannot silently split one running session across stores.
    """

    _FLOW_METHODS = {
        "save_independent_flow_config", "load_independent_flow_config",
        "record_independent_flow_event", "save_independent_flow_position",
        "persist_independent_flow_fill", "save_independent_flow_exit_state",
        "close_independent_flow_position", "load_independent_flow_active_positions",
        "independent_flow_metrics_24h", "independent_flow_metrics",
        "independent_flow_exit_reason_breakdown", "independent_flow_opportunity_outcomes",
    }

    def __init__(self, primary: OrderFlowRepository):
        self.primary = primary
        self.memory = InMemoryStrategyStore()
        self._memory_mode = False
        self.fallback_reason = None

    @property
    def persistence_status(self) -> str:
        return "VOLATILE_MEMORY" if self._memory_mode else "SUPABASE"

    def _activate_memory(self, exc: Exception | None = None) -> None:
        if not self._memory_mode:
            self._memory_mode = True
            self.fallback_reason = (
                f"{type(exc).__name__}: {str(exc)[:160]}" if exc
                else str(getattr(self.primary.db, "last_error", None) or "SUPABASE_UNAVAILABLE")
            )
            import logging
            logging.getLogger(__name__).warning(
                "Independent Flow switched to process-memory persistence: %s",
                self.fallback_reason,
            )

    def __getattr__(self, name: str):
        if name not in self._FLOW_METHODS:
            return getattr(self.primary, name)

        async def resilient_call(*args, **kwargs):
            if self._memory_mode:
                return await getattr(self.memory, name)(*args, **kwargs)
            try:
                result = await getattr(self.primary, name)(*args, **kwargs)
                # Some repository methods intentionally return False rather than
                # propagating storage errors. The client records connection health.
                if not bool(getattr(self.primary.db, "connected", True)):
                    self._activate_memory()
                    return await getattr(self.memory, name)(*args, **kwargs)
                return result
            except Exception as exc:
                self._activate_memory(exc)
                return await getattr(self.memory, name)(*args, **kwargs)

        return resilient_call


repository = ResilientIndependentFlowRepository(OrderFlowRepository())
