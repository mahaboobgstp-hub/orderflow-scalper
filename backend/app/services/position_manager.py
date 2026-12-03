"""Stage 6.5 simulated position lifecycle, partial exits and trailing protection."""
from __future__ import annotations

import copy
import hashlib
import json
import math
import time
from typing import Any


def _num(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


class PositionManager:
    """Tracks simulated positions only; never submits or modifies exchange orders."""

    def __init__(self, config: dict[str, Any] | None = None, store=None):
        cfg = dict(config or {})
        self.store = store
        self.break_even_activation_pct = _num(cfg.get("break_even_activation_pct", 0.8))
        self.break_even_offset_pct = _num(cfg.get("break_even_offset_pct", 0.05))
        self.trailing_activation_pct = _num(cfg.get("trailing_activation_pct", 1.0))
        self.trailing_distance_pct = _num(cfg.get("trailing_distance_pct", 0.5))
        self.retracement_alert_pct = _num(cfg.get("retracement_alert_pct", 0.75))
        self.taker_fee_rate = _num(cfg.get("taker_fee_rate", 0.0004))
        self.max_quote_age_ms = int(cfg.get("max_quote_age_ms", 1500))
        values = (
            self.break_even_activation_pct, self.break_even_offset_pct,
            self.trailing_activation_pct, self.trailing_distance_pct,
            self.retracement_alert_pct, self.taker_fee_rate,
        )
        if any(v is None for v in values):
            raise ValueError("Position-management configuration must be finite.")
        if not 0 <= self.break_even_offset_pct < self.break_even_activation_pct < 50:
            raise ValueError("Break-even offset/activation configuration is invalid.")
        if not 0 < self.trailing_activation_pct < 50 or not 0 < self.trailing_distance_pct < 50:
            raise ValueError("Trailing activation and distance must be between 0 and 50.")
        if not 0 < self.retracement_alert_pct < 100 or not 0 <= self.taker_fee_rate <= 0.05:
            raise ValueError("Retracement or taker fee configuration is invalid.")
        if self.max_quote_age_ms < 1:
            raise ValueError("max_quote_age_ms must be positive.")
        self.positions: dict[str, dict[str, Any]] = {}
        if self.store is not None:
            try:
                loaded = self.store.load_simulated_positions()
                latest: dict[str, dict[str, Any]] = {}
                for row in loaded:
                    if not isinstance(row, dict) or not row.get("symbol"):
                        continue
                    symbol = str(row["symbol"]).upper()
                    previous = latest.get(symbol)
                    if previous is None or int(row.get("updated_at_ms", 0)) >= int(previous.get("updated_at_ms", 0)):
                        latest[symbol] = row
                if not self.restore({"version":1,"mode":"PAPER_ONLY","positions":latest}):
                    raise ValueError("Durable simulated position snapshot failed validation.")
            except Exception as exc:
                raise ValueError("Durable simulated position storage is unavailable; position management fails closed.") from exc

    def _persist(self, position: dict[str, Any], *, expected_updated_ms: int | None = None) -> None:
        if self.store is not None:
            try:
                self.store.save_simulated_position(copy.deepcopy(position), expected_updated_ms=expected_updated_ms)
            except Exception as exc:
                raise ValueError("Durable simulated position persistence failed; position update was not accepted.") from exc

    def _refresh(self, symbol: str) -> None:
        if self.store is None:
            return
        try:
            rows = self.store.load_simulated_positions()
            latest = None
            for row in rows:
                if isinstance(row, dict) and str(row.get("symbol", "")).upper() == symbol:
                    if latest is None or int(row.get("updated_at_ms", 0)) >= int(latest.get("updated_at_ms", 0)):
                        latest = row
            if latest is not None:
                current = self.positions.get(symbol)
                if current is None or int(latest.get("updated_at_ms", 0)) >= int(current.get("updated_at_ms", 0)):
                    self.positions[symbol] = copy.deepcopy(latest)
        except Exception as exc:
            raise ValueError("Durable simulated position refresh failed; position operation is blocked.") from exc

    def status(self) -> dict[str, Any]:
        return {
            "stage": "6.5",
            "engine": "simulated_position_manager",
            "mode": "PAPER_ONLY",
            "durable_storage_configured": self.store is not None,
            "durable_storage_ready": self.store is not None,
            "open_positions": sum(1 for p in self.positions.values() if p["status"] == "OPEN_SIMULATED"),
            "closed_positions": sum(1 for p in self.positions.values() if p["status"] == "CLOSED_SIMULATED"),
            "positions": [copy.deepcopy(p) for p in self.positions.values()],
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    def open_position(self, entry_fill: dict[str, Any], protection_plan: dict[str, Any], *, now_ms: int | None = None) -> dict[str, Any]:
        if not isinstance(entry_fill, dict) or entry_fill.get("status") != "SIMULATED_FILL" or entry_fill.get("mode") != "PAPER_ONLY":
            raise ValueError("A valid Stage 6.3 simulated fill is required.")
        if entry_fill.get("exchange_order_submission") is not False or entry_fill.get("paper_order_submission") is not False:
            raise ValueError("Entry fill crossed the no-order execution boundary.")
        if not isinstance(protection_plan, dict) or protection_plan.get("status") != "PLANNED" or protection_plan.get("mode") != "PAPER_ONLY":
            raise ValueError("A complete Stage 6.4 protective plan is required.")
        if protection_plan.get("exchange_order_submission") is not False or protection_plan.get("paper_order_submission") is not False:
            raise ValueError("Protective plan crossed the no-order execution boundary.")
        symbol = str(entry_fill.get("symbol", "")).upper()
        side = str(entry_fill.get("side", "")).upper()
        entry = _num(entry_fill.get("fill_price"))
        quantity = _num(entry_fill.get("quantity_filled"))
        stop = _num(protection_plan.get("stop_loss_price"))
        tp = _num(protection_plan.get("take_profit_price"))
        plan_qty = _num(protection_plan.get("quantity"))
        entry_fee = _num(entry_fill.get("fee", 0))
        if not symbol or side not in ("BUY", "SELL") or entry is None or entry <= 0 or quantity is None or quantity <= 0:
            raise ValueError("Entry fill fields are invalid.")
        if plan_qty is None or abs(plan_qty - quantity) > max(1e-12, quantity * 1e-9):
            raise ValueError("Protective quantity must exactly match simulated fill quantity.")
        if stop is None or tp is None or entry_fee is None or entry_fee < 0:
            raise ValueError("Protective levels or entry fee are invalid.")
        position_side = "LONG" if side == "BUY" else "SHORT"
        if (position_side == "LONG" and not stop < entry < tp) or (position_side == "SHORT" and not tp < entry < stop):
            raise ValueError("Protective levels are not on the correct side of entry.")
        if protection_plan.get("symbol") and str(protection_plan["symbol"]).upper() != symbol:
            raise ValueError("Entry and protective plan symbols do not match.")
        position_id = "p65_" + hashlib.sha256(
            f"{entry_fill.get('simulation_id')}:{protection_plan.get('protection_id')}".encode()
        ).hexdigest()[:28]
        self._refresh(symbol)
        existing = self.positions.get(symbol)
        if existing and existing["position_id"] == position_id:
            if existing["quantity"] == quantity and existing["entry_price"] == entry:
                return {"status": "UNCHANGED", "position": copy.deepcopy(existing), "mode": "PAPER_ONLY"}
            raise ValueError("Position identity was reused with conflicting entry data.")
        if existing and existing["status"] == "OPEN_SIMULATED":
            raise ValueError("An open simulated position already exists for this symbol.")
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        if existing is not None:
            now = max(now, int(existing.get("updated_at_ms", 0)) + 1)
        position = {
            "position_id": position_id,
            "symbol": symbol,
            "side": position_side,
            "entry_price": entry,
            "quantity": quantity,
            "remaining_quantity": quantity,
            "closed_quantity": 0.0,
            "stop_loss_price": stop,
            "take_profit_price": tp,
            "entry_fee_total": entry_fee,
            "entry_fee_remaining": entry_fee,
            "realized_net_pnl": 0.0,
            "best_price": entry,
            "worst_price": entry,
            "break_even_active": False,
            "trailing_active": False,
            "retracement_pct": 0.0,
            "retracement_alert": False,
            "opened_at_ms": now,
            "updated_at_ms": now,
            "exit_events": [],
            "status": "OPEN_SIMULATED",
            "mode": "PAPER_ONLY",
        }
        previous = self.positions.get(symbol)
        self.positions[symbol] = position
        try:
            self._persist(position)
        except Exception:
            if previous is None:
                self.positions.pop(symbol, None)
            else:
                self.positions[symbol] = previous
            raise
        return {"status": "OPENED_SIMULATED", "position": copy.deepcopy(position), "mode": "PAPER_ONLY"}

    def mark(self, symbol: str, quote: dict[str, Any], *, now_ms: int | None = None) -> dict[str, Any]:
        key = str(symbol or "").upper()
        self._refresh(key)
        position = self.positions.get(key)
        if position is None or position["status"] != "OPEN_SIMULATED":
            raise ValueError("No open simulated position for symbol.")
        original = copy.deepcopy(position)
        if not isinstance(quote, dict) or quote.get("synchronized") is not True or quote.get("stale") is not False or quote.get("integrity_error") is True:
            raise ValueError("Position mark requires a synchronized, fresh, valid quote.")
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        now = max(now, original["updated_at_ms"] + 1)
        event_ms = _num(quote.get("event_time_ms"))
        bid = _num(quote.get("bid_price"))
        ask = _num(quote.get("ask_price"))
        if event_ms is None or event_ms > now or now - int(event_ms) > self.max_quote_age_ms:
            raise ValueError("Position quote is stale or future-dated.")
        if bid is None or ask is None or bid <= 0 or ask < bid:
            raise ValueError("Position quote bid/ask is invalid.")
        mark_price = (bid + ask) / 2
        side = position["side"]
        entry = position["entry_price"]
        if side == "LONG":
            position["best_price"] = max(position["best_price"], mark_price)
            position["worst_price"] = min(position["worst_price"], mark_price)
            favorable_pct = (position["best_price"] - entry) / entry * 100
            retracement = max(0.0, (position["best_price"] - mark_price) / position["best_price"] * 100)
        else:
            position["best_price"] = min(position["best_price"], mark_price)
            position["worst_price"] = max(position["worst_price"], mark_price)
            favorable_pct = (entry - position["best_price"]) / entry * 100
            retracement = max(0.0, (mark_price - position["best_price"]) / position["best_price"] * 100)

        if favorable_pct >= self.break_even_activation_pct:
            position["break_even_active"] = True
            be = entry * (1 + self.break_even_offset_pct / 100 if side == "LONG" else 1 - self.break_even_offset_pct / 100)
            if (side == "LONG" and be > position["stop_loss_price"]) or (side == "SHORT" and be < position["stop_loss_price"]):
                position["stop_loss_price"] = be
        if favorable_pct >= self.trailing_activation_pct:
            position["trailing_active"] = True
            trail = position["best_price"] * (1 - self.trailing_distance_pct / 100 if side == "LONG" else 1 + self.trailing_distance_pct / 100)
            if (side == "LONG" and trail > position["stop_loss_price"]) or (side == "SHORT" and trail < position["stop_loss_price"]):
                position["stop_loss_price"] = trail
        position["retracement_pct"] = retracement
        position["retracement_alert"] = retracement >= self.retracement_alert_pct
        position["updated_at_ms"] = now
        try:
            self._persist(position, expected_updated_ms=original["updated_at_ms"])
        except Exception:
            self.positions[key] = original
            raise
        return {
            "status": "MARKED",
            "mark_price": mark_price,
            "favorable_move_pct": favorable_pct,
            "position": copy.deepcopy(position),
            "mode": "PAPER_ONLY",
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    def apply_partial_exit(self, symbol: str, *, exit_id: str, quantity: Any, exit_price: Any, now_ms: int | None = None) -> dict[str, Any]:
        key = str(symbol or "").upper()
        self._refresh(key)
        position = self.positions.get(key)
        if position is None or position["status"] != "OPEN_SIMULATED":
            raise ValueError("No open simulated position for symbol.")
        event_id = str(exit_id or "").strip()
        qty = _num(quantity)
        price = _num(exit_price)
        if not event_id or len(event_id) > 120 or qty is None or qty <= 0 or price is None or price <= 0:
            raise ValueError("Exit ID, quantity and exit price must be valid.")
        original = copy.deepcopy(position)
        for event in position["exit_events"]:
            if event["exit_id"] == event_id:
                if abs(event["quantity"] - qty) < 1e-12 and abs(event["exit_price"] - price) < 1e-12:
                    return {"status": "UNCHANGED", "exit": copy.deepcopy(event), "position": copy.deepcopy(position)}
                raise ValueError("Exit ID was reused with conflicting data.")
        remaining = position["remaining_quantity"]
        if qty > remaining + max(1e-12, remaining * 1e-9):
            raise ValueError("Partial exit quantity exceeds remaining position quantity.")
        qty = min(qty, remaining)
        side_sign = 1 if position["side"] == "LONG" else -1
        gross = (price - position["entry_price"]) * qty * side_sign
        entry_fee_alloc = position["entry_fee_total"] * qty / position["quantity"]
        exit_fee = qty * price * self.taker_fee_rate
        net = gross - entry_fee_alloc - exit_fee
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        now = max(now, original["updated_at_ms"] + 1)
        event = {
            "exit_id": event_id,
            "quantity": qty,
            "exit_price": price,
            "gross_pnl": gross,
            "entry_fee_allocated": entry_fee_alloc,
            "exit_fee": exit_fee,
            "net_pnl": net,
            "closed_at_ms": now,
        }
        position["exit_events"].append(event)
        position["closed_quantity"] += qty
        position["remaining_quantity"] = max(0.0, remaining - qty)
        position["realized_net_pnl"] += net
        position["entry_fee_remaining"] = max(0.0, position["entry_fee_total"] * position["remaining_quantity"] / position["quantity"])
        if position["remaining_quantity"] <= max(1e-12, position["quantity"] * 1e-9):
            position["remaining_quantity"] = 0.0
            position["status"] = "CLOSED_SIMULATED"
        position["updated_at_ms"] = now
        try:
            self._persist(position, expected_updated_ms=original["updated_at_ms"])
        except Exception:
            self.positions[key] = original
            raise
        return {"status": "PARTIALLY_CLOSED" if position["status"] == "OPEN_SIMULATED" else "CLOSED_SIMULATED",
                "exit": copy.deepcopy(event), "position": copy.deepcopy(position), "mode": "PAPER_ONLY",
                "exchange_order_submission": False, "paper_order_submission": False, "live_execution_enabled": False}

    def snapshot(self) -> dict[str, Any]:
        return {"version": 1, "mode": "PAPER_ONLY", "positions": copy.deepcopy(self.positions)}

    def restore(self, snapshot: dict[str, Any]) -> bool:
        if not isinstance(snapshot, dict) or snapshot.get("version") != 1 or snapshot.get("mode") != "PAPER_ONLY":
            return False
        rows = snapshot.get("positions")
        if not isinstance(rows, dict):
            return False
        validated: dict[str, dict[str, Any]] = {}
        for symbol, raw in rows.items():
            if not isinstance(raw, dict) or raw.get("symbol") != symbol or raw.get("mode") != "PAPER_ONLY":
                return False
            side = raw.get("side")
            if side not in ("LONG", "SHORT") or raw.get("status") not in ("OPEN_SIMULATED", "CLOSED_SIMULATED"):
                return False
            for field in ("entry_price", "quantity", "remaining_quantity", "closed_quantity", "stop_loss_price", "take_profit_price", "best_price", "worst_price", "entry_fee_total", "entry_fee_remaining", "realized_net_pnl"):
                if _num(raw.get(field)) is None:
                    return False
            if raw["entry_price"] <= 0 or raw["quantity"] <= 0 or not 0 <= raw["remaining_quantity"] <= raw["quantity"] or raw["closed_quantity"] < 0 or raw["closed_quantity"] > raw["quantity"]:
                return False
            # A break-even or trailing stop may legitimately cross the entry
            # price; it must remain below the long TP or above the short TP.
            if side == "LONG" and not raw["stop_loss_price"] < raw["take_profit_price"]:
                return False
            if side == "SHORT" and not raw["take_profit_price"] < raw["stop_loss_price"]:
                return False
            if not isinstance(raw.get("exit_events"), list):
                return False
            validated[str(symbol)] = copy.deepcopy(raw)
        self.positions = validated
        return True
