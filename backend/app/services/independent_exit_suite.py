"""Independent, engine-agnostic trade exit mechanisms and research ledger.

This package has no imports from Flow or Five-Equation engines. It evaluates
caller-supplied position/market snapshots and returns close intents; exchange
execution is deliberately delegated to a separately registered adapter.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from math import exp, isfinite
from threading import RLock
from time import time
from typing import Any, Callable
import uuid


MECHANISMS = ("time", "percentage", "momentum", "ledger")


def _positive(value: Any, name: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{name} must be a positive finite number") from exc
    if not isfinite(number) or number <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return number


def _side(value: str) -> str:
    result = str(value or "").upper()
    if result not in {"BUY", "SELL"}:
        raise ValueError("side must be BUY or SELL")
    return result


@dataclass
class Position:
    trade_id: str
    symbol: str
    side: str
    entry_price: float
    quantity: float
    take_profit: float
    stop_loss: float
    entered_at_ms: int
    metadata: dict[str, Any] = field(default_factory=dict)


class IndependentExitSuite:
    """Independent plugin registry, evaluators and in-memory research ledger."""

    def __init__(self, close_adapter: Callable[[dict[str, Any]], Any] | None = None):
        self._lock = RLock()
        self._close_adapter = close_adapter
        self._config = {
            "time": {"enabled": False, "duration_seconds": 10.0},
            "percentage": {"enabled": False, "target_progress_pct": 70.0},
            "momentum": {"enabled": False, "min_survival_probability": 0.35,
                         "reversal_hazard_threshold": 0.65, "persistence_samples": 3},
            "ledger": {"enabled": False, "capture_ticks": True},
        }
        self._positions: dict[str, Position] = {}
        self._ticks: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._decisions: list[dict[str, Any]] = []
        self._closed_intents: set[str] = set()
        self._active_ledger_run: dict[str, Any] | None = None
        self._ledger_runs: list[dict[str, Any]] = []

    def configure(self, mechanism: str, values: dict[str, Any]) -> dict[str, Any]:
        if mechanism not in MECHANISMS:
            raise ValueError("Unknown independent mechanism")
        with self._lock:
            current = dict(self._config[mechanism])
            if "enabled" in values:
                if not isinstance(values["enabled"], bool):
                    raise ValueError("enabled must be boolean")
                current["enabled"] = values["enabled"]
            if mechanism == "time" and "duration_seconds" in values:
                duration = _positive(values["duration_seconds"], "duration_seconds")
                if duration > 86400:
                    raise ValueError("duration_seconds cannot exceed 86400")
                current["duration_seconds"] = duration
            if mechanism == "percentage" and "target_progress_pct" in values:
                pct = float(values["target_progress_pct"])
                if not isfinite(pct) or not 1 <= pct <= 100:
                    raise ValueError("target_progress_pct must be between 1 and 100")
                current["target_progress_pct"] = pct
            if mechanism == "momentum":
                for key in ("min_survival_probability", "reversal_hazard_threshold"):
                    if key in values:
                        number = float(values[key])
                        if not isfinite(number) or not 0 <= number <= 1:
                            raise ValueError(f"{key} must be between 0 and 1")
                        current[key] = number
                if "persistence_samples" in values:
                    count = int(values["persistence_samples"])
                    if not 1 <= count <= 100:
                        raise ValueError("persistence_samples must be between 1 and 100")
                    current["persistence_samples"] = count
            if mechanism == "ledger" and "capture_ticks" in values:
                current["capture_ticks"] = bool(values["capture_ticks"])
            self._config[mechanism] = current
            return {"mechanism": mechanism, **current}

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {"mode": "INDEPENDENT_PLUGIN_SUITE", "storage": "IN_MEMORY",
                    "exchange_execution": "ADAPTER_REQUIRED",
                    "mechanisms": {key: dict(value) for key, value in self._config.items()},
                    "open_trades": len(self._positions), "ledger_trades": len(self._ticks)}

    def register_position(self, payload: dict[str, Any]) -> dict[str, Any]:
        trade_id = str(payload.get("trade_id") or uuid.uuid4().hex)
        symbol = str(payload.get("symbol") or "").upper()
        if not symbol.isalnum() or not symbol.endswith("USDT"):
            raise ValueError("symbol must be a valid USDT perpetual symbol")
        pos = Position(
            trade_id=trade_id, symbol=symbol, side=_side(payload.get("side")),
            entry_price=_positive(payload.get("entry_price"), "entry_price"),
            quantity=_positive(payload.get("quantity"), "quantity"),
            take_profit=_positive(payload.get("take_profit"), "take_profit"),
            stop_loss=_positive(payload.get("stop_loss"), "stop_loss"),
            entered_at_ms=int(payload.get("entered_at_ms") or time() * 1000),
            metadata=dict(payload.get("metadata") or {}),
        )
        if (pos.side == "BUY" and not pos.stop_loss < pos.entry_price < pos.take_profit) or (
            pos.side == "SELL" and not pos.take_profit < pos.entry_price < pos.stop_loss
        ):
            raise ValueError("TP and SL must bracket entry on the correct side")
        with self._lock:
            if trade_id in self._positions:
                raise ValueError("trade_id already registered")
            if self._active_ledger_run:
                pos.metadata["ledger_run_id"] = self._active_ledger_run["run_id"]
            self._positions[trade_id] = pos
            self._ticks[trade_id] = []
        return {"trade_id": trade_id, "status": "REGISTERED", "symbol": symbol}

    def _progress(self, pos: Position, price: float) -> float:
        distance = (pos.take_profit - pos.entry_price) if pos.side == "BUY" else (pos.entry_price - pos.take_profit)
        moved = (price - pos.entry_price) if pos.side == "BUY" else (pos.entry_price - price)
        return max(0.0, min(100.0, moved / distance * 100.0))

    @staticmethod
    def _momentum_model(pos: Position, observation: dict[str, Any]) -> dict[str, float]:
        """Use the five established model families as evidence inputs.

        Values are caller-estimated/model outputs, not fabricated from price.
        Queue survival and Hawkes evidence are represented as explicit inputs.
        """
        ofi = float(observation.get("ofi_aligned", 0.0))
        queue = float(observation.get("queue_survival", 0.5))
        markov = float(observation.get("markov_survival", 0.5))
        hazard = float(observation.get("reversal_hazard", 0.5))
        hawkes = float(observation.get("hawkes_aligned_intensity", 0.5))
        values = (ofi, queue, markov, hazard, hawkes)
        if any(not isfinite(x) for x in values):
            raise ValueError("momentum inputs must be finite")
        if any(x < 0 or x > 1 for x in (queue, markov, hazard, hawkes)):
            raise ValueError("probability/intensity inputs must be normalized to 0..1")
        # OFI alignment is normalized to 0..1 by the market-data adapter.
        if not 0 <= ofi <= 1:
            raise ValueError("ofi_aligned must be normalized to 0..1")
        survival = 0.25 * ofi + 0.15 * queue + 0.30 * markov + 0.30 * (1.0 - hazard)
        deterioration = 1.0 - survival
        return {"ofi_support": ofi, "queue_survival": queue, "markov_survival": markov,
                "reversal_hazard": hazard, "hawkes_aligned_intensity": hawkes,
                "combined_survival_probability": survival,
                "deterioration_score": deterioration}

    def observe(self, trade_id: str, observation: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            pos = self._positions.get(trade_id)
            if pos is None:
                raise ValueError("Unknown or closed trade_id")
            price = _positive(observation.get("price"), "price")
            captured = int(observation.get("timestamp_ms") or time() * 1000)
            tick = {"timestamp_ms": captured, "price": price,
                    "quantity": observation.get("quantity"),
                    "exchange_trade_id": observation.get("exchange_trade_id")}
            run_id = pos.metadata.get("ledger_run_id")
            if self._active_ledger_run and run_id == self._active_ledger_run["run_id"]:
                self._ticks[trade_id].append(tick)
            intents = []
            elapsed = max(0.0, (captured - pos.entered_at_ms) / 1000.0)
            if self._config["time"]["enabled"] and elapsed >= self._config["time"]["duration_seconds"]:
                intents.append(("TIME_LIMIT", {"elapsed_seconds": elapsed}))
            progress = self._progress(pos, price)
            if self._config["percentage"]["enabled"] and progress >= self._config["percentage"]["target_progress_pct"]:
                intents.append(("TARGET_PROGRESS", {"target_progress_pct": progress}))
            momentum = None
            if self._config["momentum"]["enabled"]:
                momentum = self._momentum_model(pos, observation)
                # Persistence is explicit: caller supplies consecutive confirmed
                # deterioration count. A single noisy sample cannot trigger exit.
                count = int(observation.get("deterioration_persistence_count", 0))
                cfg = self._config["momentum"]
                if (momentum["combined_survival_probability"] <= cfg["min_survival_probability"]
                    and momentum["reversal_hazard"] >= cfg["reversal_hazard_threshold"]
                    and count >= cfg["persistence_samples"]):
                    intents.append(("MOMENTUM_INVALIDATION", momentum))
            result = {"trade_id": trade_id, "symbol": pos.symbol, "price": price,
                      "elapsed_seconds": elapsed, "target_progress_pct": progress,
                      "momentum": momentum, "close_intents": []}
            if intents:
                # Deterministic arbitration: time limit, then explicit target
                # capture, then thesis invalidation. Each request is idempotent.
                reason, evidence = intents[0]
                if trade_id not in self._closed_intents:
                    intent = {"intent_id": uuid.uuid4().hex, "trade_id": trade_id,
                              "symbol": pos.symbol, "side": pos.side,
                              "quantity": pos.quantity, "reason": reason,
                              "evidence": evidence, "price_observed": price,
                              "created_at_ms": captured,
                              "execution_required": "BINANCE_REDUCE_ONLY_MARKET_CLOSE"}
                    self._closed_intents.add(trade_id)
                    self._decisions.append(intent)
                    result["close_intents"].append(intent)
            return result

    def mark_closed(self, trade_id: str, exit_price: float, exit_time_ms: int,
                    exchange_order_id: str | None = None) -> dict[str, Any]:
        with self._lock:
            pos = self._positions.pop(trade_id, None)
            if pos is None:
                raise ValueError("Unknown or already closed trade_id")
            record = {"trade_id": trade_id, "symbol": pos.symbol, "side": pos.side,
                      "entry_price": pos.entry_price, "exit_price": _positive(exit_price, "exit_price"),
                      "entry_time_ms": pos.entered_at_ms, "exit_time_ms": int(exit_time_ms),
                      "quantity": pos.quantity, "exchange_order_id": exchange_order_id,
                      "ledger_run_id": pos.metadata.get("ledger_run_id"),
                      "ticks": list(self._ticks.get(trade_id, [])),
                      "tick_count": len(self._ticks.get(trade_id, []))}
            self._ticks.pop(trade_id, None)
            self._closed_intents.discard(trade_id)
            self._decisions.append({"event": "TRADE_CLOSED", **record})
            return record

    def start_ledger_run(self) -> dict[str, Any]:
        with self._lock:
            if self._active_ledger_run:
                raise ValueError("A ledger recording run is already active")
            run = {"run_id": uuid.uuid4().hex, "started_at_ms": int(time() * 1000), "stopped_at_ms": None, "status": "RECORDING"}
            self._active_ledger_run = run
            self._ledger_runs.append(run)
            return dict(run)

    def stop_ledger_run(self) -> dict[str, Any]:
        with self._lock:
            if not self._active_ledger_run:
                return {"status": "NOT_RECORDING", "run": None}
            self._active_ledger_run["stopped_at_ms"] = int(time() * 1000)
            self._active_ledger_run["status"] = "FINALIZED"
            result = dict(self._active_ledger_run)
            self._active_ledger_run = None
            return {"status": "FINALIZED", "run": result}

    def ledger_runs(self) -> dict[str, Any]:
        with self._lock:
            return {"active_run": dict(self._active_ledger_run) if self._active_ledger_run else None, "runs": [dict(run) for run in self._ledger_runs]}

    def ledger(self, trade_id: str | None = None, run_id: str | None = None) -> dict[str, Any]:
        with self._lock:
            if trade_id:
                pos = self._positions.get(trade_id)
                return {"trade_id": trade_id, "position": vars(pos) if pos else None,
                        "ticks": list(self._ticks.get(trade_id, []))}
            events = list(self._decisions)
            if run_id:
                events = [event for event in events if event.get("ledger_run_id") == run_id]
            open_ids = [key for key, pos in self._positions.items() if not run_id or pos.metadata.get("ledger_run_id") == run_id]
            return {"open_trade_ids": open_ids, "events": events[-5000:],
                    "tick_counts": {key: len(value) for key, value in self._ticks.items() if not run_id or key in open_ids},
                    "runs": [dict(run) for run in self._ledger_runs] if not run_id else []}


suite = IndependentExitSuite()
