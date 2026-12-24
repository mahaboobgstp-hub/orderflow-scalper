"""Independent, reversible pre-entry quality gates for Five-Equation entries.

The guard is decision-only. It never submits/cancels orders and does not alter
FiveEquationEngine's original five-equation decision or Momentum Survival exits.
"""
from __future__ import annotations

import math
import os
from collections import defaultdict, deque
from typing import Any

from app.execution.hazardous_entry_detector import HazardousEntryDetector

_STATES = ("FAVOURABLE", "NEUTRAL", "ADVERSE")


def _finite(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return result if math.isfinite(result) else default


def _ctmc_absorbing_adverse_probability(rates, current_state, horizon_seconds):
    """Uniformization of a 3-state CTMC with ADVERSE absorbing (ever-hit risk)."""
    generator = []
    for source in _STATES:
        row = []
        for target in _STATES:
            rate = 0.0 if source == target else max(0.0, rates[source][target])
            if source == "ADVERSE":
                rate = 0.0
            row.append(rate)
        row[_STATES.index(source)] = -sum(row)
        generator.append(row)
    lam = max(-generator[i][i] for i in range(3))
    if lam <= 1e-12 or horizon_seconds <= 0:
        return 1.0 if current_state == "ADVERSE" else 0.0
    mu = lam * horizon_seconds
    steps = max(1, math.ceil(mu / 20.0))
    dt = horizon_seconds / steps
    lam_dt = lam * dt
    p = [[(1.0 if i == j else 0.0) + generator[i][j] / lam for j in range(3)]
         for i in range(3)]
    row = [1.0 if state == current_state else 0.0 for state in _STATES]
    for _ in range(steps):
        weight = math.exp(-lam_dt)
        power = [x for x in row]
        result = [weight * x for x in power]
        cumulative = weight
        for k in range(1, 128):
            power = [sum(power[i] * p[i][j] for i in range(3)) for j in range(3)]
            weight *= lam_dt / k
            cumulative += weight
            for j in range(3):
                result[j] += weight * power[j]
            if 1.0 - cumulative < 1e-12 and k > lam_dt:
                break
        total = sum(result)
        row = [x / total for x in result] if total > 0 else row
    return max(0.0, min(1.0, row[2]))


class FiveEquationEntryQualityGate:
    """Consumes high-frequency Binance WebSocket observations and gates new entries."""

    def __init__(self, *, enabled: bool | None = None, observation_interval_ms: int = 100,
                 markov_horizon_seconds: float = 2.0, max_adverse_probability: float = 0.30,
                 min_markov_observations: int = 8, consecutive_confirmations: int = 2,
                 followthrough_horizon_seconds: float = 3.0):
        self.enabled = (os.getenv("FIVE_EQUATION_ENTRY_GATES_ENABLED", "true").lower()
                        in {"1", "true", "yes", "on"}) if enabled is None else bool(enabled)
        self.observation_interval_ms = max(50, int(observation_interval_ms))
        self.markov_horizon_seconds = max(0.1, float(markov_horizon_seconds))
        self.max_adverse_probability = min(0.99, max(0.01, float(max_adverse_probability)))
        self.min_markov_observations = max(4, int(min_markov_observations))
        self.consecutive_confirmations = max(2, int(consecutive_confirmations))
        self.followthrough_horizon_seconds = max(1.0, float(followthrough_horizon_seconds))
        self.detector = HazardousEntryDetector()
        self.history: dict[str, deque] = defaultdict(lambda: deque(maxlen=512))
        # Keep one deduplicated rolling trade tape per symbol. Do not copy the
        # same 2,000-event WebSocket window into every 100ms book observation.
        self.trades_by_symbol: dict[str, dict[tuple[Any, ...], tuple[int, float, bool]]] = defaultdict(dict)
        self.last_observation_key: dict[str, tuple[Any, Any]] = {}
        self.last_feed_error: str | None = None
        self.observations_received = 0
        self.last_observation_interval_ms: dict[str, float] = {}
        self.last_observation_at_ms: dict[str, int] = {}
        # Freshness tracks valid feed polls independently of deduplicated market-state samples.
        self.last_feed_seen_at_ms: dict[str, int] = {}
        self.rejections: dict[str, int] = defaultdict(int)

    def observe(self, snapshot: dict[str, Any]) -> bool:
        symbol = str(snapshot.get("symbol") or "").upper()
        feed = snapshot.get("feed") if isinstance(snapshot.get("feed"), dict) else {}
        if not symbol or snapshot.get("book_ready") is not True or feed.get("stale") is True:
            return False
        book_id = feed.get("last_update_id")
        trades = snapshot.get("recent_trades") or []
        latest_trade_id = trades[0].get("trade_id") if trades and isinstance(trades[0], dict) else None
        observation_key = (book_id, latest_trade_id)
        ts = int(_finite(snapshot.get("captured_at_ms")))
        mid = _finite(snapshot.get("mid_price"))
        if ts <= 0 or mid <= 0:
            return False
        # A healthy, unchanged order book is still a fresh feed observation.
        # Refresh liveness before deduplication, but do not append duplicate
        # samples to Markov/consecutive-transition history.
        self.last_feed_seen_at_ms[symbol] = ts
        if observation_key == self.last_observation_key.get(symbol):
            return False
        depth = snapshot.get("depth", {}).get("10", {})
        imbalance = _finite(depth.get("imbalance_pct")) / 100.0
        flow = snapshot.get("trade_flow_1s", {})
        buy = _finite(flow.get("aggressive_buy_qty"))
        sell = _finite(flow.get("aggressive_sell_qty"))
        gross = buy + sell
        trade_pressure = (buy - sell) / gross if gross > 0 else 0.0
        pressure = max(-1.0, min(1.0, 0.65 * trade_pressure + 0.35 * imbalance))
        levels = snapshot.get("book_levels") or {}
        bids = levels.get("bids") or []
        asks = levels.get("asks") or []
        if not bids or not asks:
            return False
        recent = []
        for trade in trades:
            if not isinstance(trade, dict):
                continue
            t = int(_finite(trade.get("timestamp_ms")))
            qty = _finite(trade.get("quantity"))
            aggressor = str(trade.get("aggressor") or "").upper()
            trade_id = str(trade.get("trade_id") or "")
            if t > 0 and qty > 0 and aggressor in {"BUY", "SELL"}:
                recent.append((t, qty, aggressor == "SELL", trade_id))
        recent.sort(key=lambda item: item[0])
        tape = self.trades_by_symbol[symbol]
        for trade in recent:
            tape_key = (trade[0], trade[3], trade[1], trade[2])
            tape[tape_key] = trade[:3]
        cutoff = ts - 30000
        for key in [key for key, trade in tape.items() if trade[0] < cutoff]:
            tape.pop(key, None)
        if len(tape) > 20000:
            oldest = sorted(tape, key=lambda key: key[0])[:len(tape) - 20000]
            for key in oldest:
                tape.pop(key, None)
        row = {
            "ts": ts, "mid": mid, "pressure": pressure,
            "spread_bps": _finite(snapshot.get("spread_bps")),
            "bids": bids[:5], "asks": asks[:5],
        }
        history = self.history[symbol]
        if history:
            prior_ts = history[-1]["ts"]
            if ts <= prior_ts:
                return False
            self.last_observation_interval_ms[symbol] = float(ts - prior_ts)
        history.append(row)
        cutoff = ts - 30000
        while history and history[0]["ts"] < cutoff:
            history.popleft()
        self.last_observation_key[symbol] = observation_key
        self.last_observation_at_ms[symbol] = ts
        self.observations_received += 1
        return True

    @staticmethod
    def _state(pressure: float, side: str) -> str:
        aligned = pressure if side == "BUY" else -pressure
        return "FAVOURABLE" if aligned > 0.05 else "ADVERSE" if aligned < -0.05 else "NEUTRAL"

    def _markov(self, history: list[dict[str, Any]], side: str, now_ms: int) -> dict[str, Any]:
        samples = [row for row in history if now_ms - row["ts"] <= 30000]
        if len(samples) < self.min_markov_observations:
            return {"ready": False, "reason": "MARKOV_ENTRY_WARMUP",
                    "observations": len(samples), "required": self.min_markov_observations}
        dwell = {state: 0.0 for state in _STATES}
        counts = {source: {target: 0 for target in _STATES} for source in _STATES}
        states = [self._state(row["pressure"], side) for row in samples]
        for previous, current, left, right in zip(samples, samples[1:], states, states[1:]):
            elapsed = (current["ts"] - previous["ts"]) / 1000.0
            if elapsed <= 0 or elapsed > 0.5:
                continue
            dwell[left] += elapsed
            if left != right:
                counts[left][right] += 1
        total_transitions = sum(sum(row.values()) for row in counts.values())
        if len(samples) < self.min_markov_observations or sum(dwell.values()) < 0.5:
            return {"ready": False, "reason": "MARKOV_ENTRY_TRANSITIONS_INSUFFICIENT",
                    "observations": len(samples), "transitions": total_transitions}
        rates = {}
        for source in _STATES:
            rates[source] = {}
            for target in _STATES:
                if source == target:
                    rates[source][target] = 0.0
                else:
                    # Small prior avoids treating an unseen adverse transition as impossible.
                    rates[source][target] = (counts[source][target] + 0.10) / max(dwell[source], 0.25)
        current_state = states[-1]
        adverse_probability = _ctmc_absorbing_adverse_probability(
            rates, current_state, self.markov_horizon_seconds
        )
        return {"ready": True, "current_state": current_state,
                "adverse_probability": adverse_probability,
                "horizon_seconds": self.markov_horizon_seconds,
                "max_adverse_probability": self.max_adverse_probability,
                "observations": len(samples), "transitions": total_transitions,
                "transition_rates_per_second": rates}

    def _consecutive(self, symbol: str, history: list[dict[str, Any]], side: str, now_ms: int) -> dict[str, Any]:
        required = self.consecutive_confirmations
        count = 0
        last_ts = None
        for row in reversed(history):
            if now_ms - row["ts"] > 300:
                break
            if last_ts is not None and last_ts - row["ts"] > 250:
                break
            if self._state(row["pressure"], side) != "FAVOURABLE":
                break
            count += 1
            last_ts = row["ts"]
            if count >= required:
                break
        return {"passed": count >= required, "count": count, "required": required,
                "observation_interval_ms": self.last_observation_interval_ms.get(symbol)}

    def _hazard(self, symbol: str, history: list[dict[str, Any]], side: str, now_ms: int) -> dict[str, Any]:
        if not history:
            return {"ready": False, "confirmed": False, "reason": "HAZARD_DATA_NOT_READY"}
        book_history = [{"ts": x["ts"], "mid": x["mid"], "spread_bps": x["spread_bps"],
                         "bids": x["bids"], "asks": x["asks"]} for x in history]
        trades = sorted(self.trades_by_symbol.get(str(symbol).upper(), {}).values(),
                        key=lambda item: item[0])
        result = self.detector.evaluate(side=side, book_history=book_history,
                                        trades=trades, now_ms=now_ms)
        ready = result.get("reason") not in {
            "HAZARD_DATA_NOT_READY", "HAZARD_BOOK_STALE", "HAZARD_TRADES_STALE",
            "HAZARD_BASELINE_WARMING_UP", "HAZARD_TRADE_BASELINE_UNAVAILABLE",
            "HAZARD_PRICE_BASELINE_UNAVAILABLE", "HAZARD_INVALID_PRICE",
        }
        return {"ready": ready, **result}

    def _followthrough(self, history: list[dict[str, Any]], side: str, now_ms: int) -> dict[str, Any]:
        rows = [x for x in history if now_ms - x["ts"] <= 3000]
        if len(rows) < 5 or rows[-1]["ts"] - rows[0]["ts"] < 500:
            return {"ready": False, "passed": False, "reason": "FOLLOWTHROUGH_WARMUP",
                    "observations": len(rows)}
        xs = [(x["ts"] - rows[0]["ts"]) / 1000.0 for x in rows]
        ys = [math.log(x["mid"]) for x in rows]
        xbar, ybar = sum(xs) / len(xs), sum(ys) / len(ys)
        variance = sum((x - xbar) ** 2 for x in xs)
        slope = (sum((x - xbar) * (y - ybar) for x, y in zip(xs, ys)) / variance
                 if variance > 1e-12 else 0.0)
        side_sign = 1.0 if side == "BUY" else -1.0
        slope_bps_per_second = slope * 10000.0 * side_sign
        aligned_pressure = (sum(x["pressure"] for x in rows[-5:]) / min(5, len(rows))) * side_sign
        trend_score = math.tanh(slope_bps_per_second / 2.0)
        score = 0.65 * trend_score + 0.35 * aligned_pressure
        forecasts = {f"{h}s": round(slope_bps_per_second * h, 4) for h in (1, 2, 3)}
        passed = score >= 0.05 and forecasts["1s"] >= -0.05 and forecasts["3s"] >= -0.15
        return {"ready": True, "passed": passed, "score": round(score, 4),
                "aligned_price_slope_bps_per_second": round(slope_bps_per_second, 4),
                "aligned_recent_pressure": round(aligned_pressure, 4),
                "predicted_aligned_move_bps": forecasts,
                "horizon_seconds": self.followthrough_horizon_seconds,
                "method": "CAUSAL_PRICE_TREND_PLUS_ORDER_FLOW_HEURISTIC",
                "observations": len(rows)}

    def evaluate(self, symbol: str, side: str, *, now_ms: int) -> dict[str, Any]:
        if not self.enabled:
            return {"enabled": False, "passed": True, "reason": "ENTRY_QUALITY_GATES_DISABLED"}
        side = str(side or "").upper()
        if side not in {"BUY", "SELL"}:
            return {"enabled": True, "passed": False, "reason": "INVALID_PROPOSED_SIDE"}
        symbol = str(symbol).upper()
        history = list(self.history.get(symbol, ()))
        last_feed_seen = self.last_feed_seen_at_ms.get(symbol)
        if not history or last_feed_seen is None or now_ms - last_feed_seen > 300:
            result = {"enabled": True, "passed": False, "reason": "ENTRY_OBSERVATION_STALE"}
            self.rejections[result["reason"]] += 1
            return result
        consecutive = self._consecutive(symbol, history, side, now_ms)
        markov = self._markov(history, side, now_ms)
        hazard = self._hazard(symbol, history, side, now_ms)
        followthrough = self._followthrough(history, side, now_ms)
        checks = {
            "two_consecutive_transitions": consecutive["passed"],
            "two_second_markov": bool(markov.get("ready") and
                                      markov.get("current_state") == "FAVOURABLE" and
                                      markov.get("adverse_probability", 1.0) <= self.max_adverse_probability),
            "hazardous_entry_veto": bool(hazard.get("ready") and not hazard.get("confirmed")),
            "initial_followthrough": bool(followthrough.get("ready") and followthrough.get("passed")),
        }
        failed = [name for name, passed in checks.items() if not passed]
        reason = "ALL_ENTRY_QUALITY_GATES_PASSED" if not failed else "ENTRY_QUALITY_GATE_REJECTED:" + ",".join(failed)
        result = {"enabled": True, "passed": not failed, "reason": reason,
                  "checks": checks, "consecutive_confirmation": consecutive,
                  "markov_two_second": markov, "hazard_assessment": hazard,
                  "initial_followthrough": followthrough,
                  "observations_available": len(history), "observed_at_ms": now_ms}
        if failed:
            self.rejections[reason] += 1
        return result

    def status(self) -> dict[str, Any]:
        return {"enabled": self.enabled, "observation_interval_target_ms": self.observation_interval_ms,
                "markov_horizon_seconds": self.markov_horizon_seconds,
                "markov_max_adverse_probability": self.max_adverse_probability,
                "markov_min_observations": self.min_markov_observations,
                "consecutive_transitions_required": self.consecutive_confirmations,
                "followthrough_horizon_seconds": self.followthrough_horizon_seconds,
                "observations_received": self.observations_received,
                "last_observation_interval_ms_by_symbol": dict(self.last_observation_interval_ms),
                "symbols_warmed": sum(1 for rows in self.history.values() if len(rows) >= self.min_markov_observations),
                "rejections": dict(self.rejections)}
