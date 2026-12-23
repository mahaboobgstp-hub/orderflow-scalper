"""Markov-only momentum-survival exit decision core.

This module computes an adverse-state probability from directional Markov
transition rates. The independent Momentum Survival executor owns Binance
reduce-only close submission and exchange verification.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import math
from typing import Any

_EPS = 1e-12


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


@dataclass
class MomentumSurvivalConfig:
    """Conservative, explicitly provisional thresholds; calibrate on Demo data."""
    max_event_age_ms: int = 1500
    persistence_observations: int = 2
    markov_exit_probability: float = 0.80
    markov_critical_exit_probability: float = 0.90
    min_samples_for_exit: int = 8
    horizon_seconds: float = 5.0
    hawkes_beta_per_second: float = 2.0
    hawkes_baseline_events_per_second: float = 1.0


@dataclass
class MomentumSurvivalExecutionState:
    symbol: str
    side: str
    entry_price: float
    deteriorating_observations: int = 0
    last_observation_ms: int = 0
    last_decision: dict[str, Any] = field(default_factory=dict)
    opposing_event_times_ms: deque = field(default_factory=lambda: deque(maxlen=128))
    own_event_times_ms: deque = field(default_factory=lambda: deque(maxlen=128))


class MomentumSurvivalExecutionEngine:
    """Evaluate Markov adverse-state probability and fresh-evidence persistence."""

    def __init__(self, config: MomentumSurvivalConfig | None = None):
        self.config = config or MomentumSurvivalConfig()

    @staticmethod
    def _markov_survival(current_to_opposite_rate: float,
                         opposite_to_current_rate: float,
                         horizon_seconds: float,
                         currently_favourable: bool = True) -> float:
        """Probability of being in the favourable state at the horizon.

        Rates are directional transitions: favourable -> adverse (a), and
        adverse -> favourable (b). Respect the observed initial state so an
        already-adverse position cannot be reported as strongly favourable.
        """
        a = max(0.0, current_to_opposite_rate)
        b = max(0.0, opposite_to_current_rate)
        total = a + b
        if total <= _EPS:
            return 1.0 if currently_favourable else 0.0
        stationary_favourable = b / total
        decay = math.exp(-total * max(0.0, horizon_seconds))
        probability = (
            stationary_favourable + (1.0 - stationary_favourable) * decay
            if currently_favourable
            else stationary_favourable * (1.0 - decay)
        )
        return _clamp(probability)

    @staticmethod
    def _hawkes_intensity(event_times_ms: list[int], now_ms: int,
                          baseline: float, alpha: float, beta: float) -> float:
        intensity = max(0.0, baseline)
        for event_ms in event_times_ms:
            age_seconds = max(0.0, (now_ms - event_ms) / 1000.0)
            intensity += max(0.0, alpha) * math.exp(-max(0.0, beta) * age_seconds)
        return intensity

    def evaluate(self, state: MomentumSurvivalExecutionState, evidence: dict[str, Any],
                 *, now_ms: int) -> dict[str, Any]:
        """Return a Markov-only exit decision; other equation inputs are ignored."""
        symbol = str(state.symbol or "").upper()
        side = str(state.side or "").upper()
        if side not in {"BUY", "SELL"} or not symbol.endswith("USDT"):
            return self._result("INVALID_POSITION_CONTEXT", state, now_ms)

        ts = _finite(evidence.get("captured_at_ms"))
        if ts is None or now_ms - int(ts) < 0 or now_ms - int(ts) > self.config.max_event_age_ms:
            state.deteriorating_observations = 0
            return self._result("STALE_OR_INVALID_EVIDENCE", state, now_ms, reset_persistence=False)
        observed_at = int(ts)
        if observed_at == state.last_observation_ms:
            return self._result("DUPLICATE_EVIDENCE_IGNORED", state, now_ms, reset_persistence=False)
        if observed_at < state.last_observation_ms:
            return self._result("OUT_OF_ORDER_EVIDENCE_IGNORED", state, now_ms, reset_persistence=False)

        alpha = _finite(evidence.get("current_to_opposite_rate"))
        beta = _finite(evidence.get("opposite_to_current_rate"))
        favourable = evidence.get("current_pressure_favourable")
        samples = evidence.get("consecutive_sample_count")
        if (alpha is None or beta is None or alpha < 0 or beta < 0
                or not isinstance(favourable, bool)
                or isinstance(samples, bool) or not isinstance(samples, (int, float))
                or not math.isfinite(float(samples)) or int(samples) < self.config.min_samples_for_exit):
            state.deteriorating_observations = 0
            return self._result("MARKOV_EVIDENCE_INSUFFICIENT", state, now_ms, reset_persistence=False)

        state.last_observation_ms = observed_at
        sample_count = int(samples)
        # The configured minimum is a pure warm-up period. The observation
        # that completes warm-up is not also eligible as a threshold hit.
        if sample_count <= self.config.min_samples_for_exit:
            state.deteriorating_observations = 0
            result = {
                "engine": "MOMENTUM_SURVIVAL_EXECUTION",
                "status": "HOLD",
                "reason": "MARKOV_WARMUP_COMPLETE" if sample_count == self.config.min_samples_for_exit
                          else "MARKOV_EVIDENCE_WARMING_UP",
                "symbol": symbol, "side": side, "captured_at_ms": observed_at,
                "markov_sample_count": sample_count,
                "min_observations_required": self.config.min_samples_for_exit,
                "deteriorating_observations": 0,
                "persistence_required": self.config.persistence_observations,
                "execution_authorized": False,
                "mode": "INDEPENDENT_MARKOV_BINANCE_EXIT",
            }
            state.last_decision = result
            return result

        survival = self._markov_survival(
            alpha, beta, self.config.horizon_seconds,
            currently_favourable=favourable,
        )
        adverse_probability = _clamp(1.0 - survival)
        adverse_strength = adverse_probability * 100.0
        critical = adverse_probability >= self.config.markov_critical_exit_probability
        breached = adverse_probability >= self.config.markov_exit_probability
        # Critical Markov readings remain high-priority signals, but they
        # cannot bypass persistence. Only the independent Hazardous Entry
        # emergency path may authorize an immediate close.
        if breached:
            state.deteriorating_observations += 1
        else:
            state.deteriorating_observations = 0

        should_exit = state.deteriorating_observations >= self.config.persistence_observations
        reason = (
            "MARKOV_CRITICAL_ADVERSE_STATE"
            if should_exit and critical else
            "MARKOV_PERSISTENT_ADVERSE_STATE"
            if should_exit else
            "MARKOV_ADVERSE_CONFIRMATION_PENDING"
            if breached else
            "MARKOV_FAVOURABLE_OR_ADVERSE_BELOW_THRESHOLD"
        )
        result = {
            "engine": "MOMENTUM_SURVIVAL_EXECUTION",
            "status": "EXIT_RECOMMENDED" if should_exit else "HOLD",
            "reason": reason,
            "symbol": symbol, "side": side, "captured_at_ms": observed_at,
            "horizon_seconds": self.config.horizon_seconds,
            "markov_current_pressure_favourable": favourable,
            "markov_favourable_to_adverse_rate": alpha,
            "markov_adverse_to_favourable_rate": beta,
            "markov_direction_survival_probability": survival,
            "markov_adverse_state_probability": adverse_probability,
            "markov_adverse_strength": adverse_strength,
            "markov_exit_threshold": self.config.markov_exit_probability,
            "markov_critical_exit_threshold": self.config.markov_critical_exit_probability,
            "markov_critical_signal": critical,
            "markov_sample_count": int(samples),
            "deteriorating_observations": state.deteriorating_observations,
            "persistence_required": self.config.persistence_observations,
            "execution_authorized": should_exit,
            "mode": "INDEPENDENT_MARKOV_BINANCE_EXIT",
        }
        state.last_decision = result
        return result

    @staticmethod
    def _result(reason: str, state: MomentumSurvivalExecutionState,
                now_ms: int, *, reset_persistence: bool = True) -> dict[str, Any]:
        if reset_persistence:
            state.deteriorating_observations = 0
        result = {
            "engine": "MOMENTUM_SURVIVAL_EXECUTION",
            "status": "HOLD", "reason": reason,
            "symbol": state.symbol, "side": state.side,
            "captured_at_ms": int(now_ms), "components": {},
            "execution_authorized": False,
            "mode": "INDEPENDENT_MARKOV_BINANCE_EXIT",
        }
        state.last_decision = result
        return result
