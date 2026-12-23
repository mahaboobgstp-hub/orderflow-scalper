"""Five-equation momentum-survival exit decision core.

This module is deliberately side-effect free: it computes a close recommendation
from fresh, complete market evidence. A separate execution adapter must submit
and verify any Binance close. It never changes TP/SL or timer registrations.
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
    exit_score_threshold: float = 0.72
    min_markov_survival: float = 0.35
    min_samples_for_exit: int = 2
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
    """Evaluate five independent mathematical signals and persistence."""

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
        """Return HOLD or EXIT_RECOMMENDED. Missing/stale evidence never exits."""
        symbol = str(state.symbol or "").upper()
        side = str(state.side or "").upper()
        if side not in {"BUY", "SELL"} or not symbol.endswith("USDT"):
            return self._result("INVALID_POSITION_CONTEXT", state, now_ms)
        ts = _finite(evidence.get("captured_at_ms"))
        if ts is None or now_ms - int(ts) < 0 or now_ms - int(ts) > self.config.max_event_age_ms:
            return self._result("STALE_OR_INVALID_EVIDENCE", state, now_ms)
        if int(ts) <= state.last_observation_ms:
            return self._result("NON_MONOTONIC_EVIDENCE", state, now_ms)

        required = (
            "ofi", "ofi_beta", "opposing_queue_qty", "opposing_market_rate",
            "opposing_limit_add_rate", "current_to_opposite_rate",
            "opposite_to_current_rate", "hazard_base_rate",
            "hazard_pressure", "opposing_event_alpha", "own_event_alpha",
        )
        values = {key: _finite(evidence.get(key)) for key in required}
        if any(value is None for value in values.values()):
            return self._result("INCOMPLETE_EVIDENCE", state, now_ms)
        if any(values[k] < 0 for k in (
            "opposing_queue_qty", "opposing_market_rate", "opposing_limit_add_rate",
            "current_to_opposite_rate", "opposite_to_current_rate",
            "hazard_base_rate", "hazard_pressure", "opposing_event_alpha",
            "own_event_alpha",
        )):
            return self._result("INVALID_NEGATIVE_RATE_OR_QUEUE", state, now_ms)

        state.last_observation_ms = int(ts)
        # (1) OFI price impact: expected signed impact = beta * OFI.
        impact = values["ofi_beta"] * values["ofi"]
        aligned_sign = 1.0 if side == "BUY" else -1.0
        adverse_impact = max(0.0, -aligned_sign * impact)
        ofi_score = _clamp(adverse_impact / max(abs(impact), 1e-6))

        # (2) Queue depletion: Q/(mu-lambda), valid only when opposing
        # market consumption exceeds replenishment. Otherwise the queue is not
        # predicted to deplete under this simple fluid approximation.
        net_depletion_rate = values["opposing_market_rate"] - values["opposing_limit_add_rate"]
        if net_depletion_rate > _EPS:
            depletion_seconds = values["opposing_queue_qty"] / net_depletion_rate
            queue_score = _clamp(1.0 - depletion_seconds / max(self.config.horizon_seconds, _EPS))
        else:
            depletion_seconds = None
            queue_score = 0.0

        # (3) Two-state continuous-time Markov direction-survival probability.
        currently_favourable = bool(evidence.get("current_pressure_favourable", True))
        survival = self._markov_survival(
            values["current_to_opposite_rate"],
            values["opposite_to_current_rate"],
            self.config.horizon_seconds,
            currently_favourable=currently_favourable,
        )
        markov_score = _clamp(1.0 - survival)

        # (4) Competing hazard: cumulative reversal probability over horizon.
        hazard_rate = values["hazard_base_rate"] * math.exp(
            min(20.0, values["hazard_pressure"])
        )
        reversal_probability = _clamp(1.0 - math.exp(
            -hazard_rate * self.config.horizon_seconds
        ))
        hazard_score = reversal_probability

        # (5) Hawkes event clustering: opposing event intensity relative to
        # own-direction event intensity; recent event times are supplied by
        # the caller and bounded in state.
        opposing_intensity = self._hawkes_intensity(
            list(state.opposing_event_times_ms), int(ts),
            self.config.hawkes_baseline_events_per_second,
            values["opposing_event_alpha"], self.config.hawkes_beta_per_second,
        )
        own_intensity = self._hawkes_intensity(
            list(state.own_event_times_ms), int(ts),
            self.config.hawkes_baseline_events_per_second,
            values["own_event_alpha"], self.config.hawkes_beta_per_second,
        )
        hawkes_score = _clamp(opposing_intensity / max(
            opposing_intensity + own_intensity, _EPS
        ))

        components = {
            "ofi_adverse_impact": ofi_score,
            "opposing_queue_depletion": queue_score,
            "markov_direction_failure": markov_score,
            "reversal_hazard": hazard_score,
            "opposing_hawkes_clustering": hawkes_score,
        }
        # Equal weights at v1: no trained calibration exists yet. Keep every
        # component visible so weights can be fitted using out-of-sample labels.
        composite = sum(components.values()) / len(components)
        enough_samples = int(evidence.get("consecutive_sample_count") or 0) >= self.config.min_samples_for_exit
        weak_survival = survival <= self.config.min_markov_survival
        deteriorating = enough_samples and composite >= self.config.exit_score_threshold and weak_survival
        state.deteriorating_observations = (
            state.deteriorating_observations + 1 if deteriorating else 0
        )
        should_exit = state.deteriorating_observations >= self.config.persistence_observations
        result = {
            "engine": "MOMENTUM_SURVIVAL_EXECUTION",
            "status": "EXIT_RECOMMENDED" if should_exit else "HOLD",
            "reason": "FIVE_EQUATION_PERSISTENT_MOMENTUM_DETERIORATION" if should_exit else "MOMENTUM_SURVIVAL_NOT_BREACHED",
            "symbol": symbol, "side": side, "captured_at_ms": int(ts),
            "horizon_seconds": self.config.horizon_seconds,
            "components": components, "composite_deterioration_score": composite,
            "markov_direction_survival_probability": survival,
            "markov_current_pressure_favourable": currently_favourable,
            "markov_favourable_to_adverse_rate": values["current_to_opposite_rate"],
            "markov_adverse_to_favourable_rate": values["opposite_to_current_rate"],
            "reversal_hazard_probability": reversal_probability,
            "opposing_queue_depletion_seconds": depletion_seconds,
            "hawkes_opposing_intensity": opposing_intensity,
            "hawkes_own_intensity": own_intensity,
            "deteriorating_observations": state.deteriorating_observations,
            "execution_authorized": False,
            "mode": "SHADOW_ONLY_PENDING_DEMO_VALIDATION",
        }
        state.last_decision = result
        return result

    @staticmethod
    def _result(reason: str, state: MomentumSurvivalExecutionState,
                now_ms: int) -> dict[str, Any]:
        state.deteriorating_observations = 0
        result = {
            "engine": "MOMENTUM_SURVIVAL_EXECUTION",
            "status": "HOLD", "reason": reason,
            "symbol": state.symbol, "side": state.side,
            "captured_at_ms": int(now_ms), "components": {},
            "execution_authorized": False,
            "mode": "SHADOW_ONLY_PENDING_DEMO_VALIDATION",
        }
        state.last_decision = result
        return result
