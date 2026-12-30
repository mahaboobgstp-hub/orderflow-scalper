"""Three-state continuous-time Markov momentum-survival decision core."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import math
from typing import Any

_EPS = 1e-12
_STATES = ("FAVOURABLE", "NEUTRAL", "ADVERSE")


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


def _matrix_multiply(a: list[list[float]], b: list[list[float]]) -> list[list[float]]:
    return [[sum(a[i][k] * b[k][j] for k in range(3)) for j in range(3)] for i in range(3)]


def _markov_probability(generator: list[list[float]], initial_state: int,
                        horizon_seconds: float) -> list[float]:
    """Uniformization computes one row of exp(Q*t), without SciPy/NumPy."""
    lam = max(-generator[i][i] for i in range(3))
    if lam <= _EPS or horizon_seconds <= 0:
        return [1.0 if i == initial_state else 0.0 for i in range(3)]
    p = [[(1.0 if i == j else 0.0) + generator[i][j] / lam
          for j in range(3)] for i in range(3)]
    # Start with the initial-state row of I; accumulate Poisson-weighted P^k.
    power = [[1.0 if i == j else 0.0 for j in range(3)] for i in range(3)]
    mu = lam * horizon_seconds
    weight = math.exp(-mu) if mu < 700 else 0.0
    result = [weight * power[initial_state][j] for j in range(3)]
    cumulative = weight
    # For large mu, split the horizon into stable sub-steps.
    if mu > 30:
        steps = math.ceil(mu / 20.0)
        row = [1.0 if i == initial_state else 0.0 for i in range(3)]
        sub = _markov_probability(generator, initial_state, horizon_seconds / steps) if steps == 1 else None
        if sub is None:
            # Repeatedly apply a stable short-interval transition matrix.
            transition_rows = [_markov_probability(generator, i, horizon_seconds / steps) for i in range(3)]
            for _ in range(steps):
                row = [sum(row[i] * transition_rows[i][j] for i in range(3)) for j in range(3)]
            return [_clamp(x) for x in row]
        return sub
    for k in range(1, 256):
        power = _matrix_multiply(power, p)
        weight *= mu / k
        cumulative += weight
        for j in range(3):
            result[j] += weight * power[initial_state][j]
        if 1.0 - cumulative < 1e-12 and k > mu:
            break
    total = sum(result)
    return [_clamp(x / total) for x in result] if total > _EPS else [0.0, 0.0, 0.0]


@dataclass
class MomentumSurvivalConfig:
    """Backend-owned calibration baseline; review against timestamped Demo outcomes."""
    max_event_age_ms: int = 1500
    persistence_observations: int = 1
    markov_exit_probability: float = 0.85
    gradual_adverse_loss_pct: float = 0.05
    markov_critical_exit_probability: float = 0.90
    min_samples_for_exit: int = 10
    horizon_seconds: float = 10.0
    neutral_band: float = 0.05


@dataclass
class MomentumSurvivalExecutionState:
    symbol: str
    side: str
    entry_price: float
    deteriorating_observations: int = 0
    last_observation_ms: int = 0
    last_decision: dict[str, Any] = field(default_factory=dict)
    # Event timestamps are populated from the executor's three-state evidence.
    opposing_event_times_ms: deque[int] = field(default_factory=lambda: deque(maxlen=128))
    own_event_times_ms: deque[int] = field(default_factory=lambda: deque(maxlen=128))


class MomentumSurvivalExecutionEngine:
    """Evaluate adverse-state occupancy from a three-state CTMC."""

    def __init__(self, config: MomentumSurvivalConfig | None = None):
        self.config = config or MomentumSurvivalConfig()

    @staticmethod
    def _three_state_probability(rates: dict[str, dict[str, float]],
                                 current_state: str, horizon_seconds: float) -> dict[str, float]:
        generator = []
        for source in _STATES:
            row = []
            outgoing = 0.0
            for target in _STATES:
                rate = 0.0 if source == target else max(0.0, float(rates.get(source, {}).get(target, 0.0)))
                row.append(rate)
                outgoing += rate
            row[_STATES.index(source)] = -outgoing
            generator.append(row)
        probabilities = _markov_probability(
            generator, _STATES.index(current_state), max(0.0, horizon_seconds)
        )
        return dict(zip(_STATES, probabilities))

    def evaluate(self, state: MomentumSurvivalExecutionState, evidence: dict[str, Any],
                 *, now_ms: int) -> dict[str, Any]:
        symbol, side = str(state.symbol or "").upper(), str(state.side or "").upper()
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

        current = evidence.get("current_state")
        samples = evidence.get("consecutive_sample_count")
        rates = evidence.get("transition_rates")
        if (current not in _STATES or not isinstance(rates, dict)
                or isinstance(samples, bool) or not isinstance(samples, (int, float))
                or not math.isfinite(float(samples)) or int(samples) < self.config.min_samples_for_exit):
            state.deteriorating_observations = 0
            return self._result("MARKOV_EVIDENCE_INSUFFICIENT", state, now_ms, reset_persistence=False)
        for source in _STATES:
            if not isinstance(rates.get(source), dict):
                return self._result("MARKOV_EVIDENCE_INSUFFICIENT", state, now_ms)
            for target in _STATES:
                if source != target:
                    value = _finite(rates[source].get(target))
                    if value is None or value < 0:
                        return self._result("MARKOV_EVIDENCE_INSUFFICIENT", state, now_ms)
        state.last_observation_ms = observed_at
        sample_count = int(samples)
        if sample_count <= self.config.min_samples_for_exit:
            state.deteriorating_observations = 0
            return self._store(state, {
                "engine": "MOMENTUM_SURVIVAL_EXECUTION", "status": "HOLD",
                "reason": "MARKOV_WARMUP_COMPLETE" if sample_count == self.config.min_samples_for_exit else "MARKOV_EVIDENCE_WARMING_UP",
                "symbol": symbol, "side": side, "captured_at_ms": observed_at,
                "markov_sample_count": sample_count, "min_observations_required": self.config.min_samples_for_exit,
                "deteriorating_observations": 0, "persistence_required": self.config.persistence_observations,
                "execution_authorized": False, "mode": "INDEPENDENT_MARKOV_BINANCE_EXIT",
            })

        probabilities = self._three_state_probability(rates, current, self.config.horizon_seconds)
        adverse_probability = probabilities["ADVERSE"]
        critical = adverse_probability >= self.config.markov_critical_exit_probability
        breached = adverse_probability >= self.config.markov_exit_probability
        state.deteriorating_observations = state.deteriorating_observations + 1 if breached else 0
        # Classify the live position independently from market momentum.
        # Positive directional P&L is favourable; zero/negative is adverse.
        position_return_pct = _finite(evidence.get("position_return_pct"))
        if position_return_pct is None:
            state.deteriorating_observations = 0
            return self._store(state, {
                "engine": "MOMENTUM_SURVIVAL_EXECUTION", "status": "HOLD",
                "reason": "POSITION_SITUATION_UNAVAILABLE",
                "symbol": symbol, "side": side, "captured_at_ms": observed_at,
                "markov_current_state": current,
                "execution_authorized": False,
                "position_situation": "UNKNOWN",
                "mode": "INDEPENDENT_MARKOV_BINANCE_EXIT",
            })
        position_situation = "FAVOURABLE" if position_return_pct > 0.0 else "ADVERSE"
        critical = adverse_probability >= self.config.markov_critical_exit_probability
        breached = adverse_probability >= self.config.markov_exit_probability

        # A position already losing does not get an adverse-episode allowance.
        # Exit as soon as current momentum is no longer favourable and the
        # adverse-state probability shows material deterioration.
        already_adverse_deterioration = (
            position_situation == "ADVERSE"
            and current != "FAVOURABLE"
            and adverse_probability >= 0.50
        )
        # A profitable position is allowed exactly one confirmed adverse
        # episode. The first adverse-state confirmation closes it; no second
        # episode or multi-hit persistence is required.
        favourable_single_adverse_episode = (
            position_situation == "FAVOURABLE"
            and current == "ADVERSE"
            and breached
        )
        # Also monitor slow loss drift, where no sharp adverse episode forms.
        gradual_loss = (
            position_situation == "ADVERSE"
            and position_return_pct <= -abs(self.config.gradual_adverse_loss_pct)
            and current != "FAVOURABLE"
            and adverse_probability >= 0.50
        )
        should_exit = (
            already_adverse_deterioration
            or favourable_single_adverse_episode
            or gradual_loss
        )
        reason = (
            "MARKOV_CRITICAL_ADVERSE_STATE" if should_exit and critical
            else "ADVERSE_POSITION_MOMENTUM_DETERIORATION" if already_adverse_deterioration
            else "FAVOURABLE_POSITION_SINGLE_ADVERSE_EPISODE" if favourable_single_adverse_episode
            else "GRADUAL_ADVERSE_MOMENTUM_DETERIORATION" if gradual_loss
            else "MARKOV_ADVERSE_CONFIRMATION_PENDING" if breached
            else "MARKOV_FAVOURABLE_OR_ADVERSE_BELOW_THRESHOLD"
        )
        result = {
            "engine": "MOMENTUM_SURVIVAL_EXECUTION",
            "status": "EXIT_RECOMMENDED" if should_exit else "HOLD",
            "reason": reason, "symbol": symbol, "side": side, "captured_at_ms": observed_at,
            "horizon_seconds": self.config.horizon_seconds,
            "markov_current_state": current,
            "markov_state_probabilities": probabilities,
            "markov_adverse_state_probability": adverse_probability,
            "markov_adverse_strength": adverse_probability * 100.0,
            "position_return_pct": position_return_pct,\n            "position_situation": position_situation,\n            "already_adverse_deterioration": already_adverse_deterioration,\n            "favourable_single_adverse_episode": favourable_single_adverse_episode,
            "gradual_adverse_loss_threshold_pct": self.config.gradual_adverse_loss_pct,
            "gradual_loss_triggered": gradual_loss,
            "markov_transition_rates_per_second": rates,
            "markov_exit_threshold": self.config.markov_exit_probability,
            "markov_critical_exit_threshold": self.config.markov_critical_exit_probability,
            "markov_critical_signal": critical, "markov_sample_count": sample_count,
            "deteriorating_observations": state.deteriorating_observations,
            "persistence_required": self.config.persistence_observations,
            "execution_authorized": should_exit, "mode": "INDEPENDENT_MARKOV_BINANCE_EXIT",
        }
        return self._store(state, result)

    @staticmethod
    def _store(state: MomentumSurvivalExecutionState, result: dict[str, Any]) -> dict[str, Any]:
        state.last_decision = result
        return result

    @staticmethod
    def _result(reason: str, state: MomentumSurvivalExecutionState, now_ms: int,
                *, reset_persistence: bool = True) -> dict[str, Any]:
        if reset_persistence:
            state.deteriorating_observations = 0
        result = {"engine": "MOMENTUM_SURVIVAL_EXECUTION", "status": "HOLD",
                  "reason": reason, "symbol": state.symbol, "side": state.side,
                  "captured_at_ms": int(now_ms), "components": {},
                  "execution_authorized": False, "mode": "INDEPENDENT_MARKOV_BINANCE_EXIT"}
        state.last_decision = result
        return result
