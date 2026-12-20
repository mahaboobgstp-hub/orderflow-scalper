"""Pure, dependency-free candidate equations for the isolated research lab.

These functions are research primitives, not execution signals. Their outputs are
conditional estimates under stated assumptions and must be calibrated on market data.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import exp, isfinite
from typing import Iterable, Sequence


@dataclass(frozen=True)
class SurvivalPoint:
    time: float
    at_risk: int
    events: int
    censored: int
    survival: float


def kaplan_meier(observations: Iterable[tuple[float, bool]]) -> list[SurvivalPoint]:
    """Kaplan-Meier estimate; each tuple is (duration, event_observed)."""
    rows = []
    for duration, event in observations:
        d = float(duration)
        if not isfinite(d) or d < 0:
            raise ValueError("durations must be finite and non-negative")
        rows.append((d, bool(event)))
    if not rows:
        return []
    times = sorted({d for d, event in rows if event})
    at_risk = len(rows)
    survival = 1.0
    result: list[SurvivalPoint] = []
    for t in times:
        events = sum(1 for d, event in rows if d == t and event)
        censored = sum(1 for d, event in rows if d == t and not event)
        if events:
            survival *= 1.0 - events / at_risk
        result.append(SurvivalPoint(t, at_risk, events, censored, survival))
        at_risk -= events + censored
    return result


def depth_imbalance(bid_quantities: Sequence[float], ask_quantities: Sequence[float],
                    weights: Sequence[float] | None = None) -> float:
    """Weighted normalized depth imbalance in [-1, 1], best level first."""
    if not bid_quantities or not ask_quantities:
        raise ValueError("both sides require at least one level")
    n = min(len(bid_quantities), len(ask_quantities))
    w = list(weights[:n]) if weights is not None else [1.0] * n
    if len(w) != n or any(not isfinite(float(x)) or float(x) < 0 for x in w):
        raise ValueError("weights must be finite, non-negative and match levels")
    bid = sum(float(bid_quantities[i]) * float(w[i]) for i in range(n))
    ask = sum(float(ask_quantities[i]) * float(w[i]) for i in range(n))
    if not isfinite(bid + ask) or bid < 0 or ask < 0:
        raise ValueError("quantities must be finite and non-negative")
    return 0.0 if bid + ask == 0 else (bid - ask) / (bid + ask)


def queue_depletion_time(quantity: float, aggressive_consumption_rate: float,
                         cancellation_rate: float = 0.0,
                         replenishment_rate: float = 0.0) -> float | None:
    """Fluid approximation of queue depletion time; None if net outflow <= 0.

    Rates and quantity must use consistent units (e.g. contracts and contracts/sec).
    Cancellation is tracked as queue removal, not mislabelled as executed volume.
    """
    values = (quantity, aggressive_consumption_rate, cancellation_rate, replenishment_rate)
    q, consume, cancel, replenish = map(float, values)
    if any(not isfinite(x) for x in values) or q < 0 or min(consume, cancel, replenish) < 0:
        raise ValueError("queue inputs must be finite and non-negative")
    net_outflow = consume + cancel - replenish
    if q == 0:
        return 0.0
    if net_outflow <= 0:
        return None
    return q / net_outflow


@dataclass
class ExponentialHawkes:
    """Univariate exponential Hawkes conditional intensity state.

    Event update: lambda <- baseline + (lambda - baseline)*exp(-decay*dt) + jump.
    This is a conditional-intensity primitive; multivariate/marked fitting is separate.
    """
    baseline: float
    jump: float
    decay: float
    intensity: float | None = None
    timestamp: float | None = None

    def __post_init__(self):
        if not all(isfinite(float(x)) for x in (self.baseline, self.jump, self.decay)):
            raise ValueError("Hawkes parameters must be finite")
        if self.baseline < 0 or self.jump < 0 or self.decay <= 0:
            raise ValueError("baseline/jump must be non-negative and decay positive")
        if self.intensity is None:
            self.intensity = float(self.baseline)

    def advance(self, timestamp: float, event: bool = False) -> float:
        t = float(timestamp)
        if not isfinite(t) or (self.timestamp is not None and t < self.timestamp):
            raise ValueError("timestamps must be finite and monotonic")
        if self.timestamp is not None:
            self.intensity = self.baseline + (self.intensity - self.baseline) * exp(
                -self.decay * (t - self.timestamp)
            )
        if event:
            self.intensity += self.jump
        self.timestamp = t
        return self.intensity


def transition_matrix(counts: Sequence[Sequence[float]]) -> list[list[float]]:
    """Row-normalized Markov transition probabilities; empty rows remain zeros."""
    matrix = []
    if not counts:
        return matrix
    width = len(counts[0])
    if width == 0 or any(len(row) != width for row in counts):
        raise ValueError("transition counts must be a non-empty rectangular matrix")
    for row in counts:
        values = [float(x) for x in row]
        if any(not isfinite(x) or x < 0 for x in values):
            raise ValueError("transition counts must be finite and non-negative")
        total = sum(values)
        matrix.append([x / total for x in values] if total else [0.0] * width)
    return matrix


def ofi_best_level(previous: dict, current: dict) -> float:
    """Best-quote order-flow imbalance contribution for consecutive book states.

    Each state has bid_price, bid_qty, ask_price, ask_qty. This follows the
    standard event contribution convention for a single best bid/ask update.
    """
    required = ("bid_price", "bid_qty", "ask_price", "ask_qty")
    try:
        pb, pbq, pa, paq = (float(previous[k]) for k in required)
        cb, cbq, ca, caq = (float(current[k]) for k in required)
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("book states require four numeric best-quote fields") from exc
    if not all(isfinite(x) for x in (pb, pbq, pa, paq, cb, cbq, ca, caq)):
        raise ValueError("book values must be finite")
    bid_flow = cbq if cb >= pb else (-pbq if cb <= pb else cbq - pbq)
    ask_flow = -caq if ca <= pa else (paq if ca >= pa else paq - caq)
    return bid_flow + ask_flow
