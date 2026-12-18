"""Deterministic momentum-driven exit decisions for the independent Demo Flow engine.

No operator-defined profit target is used. A volatility-scaled virtual target
extends while momentum remains aligned; a peak/trough trailing exit and a
confirmed momentum reversal can close the position. Exchange STOP_MARKET
protection is managed separately by IndependentFlowExecutionEngine.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import math
from typing import Any


@dataclass
class MomentumExitState:
    symbol: str
    side: str
    entry_price: float
    quantity: float
    peak_price: float
    trough_price: float
    samples: deque = field(default_factory=lambda: deque(maxlen=40))
    target_price: float | None = None
    trailing_armed: bool = False
    last_exit_reason: str | None = None
    protective_order_id: str | None = None
    protective_trigger: float | None = None
    created_at_ms: int = 0


def _finite_positive(value: Any, label: str) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{label} must be a positive finite number") from exc
    if not math.isfinite(result) or result <= 0:
        raise ValueError(f"{label} must be a positive finite number")
    return result


def update_exit_decision(state: MomentumExitState, *, price: float,
                         aggressive_buy_usdt: float, aggressive_sell_usdt: float,
                         top10_imbalance_pct: float, captured_at_ms: int) -> dict:
    """Update adaptive target/trailing state and return the first valid exit."""
    price = _finite_positive(price, "price")
    buy = max(0.0, float(aggressive_buy_usdt or 0))
    sell = max(0.0, float(aggressive_sell_usdt or 0))
    gross = buy + sell
    delta_share = (buy - sell) / gross if gross else 0.0
    imbalance = float(top10_imbalance_pct or 0.0) / 100.0
    state.samples.append((int(captured_at_ms), price))
    is_long = state.side == "BUY"
    favorable = price >= state.peak_price if is_long else price <= state.trough_price
    if is_long:
        state.peak_price = max(state.peak_price, price)
        favorable_move_pct = max(0.0, (state.peak_price / state.entry_price - 1) * 100)
        adverse_move_pct = (price / state.entry_price - 1) * 100
        aligned = delta_share >= 0.20 and imbalance >= 0.0
        reversal = delta_share <= -0.25 and imbalance <= -0.03 and adverse_move_pct < 0
        pullback_pct = max(0.0, (state.peak_price - price) / state.peak_price * 100)
    else:
        state.trough_price = min(state.trough_price, price)
        favorable_move_pct = max(0.0, (state.entry_price / state.trough_price - 1) * 100)
        adverse_move_pct = (state.entry_price / price - 1) * 100
        aligned = delta_share <= -0.20 and imbalance <= 0.0
        reversal = delta_share >= 0.25 and imbalance >= 0.03 and adverse_move_pct < 0
        pullback_pct = max(0.0, (price - state.trough_price) / state.trough_price * 100)

    # Estimate short-horizon realized range from observed samples. The floor
    # prevents a zero-width target when the market is temporarily static.
    prices = [sample[1] for sample in state.samples]
    observed_range_pct = ((max(prices) - min(prices)) / price * 100) if len(prices) >= 3 else 0.0
    volatility_pct = max(0.04, observed_range_pct)
    momentum_strength = min(1.0, abs(delta_share) * 0.7 + abs(imbalance) * 0.3)
    target_distance_pct = max(0.08, volatility_pct * (1.5 + momentum_strength * 1.5))
    if aligned:
        # Momentum strength extends the virtual target outward; no fixed
        # take-profit percentage is supplied by the operator.
        candidate = (state.peak_price * (1 + target_distance_pct / 100) if is_long else state.trough_price * (1 - target_distance_pct / 100))
        if state.target_price is None:
            state.target_price = candidate
        elif is_long:
            state.target_price = max(state.target_price, candidate)
        else:
            state.target_price = min(state.target_price, candidate)
    else:
        state.trailing_armed = state.trailing_armed or favorable_move_pct >= max(0.08, volatility_pct)
    trail_distance_pct = max(0.04, volatility_pct * (0.65 + momentum_strength * 0.35))
    if state.trailing_armed and pullback_pct >= trail_distance_pct:
        reason = "TRAILING_PROFIT_RETRACE"
    elif reversal:
        reason = "MOMENTUM_REVERSAL"
    else:
        reason = None
    # When price reaches the adaptive target, take profit if momentum is no
    # longer aligned; otherwise extend the target and keep following the move.
    target_reached = state.target_price is not None and (
        price >= state.target_price if is_long else price <= state.target_price
    )
    if reason is None and target_reached and not aligned:
        reason = "MOMENTUM_TARGET_REACHED"
    return {
        "exit": reason is not None,
        "reason": reason,
        "price": price,
        "delta_share_pct": round(delta_share * 100, 2),
        "top10_imbalance_pct": round(imbalance * 100, 2),
        "momentum_strength": round(momentum_strength, 4),
        "volatility_pct": round(volatility_pct, 4),
        "favorable_move_pct": round(favorable_move_pct, 4),
        "target_price": state.target_price,
        "trailing_armed": state.trailing_armed,
        "trail_distance_pct": round(trail_distance_pct, 4),
        "pullback_pct": round(pullback_pct, 4),
        "aligned": aligned,
        "captured_at_ms": int(captured_at_ms),
    }


def calculate_emergency_stop(*, side: str, entry_price: float,
                             recent_prices: list[float], price_tick: float) -> float:
    """Volatility-scaled exchange-side catastrophe stop, not a profit target."""
    entry = _finite_positive(entry_price, "entry_price")
    tick = _finite_positive(price_tick, "price_tick")
    valid = [float(p) for p in recent_prices if math.isfinite(float(p)) and float(p) > 0]
    range_pct = ((max(valid) - min(valid)) / entry * 100) if len(valid) >= 3 else 0.0
    distance_pct = max(0.35, range_pct * 2.0)
    raw = entry * (1 - distance_pct / 100 if side == "BUY" else 1 + distance_pct / 100)
    # Round away from the entry so the stop remains on the protective side.
    ticks = math.floor(raw / tick) if side == "BUY" else math.ceil(raw / tick)
    trigger = ticks * tick
    if trigger <= 0 or (side == "BUY" and trigger >= entry) or (side == "SELL" and trigger <= entry):
        raise ValueError("Could not calculate a valid emergency protective stop")
    return trigger
