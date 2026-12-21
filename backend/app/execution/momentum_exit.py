"""Fee-aware momentum and trailing profit protection for independent Demo Flow.

The fee model mirrors the verified Binance Demo taker fills: 0.05% per side.
It estimates round-trip commission from each position's entry and current
exit notionals. Funding and slippage are included in estimated net P&L.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import math
from typing import Any

DEFAULT_TAKER_FEE_RATE = 0.0005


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
    pending_client_algo_id: str | None = None
    take_profit_order_id: str | None = None
    take_profit_trigger: float | None = None
    pending_take_profit_client_algo_id: str | None = None
    protection_status: str = "UNPROTECTED"
    protection_error: str | None = None
    pending_close_client_order_id: str | None = None
    created_at_ms: int = 0
    slippage_bps_per_side: float = 2.0
    expected_funding_cost_usdt: float = 0.0
    strategy_id: str = "INDEPENDENT_FLOW"


def _finite_positive(value: Any, label: str) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{label} must be a positive finite number") from exc
    if not math.isfinite(result) or result <= 0:
        raise ValueError(f"{label} must be a positive finite number")
    return result


def calculate_fee_aware_pnl(*, side: str, entry_price: float, current_price: float,
                            quantity: float, taker_fee_rate: float = DEFAULT_TAKER_FEE_RATE,
                            slippage_bps_per_side: float = 2.0,
                            funding_cost_usdt: float = 0.0) -> dict:
    """Estimate net P&L after round-trip fees, slippage and expected funding."""
    entry = _finite_positive(entry_price, "entry_price")
    current = _finite_positive(current_price, "current_price")
    qty = _finite_positive(quantity, "quantity")
    rate = float(taker_fee_rate)
    if not math.isfinite(rate) or rate < 0 or rate >= 1:
        raise ValueError("taker_fee_rate must be finite and between 0 and 1")
    normalized_side = str(side).upper()
    if normalized_side not in {"BUY", "SELL"}:
        raise ValueError("side must be BUY or SELL")
    entry_notional = entry * qty
    exit_notional = current * qty
    gross = (current - entry) * qty if normalized_side == "BUY" else (entry - current) * qty
    entry_fee = entry_notional * rate
    expected_exit_fee = exit_notional * rate
    total_fees = entry_fee + expected_exit_fee
    slippage_bps = float(slippage_bps_per_side)
    funding_cost = float(funding_cost_usdt)
    if not math.isfinite(slippage_bps) or slippage_bps < 0:
        raise ValueError("slippage_bps_per_side must be finite and non-negative")
    if not math.isfinite(funding_cost) or funding_cost < 0:
        raise ValueError("funding_cost_usdt must be finite and non-negative")
    estimated_slippage = (entry_notional + exit_notional) * slippage_bps / 10000.0
    estimated_total_costs = total_fees + estimated_slippage + funding_cost
    return {
        "gross_unrealized_pnl_usdt": gross,
        "entry_fee_estimate_usdt": entry_fee,
        "expected_exit_fee_usdt": expected_exit_fee,
        "estimated_round_trip_fees_usdt": total_fees,
        "estimated_round_trip_slippage_usdt": estimated_slippage,
        "estimated_funding_cost_usdt": funding_cost,
        "estimated_total_round_trip_costs_usdt": estimated_total_costs,
        "estimated_net_unrealized_pnl_usdt": gross - estimated_total_costs,
        "entry_notional_usdt": entry_notional,
        "estimated_exit_notional_usdt": exit_notional,
        "taker_fee_rate_per_side": rate,
    }


def update_exit_decision(state: MomentumExitState, *, price: float,
                         aggressive_buy_usdt: float, aggressive_sell_usdt: float,
                         top10_imbalance_pct: float, captured_at_ms: int,
                         taker_fee_rate: float = DEFAULT_TAKER_FEE_RATE) -> dict:
    """Update adaptive target/trailing state and return the first valid exit."""
    price = _finite_positive(price, "price")
    buy = max(0.0, float(aggressive_buy_usdt or 0))
    sell = max(0.0, float(aggressive_sell_usdt or 0))
    gross = buy + sell
    delta_share = (buy - sell) / gross if gross else 0.0
    imbalance = float(top10_imbalance_pct or 0.0) / 100.0
    state.samples.append((int(captured_at_ms), price))
    is_long = state.side == "BUY"
    if is_long:
        state.peak_price = max(state.peak_price, price)
        favorable_move_pct = max(0.0, (state.peak_price / state.entry_price - 1) * 100)
        aligned = delta_share >= 0.20 and imbalance >= 0.0
        reversal = delta_share <= -0.25 and imbalance <= -0.03
        pullback_pct = max(0.0, (state.peak_price - price) / state.peak_price * 100)
    else:
        state.trough_price = min(state.trough_price, price)
        favorable_move_pct = max(0.0, (state.entry_price / state.trough_price - 1) * 100)
        aligned = delta_share <= -0.20 and imbalance <= 0.0
        reversal = delta_share >= 0.25 and imbalance >= 0.03
        pullback_pct = max(0.0, (price - state.trough_price) / state.trough_price * 100)

    fee_pnl = calculate_fee_aware_pnl(
        side=state.side, entry_price=state.entry_price, current_price=price,
        quantity=state.quantity, taker_fee_rate=taker_fee_rate,
        slippage_bps_per_side=state.slippage_bps_per_side,
        funding_cost_usdt=state.expected_funding_cost_usdt,
    )
    net_profit = fee_pnl["estimated_net_unrealized_pnl_usdt"]
    net_profitable = net_profit > 0

    prices = [sample[1] for sample in state.samples]
    observed_range_pct = ((max(prices) - min(prices)) / price * 100) if len(prices) >= 3 else 0.0
    volatility_pct = max(0.04, observed_range_pct)
    momentum_strength = min(1.0, abs(delta_share) * 0.7 + abs(imbalance) * 0.3)
    target_distance_pct = max(0.08, volatility_pct * (1.5 + momentum_strength * 1.5))
    if aligned:
        candidate = (state.peak_price * (1 + target_distance_pct / 100) if is_long
                     else state.trough_price * (1 - target_distance_pct / 100))
        if state.target_price is None:
            state.target_price = candidate
        elif is_long:
            state.target_price = max(state.target_price, candidate)
        else:
            state.target_price = min(state.target_price, candidate)

    # Arm profit trailing only after the favourable excursion has covered the
    # estimated round-trip fee burden plus a small buffer. This prevents a
    # nominal gross gain that is still net-negative from being called protected.
    fee_break_even_pct = (fee_pnl["estimated_total_round_trip_costs_usdt"] /
                          max(fee_pnl["entry_notional_usdt"], 1e-12)) * 100
    arm_threshold_pct = max(0.08, fee_break_even_pct + 0.02)
    if net_profitable and favorable_move_pct >= arm_threshold_pct:
        state.trailing_armed = True

    # Trailing retracement is a price-giveback rule, not a volatility rule.
    # Once armed, close after a fixed 0.10% pullback from the best favourable
    # price. Volatility and momentum may shape the target, but must never widen
    # the amount of already-earned profit that is allowed to be given back.
    trail_distance_pct = 0.10
    reason = None
    # A confirmed opposing aggressive-flow + depth signal now protects a
    # profitable position immediately; it no longer waits for price to cross
    # the entry price. Trailing retrace remains a separate exit path.
    if net_profitable and reversal:
        reason = "MOMENTUM_WEAKENING_PROFIT_PROTECTION"
    elif state.trailing_armed and net_profitable and pullback_pct >= trail_distance_pct:
        reason = "TRAILING_PROFIT_RETRACE"

    target_reached = state.target_price is not None and (
        price >= state.target_price if is_long else price <= state.target_price
    )
    if reason is None and net_profitable and target_reached and not aligned:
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
        "net_profitable_after_estimated_fees": net_profitable,
        "fee_break_even_move_pct": round(fee_break_even_pct, 4),
        **{key: round(value, 8) for key, value in fee_pnl.items()
           if key.endswith("_usdt")},
        "captured_at_ms": int(captured_at_ms),
    }



def calculate_momentum_bracket(*, side: str, entry_price: float, quantity: float,
                               aggressive_buy_usdt: float, aggressive_sell_usdt: float,
                               top10_imbalance_pct: float, spread_bps: float,
                               price_tick: float, taker_fee_rate: float = DEFAULT_TAKER_FEE_RATE,
                               slippage_bps_per_side: float = 2.0,
                               funding_rate: float = 0.0,
                               funding_events: float = 0.0) -> dict:
    """Calculate a fixed, entry-specific TP/SL from live flow and execution costs."""
    entry = _finite_positive(entry_price, "entry_price")
    qty = _finite_positive(quantity, "quantity")
    tick = _finite_positive(price_tick, "price_tick")
    side = str(side).upper()
    if side not in {"BUY", "SELL"}:
        raise ValueError("side must be BUY or SELL")
    buy = max(0.0, float(aggressive_buy_usdt or 0))
    sell = max(0.0, float(aggressive_sell_usdt or 0))
    gross = buy + sell
    delta = (buy - sell) / gross if gross else 0.0
    imbalance = float(top10_imbalance_pct or 0.0) / 100.0
    spread = max(0.0, float(spread_bps or 0.0))
    strength = min(1.0, max(0.0, (abs(delta) * 0.65 + abs(imbalance) * 0.35)))
    aligned = (delta > 0 and imbalance > 0) if side == "BUY" else (delta < 0 and imbalance < 0)
    if not aligned or strength < 0.25:
        raise ValueError("Momentum is not sufficiently aligned to calculate a bracket")
    # TP must clear both taker commissions, the full quoted spread, a
    # two-sided slippage reserve, and adverse funding expected before exit.
    fee_rate = float(taker_fee_rate)
    slippage_side_bps = float(slippage_bps_per_side)
    funding = float(funding_rate)
    funding_count = float(funding_events)
    if not math.isfinite(fee_rate) or fee_rate < 0 or fee_rate >= 1:
        raise ValueError("taker_fee_rate must be finite and between 0 and 1")
    if not math.isfinite(slippage_side_bps) or slippage_side_bps < 0:
        raise ValueError("slippage_bps_per_side must be finite and non-negative")
    if not math.isfinite(funding) or not math.isfinite(funding_count) or funding_count < 0:
        raise ValueError("funding rate/events must be finite and funding_events non-negative")
    fee_round_trip_pct = 2.0 * fee_rate * 100.0
    spread_cost_pct = spread / 100.0
    slippage_round_trip_pct = 2.0 * slippage_side_bps / 100.0
    adverse_funding_rate = max(0.0, funding if side == "BUY" else -funding)
    funding_cost_pct = adverse_funding_rate * funding_count * 100.0
    safety_buffer_pct = 0.02
    tp_cost_floor_pct = (fee_round_trip_pct + spread_cost_pct
                         + slippage_round_trip_pct + funding_cost_pct
                         + safety_buffer_pct)
    tp_pct = max(0.15, tp_cost_floor_pct + strength * 0.10)
    # Keep the hard stop independent and bounded; stronger confirmed flow permits
    # a slightly tighter stop, while weaker qualified flow receives more room.
    sl_pct = max(0.25, min(0.40, 0.40 - strength * 0.15))
    tp_raw = entry * (1.0 + tp_pct / 100.0 if side == "BUY" else 1.0 - tp_pct / 100.0)
    sl_raw = entry * (1.0 - sl_pct / 100.0 if side == "BUY" else 1.0 + sl_pct / 100.0)
    tp_units = math.floor(tp_raw / tick) if side == "BUY" else math.ceil(tp_raw / tick)
    sl_units = math.ceil(sl_raw / tick) if side == "BUY" else math.floor(sl_raw / tick)
    tp = tp_units * tick
    sl = sl_units * tick
    if (side == "BUY" and not (sl < entry < tp)) or (side == "SELL" and not (tp < entry < sl)):
        raise ValueError("Calculated TP/SL are not on valid protective sides of entry")
    return {"take_profit": tp, "stop_loss": sl, "tp_distance_pct": tp_pct,
            "sl_distance_pct": sl_pct, "momentum_strength": strength,
            "delta_share_pct": delta * 100.0, "top10_imbalance_pct": imbalance * 100.0,
            "spread_bps": spread, "estimated_round_trip_fee_pct": fee_round_trip_pct,
            "estimated_spread_cost_pct": spread_cost_pct,
            "estimated_round_trip_slippage_pct": slippage_round_trip_pct,
            "estimated_funding_cost_pct": funding_cost_pct,
            "estimated_total_cost_floor_pct": tp_cost_floor_pct,
            "taker_fee_rate_per_side": fee_rate,
            "slippage_bps_per_side": slippage_side_bps,
            "funding_rate": funding, "funding_events": funding_count}


def calculate_emergency_stop(*, side: str, entry_price: float,
                             recent_prices: list[float], price_tick: float) -> float:
    """Volatility-scaled exchange-side catastrophe stop, not a profit target."""
    entry = _finite_positive(entry_price, "entry_price")
    tick = _finite_positive(price_tick, "price_tick")
    valid = [float(p) for p in recent_prices if math.isfinite(float(p)) and float(p) > 0]
    range_pct = ((max(valid) - min(valid)) / entry * 100) if len(valid) >= 3 else 0.0
    distance_pct = max(0.35, range_pct * 2.0)
    raw = entry * (1 - distance_pct / 100 if side == "BUY" else 1 + distance_pct / 100)
    ticks = math.floor(raw / tick) if side == "BUY" else math.ceil(raw / tick)
    trigger = ticks * tick
    if trigger <= 0 or (side == "BUY" and trigger >= entry) or (side == "SELL" and trigger <= entry):
        raise ValueError("Could not calculate a valid emergency protective stop")
    return trigger
