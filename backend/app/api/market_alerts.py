"""Read-only market suitability checks for operator notifications.

This module is deliberately isolated from all strategy, risk, order and position
execution services. It only consumes the existing public Binance Futures scanner.
"""
from __future__ import annotations

import math
import os
import statistics
import time
from datetime import datetime, timezone

from fastapi import APIRouter, Header, HTTPException, Request

from app.services.operator_control import _auth as control_auth

router = APIRouter(prefix="/api/market-alerts", tags=["market-alerts"])
MIN_ALERT_SCORE = 60.0
ROUND_TRIP_FEE_PCT = float(os.getenv("ORDERFLOW_TAKER_ROUND_TRIP_FEE_PCT", "0.20"))
ROUND_TRIP_SLIPPAGE_PCT = float(os.getenv("ORDERFLOW_ESTIMATED_ROUND_TRIP_SLIPPAGE_PCT", "0.04"))


def _number(value, default=0.0):
    try:
        result = float(value)
        return result if math.isfinite(result) else default
    except (TypeError, ValueError, OverflowError):
        return default


def _clamp(value, low=0.0, high=100.0):
    return max(low, min(high, value))


def _symbol_evidence(row):
    candles = row.get("candles_1m") if isinstance(row.get("candles_1m"), list) else []
    candles = [c for c in candles if isinstance(c, dict)]
    if len(candles) < 20:
        return None
    recent = candles[-15:]
    prior = candles[-30:-15] if len(candles) >= 30 else candles[:-15]
    if len(prior) < 5:
        return None
    first = _number(recent[0].get("open"))
    last = _number(recent[-1].get("close"))
    if first <= 0 or last <= 0:
        return None
    high = max(_number(c.get("high")) for c in recent)
    low = min(_number(c.get("low")) for c in recent)
    range_pct = (high - low) / first * 100.0
    net_pct = (last - first) / first * 100.0
    path_pct = sum(
        abs(_number(b.get("close")) - _number(a.get("close"))) / max(_number(a.get("close")), 1e-12) * 100.0
        for a, b in zip(recent, recent[1:])
    )
    efficiency = abs(net_pct) / max(path_pct, 1e-9)
    recent_volume = sum(_number(c.get("volume")) * _number(c.get("close")) for c in recent)
    prior_volume = sum(_number(c.get("volume")) * _number(c.get("close")) for c in prior)
    volume_ratio = recent_volume / prior_volume if prior_volume > 0 else 0.0
    spread_pct = _number(row.get("spread_pct"))
    # Expected directional movement is deliberately compared with estimated
    # round-trip taker fees plus slippage, not with a 24h change.
    friction_pct = max(0.0, ROUND_TRIP_FEE_PCT + ROUND_TRIP_SLIPPAGE_PCT)
    edge_multiple = abs(net_pct) / max(friction_pct, 1e-6)
    return {
        "symbol": row.get("symbol"),
        "range_15m_pct": round(range_pct, 5),
        "net_move_15m_pct": round(net_pct, 5),
        "directional_efficiency": round(efficiency, 4),
        "volume_ratio": round(volume_ratio, 3),
        "spread_pct": round(spread_pct, 5),
        "edge_multiple": round(edge_multiple, 3),
    }


def calculate_market_score(scan):
    rows = scan.get("markets", []) if isinstance(scan, dict) else []
    evidence = [item for item in (_symbol_evidence(row) for row in rows) if item]
    if len(evidence) < 5:
        raise ValueError(f"Insufficient fresh 1-minute candle history: {len(evidence)} symbols; need at least 5")

    ranges = [x["range_15m_pct"] for x in evidence]
    efficiencies = [x["directional_efficiency"] for x in evidence]
    volume_ratios = [x["volume_ratio"] for x in evidence]
    spreads = [x["spread_pct"] for x in evidence]
    edge = [x["edge_multiple"] for x in evidence]
    movers = [x for x in evidence if abs(x["net_move_15m_pct"]) >= 0.04]
    positive = sum(x["net_move_15m_pct"] > 0 for x in movers)
    negative = sum(x["net_move_15m_pct"] < 0 for x in movers)
    breadth = max(positive, negative) / max(len(evidence), 1)

    median_range = statistics.median(ranges)
    median_efficiency = statistics.median(efficiencies)
    median_volume = statistics.median(volume_ratios)
    median_spread = statistics.median(spreads)
    median_edge = statistics.median(edge)

    movement_score = _clamp((median_range / 0.30) * 25.0)
    direction_score = _clamp((median_efficiency / 0.55) * 20.0)
    volume_score = _clamp((median_volume / 1.50) * 15.0)
    breadth_score = _clamp((breadth / 0.65) * 15.0)
    liquidity_score = _clamp((0.10 / max(median_spread, 0.001)) * 15.0)
    fee_edge_score = _clamp((median_edge / 1.50) * 10.0)
    score = round(_clamp(movement_score + direction_score + volume_score + breadth_score + liquidity_score + fee_edge_score), 1)

    if median_range < 0.08 or median_edge < 0.5:
        regime = "LOW_MOVEMENT_OR_FEE_DOMINATED"
    elif median_efficiency < 0.25:
        regime = "CHOPPY"
    elif breadth < 0.30:
        regime = "MIXED_BREADTH"
    else:
        regime = "DIRECTIONAL_OR_ACTIVE"

    leaders = sorted(evidence, key=lambda x: abs(x["net_move_15m_pct"]), reverse=True)[:5]
    return {
        "score": score,
        "threshold": MIN_ALERT_SCORE,
        "notify": score >= MIN_ALERT_SCORE,
        "scanned_at": datetime.now(timezone.utc).isoformat(),
        "scanned_at_ms": int(time.time() * 1000),
        "regime": regime,
        "sample_size": len(evidence),
        "components": {
            "movement": round(movement_score, 1),
            "directional_persistence": round(direction_score, 1),
            "volume_confirmation": round(volume_score, 1),
            "market_breadth": round(breadth_score, 1),
            "liquidity": round(liquidity_score, 1),
            "fee_adjusted_edge": round(fee_edge_score, 1),
        },
        "diagnostics": {
            "median_15m_range_pct": round(median_range, 5),
            "median_directional_efficiency": round(median_efficiency, 4),
            "median_volume_ratio": round(median_volume, 3),
            "median_spread_pct": round(median_spread, 5),
            "median_move_to_friction_multiple": round(median_edge, 3),
            "round_trip_fee_pct_assumption": ROUND_TRIP_FEE_PCT,
            "round_trip_slippage_pct_assumption": ROUND_TRIP_SLIPPAGE_PCT,
            "directional_breadth_pct": round(breadth * 100, 1),
        },
        "leaders": leaders,
        "score_note": "Heuristic market-condition score, not a probability, guaranteed edge, or trade signal. It does not place or authorize orders.",
    }


@router.get("/check")
async def check_market_suitability(request: Request, x_control_token: str | None = Header(default=None)):
    control_auth(x_control_token)
    scanner = getattr(request.app.state, "coin_scanner", None)
    if scanner is None:
        raise HTTPException(status_code=503, detail="Market scanner is not initialized")
    try:
        scan = await scanner.scan(limit=50, include_rejected=True)
        return calculate_market_score(scan)
    except ValueError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Market suitability check failed: {exc}")
