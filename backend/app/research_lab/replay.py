"""Deterministic replay and side-adjusted first-passage labels for research data."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable


@dataclass(frozen=True)
class MarketPoint:
    timestamp_ms: int
    mid: float
    bid_depth: float
    ask_depth: float
    trade_delta: float


def replay_events(rows: Iterable[dict[str, Any]]) -> list[MarketPoint]:
    """Reconstruct best mid and top-N depth from stored snapshot/depth/trade rows.

    Feed gaps invalidate the current book until a new snapshot is encountered.
    Event rows must be ordered by id (recording order), never by arrival of async
    persistence batches. Exchange timestamps are retained for feature timing.
    """
    bids: dict[float, float] = {}
    asks: dict[float, float] = {}
    valid = False
    points: list[MarketPoint] = []
    trade_delta = 0.0
    for row in rows:
        kind = row.get("event_type")
        payload = row.get("payload") or {}
        if kind == "FEED_GAP":
            valid = False
            continue
        if kind == "SESSION" and payload.get("kind") == "SNAPSHOT":
            bids = {float(p): float(q) for p, q in payload.get("bids", []) if float(q) > 0}
            asks = {float(p): float(q) for p, q in payload.get("asks", []) if float(q) > 0}
            valid = bool(bids and asks and max(bids) < min(asks))
            continue
        if kind == "DEPTH" and valid:
            for price, qty in payload.get("b", []):
                p, q = float(price), float(qty)
                if q <= 0:
                    bids.pop(p, None)
                else:
                    bids[p] = q
            for price, qty in payload.get("a", []):
                p, q = float(price), float(qty)
                if q <= 0:
                    asks.pop(p, None)
                else:
                    asks[p] = q
            if not bids or not asks or max(bids) >= min(asks):
                valid = False
                continue
        elif kind == "AGG_TRADE":
            qty = float(payload.get("q", 0))
            trade_delta += -qty if payload.get("m") else qty
            if not valid:
                continue
        else:
            continue
        if not valid:
            continue
        best_bid, best_ask = max(bids), min(asks)
        ts = row.get("exchange_event_ms")
        if ts is None:
            continue
        points.append(MarketPoint(
            int(ts), (best_bid + best_ask) / 2,
            sum(p * q for p, q in sorted(bids.items(), reverse=True)[:20]),
            sum(p * q for p, q in sorted(asks.items())[:20]),
            trade_delta,
        ))
    return points


def first_passage_labels(points: list[MarketPoint], origin_index: int,
                         side: str, favourable_bps: float, adverse_bps: float,
                         horizon_ms: int) -> dict[str, Any]:
    """Label which barrier is hit first; unresolved horizons are right-censored."""
    if side not in ("BUY", "SELL") or not (0 < favourable_bps and 0 < adverse_bps and horizon_ms > 0):
        raise ValueError("invalid side, barrier or horizon")
    if origin_index < 0 or origin_index >= len(points):
        raise IndexError("origin_index outside replay")
    origin = points[origin_index]
    sign = 1.0 if side == "BUY" else -1.0
    favourable = origin.mid * (1 + sign * favourable_bps / 10000)
    adverse = origin.mid * (1 - sign * adverse_bps / 10000)
    deadline = origin.timestamp_ms + horizon_ms
    for point in points[origin_index + 1:]:
        if point.timestamp_ms > deadline:
            break
        if (point.mid - favourable) * sign >= 0:
            return {"event": "FAVOURABLE_FIRST", "duration_ms": point.timestamp_ms - origin.timestamp_ms,
                    "event_observed": True, "side": side}
        if (point.mid - adverse) * sign <= 0:
            return {"event": "ADVERSE_FIRST", "duration_ms": point.timestamp_ms - origin.timestamp_ms,
                    "event_observed": True, "side": side}
    observed_until = min(points[-1].timestamp_ms, deadline) if points else origin.timestamp_ms
    return {"event": "CENSORED", "duration_ms": max(0, observed_until - origin.timestamp_ms),
            "event_observed": False, "side": side}
