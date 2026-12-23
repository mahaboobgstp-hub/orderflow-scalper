"""Independent sudden-market-shock detector for Momentum Survival exits.

This detector is deliberately standalone: it consumes only the executor's
public Binance book/trade buffers and does not call Flow, PyTorch, Time, or
any entry/risk engine. A confirmed shock is an emergency exit trigger.
"""
from __future__ import annotations

import math
from statistics import median
from typing import Any


class HazardousEntryDetector:
    """Confirm abrupt adverse pressure using independent market microstructure."""

    def __init__(
        self,
        *,
        max_book_age_ms: int = 1200,
        max_trade_age_ms: int = 2500,
        baseline_min_age_ms: int = 5000,
        baseline_max_age_ms: int = 30000,
        recent_window_ms: int = 1500,
        min_price_adverse_bps: float = 8.0,
        min_opposing_burst_ratio: float = 3.0,
        max_support_depth_ratio: float = 0.60,
        min_spread_expansion_ratio: float = 1.8,
    ):
        self.max_book_age_ms = max_book_age_ms
        self.max_trade_age_ms = max_trade_age_ms
        self.baseline_min_age_ms = baseline_min_age_ms
        self.baseline_max_age_ms = baseline_max_age_ms
        self.recent_window_ms = recent_window_ms
        self.min_price_adverse_bps = min_price_adverse_bps
        self.min_opposing_burst_ratio = min_opposing_burst_ratio
        self.max_support_depth_ratio = max_support_depth_ratio
        self.min_spread_expansion_ratio = min_spread_expansion_ratio

    @staticmethod
    def _finite(value: Any) -> float | None:
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return number if math.isfinite(number) else None

    @staticmethod
    def _support_qty(book: dict[str, Any], side: str) -> float:
        levels = book.get("bids" if side == "BUY" else "asks", [])
        return sum(float(row[1]) for row in levels[:5])

    def evaluate(
        self,
        *,
        side: str,
        book_history: list[dict[str, Any]],
        trades: list[tuple[int, float, bool]],
        now_ms: int,
    ) -> dict[str, Any]:
        side = str(side or "").upper()
        if side not in {"BUY", "SELL"}:
            return {"confirmed": False, "reason": "INVALID_POSITION_SIDE"}
        if not book_history or not trades:
            return {"confirmed": False, "reason": "HAZARD_DATA_NOT_READY"}
        latest = book_history[-1]
        latest_ts = int(latest.get("ts", 0))
        if now_ms - latest_ts < 0 or now_ms - latest_ts > self.max_book_age_ms:
            return {"confirmed": False, "reason": "HAZARD_BOOK_STALE"}
        if now_ms - int(trades[-1][0]) < 0 or now_ms - int(trades[-1][0]) > self.max_trade_age_ms:
            return {"confirmed": False, "reason": "HAZARD_TRADES_STALE"}

        baseline_books = [
            row for row in book_history[:-1]
            if self.baseline_min_age_ms <= now_ms - int(row.get("ts", 0)) <= self.baseline_max_age_ms
        ]
        if len(baseline_books) < 3:
            return {"confirmed": False, "reason": "HAZARD_BASELINE_WARMING_UP"}

        # Binance buyer_is_maker=True denotes an aggressive sell; False an
        # aggressive buy. Those are opposing for BUY and SELL positions,
        # respectively.
        opposing_flag = side == "BUY"
        recent_cutoff = now_ms - self.recent_window_ms
        baseline_cutoff = now_ms - self.baseline_max_age_ms
        baseline_end = now_ms - self.baseline_min_age_ms
        recent_qty = sum(
            qty for ts, qty, buyer_maker in trades
            if recent_cutoff <= ts <= now_ms and buyer_maker is opposing_flag
        )
        baseline_qty = sum(
            qty for ts, qty, buyer_maker in trades
            if baseline_cutoff <= ts < baseline_end and buyer_maker is opposing_flag
        )
        baseline_seconds = max(1.0, (self.baseline_max_age_ms - self.baseline_min_age_ms) / 1000)
        recent_rate = recent_qty / (self.recent_window_ms / 1000)
        baseline_rate = baseline_qty / baseline_seconds
        burst_ratio = recent_rate / max(baseline_rate, 1e-12)
        if baseline_qty <= 0:
            return {
                "confirmed": False, "reason": "HAZARD_TRADE_BASELINE_UNAVAILABLE",
                "recent_opposing_qty": recent_qty, "baseline_opposing_qty": baseline_qty,
            }

        # Compare the current book with the nearest sample at least 1.5 s old.
        prior_candidates = [
            row for row in book_history[:-1]
            if self.recent_window_ms <= now_ms - int(row.get("ts", 0)) <= self.baseline_max_age_ms
        ]
        if not prior_candidates:
            return {"confirmed": False, "reason": "HAZARD_PRICE_BASELINE_UNAVAILABLE"}
        prior = min(prior_candidates, key=lambda row: abs(
            (now_ms - int(row.get("ts", 0))) - self.recent_window_ms
        ))
        prior_mid = self._finite(prior.get("mid"))
        current_mid = self._finite(latest.get("mid"))
        if prior_mid is None or current_mid is None or prior_mid <= 0:
            return {"confirmed": False, "reason": "HAZARD_INVALID_PRICE"}
        raw_move_bps = (current_mid - prior_mid) / prior_mid * 10000
        price_adverse_bps = -raw_move_bps if side == "BUY" else raw_move_bps

        baseline_depths = [self._support_qty(row, side) for row in baseline_books]
        baseline_spreads = [self._finite(row.get("spread_bps")) for row in baseline_books]
        baseline_depth = median([x for x in baseline_depths if math.isfinite(x)]) if baseline_depths else 0.0
        spread_values = [x for x in baseline_spreads if x is not None and x >= 0]
        baseline_spread = median(spread_values) if spread_values else 0.0
        current_depth = self._support_qty(latest, side)
        current_spread = self._finite(latest.get("spread_bps")) or 0.0
        depth_ratio = current_depth / baseline_depth if baseline_depth > 0 else 1.0
        spread_ratio = current_spread / baseline_spread if baseline_spread > 0 else 1.0

        opposing_burst = burst_ratio >= self.min_opposing_burst_ratio
        adverse_price_shock = price_adverse_bps >= self.min_price_adverse_bps
        liquidity_spread_shock = (
            depth_ratio <= self.max_support_depth_ratio
            and spread_ratio >= self.min_spread_expansion_ratio
        )
        confirmed = opposing_burst and (adverse_price_shock or liquidity_spread_shock)
        return {
            "confirmed": confirmed,
            "reason": "HAZARDOUS_ENTRY_CONFIRMED" if confirmed else "NO_CONFIRMED_HAZARD",
            "price_adverse_bps": round(price_adverse_bps, 4),
            "opposing_burst_ratio": round(burst_ratio, 4),
            "support_depth_ratio": round(depth_ratio, 4),
            "spread_ratio": round(spread_ratio, 4),
            "recent_opposing_qty": recent_qty,
            "baseline_opposing_qty": baseline_qty,
            "opposing_burst": opposing_burst,
            "adverse_price_shock": adverse_price_shock,
            "liquidity_spread_shock": liquidity_spread_shock,
        }
