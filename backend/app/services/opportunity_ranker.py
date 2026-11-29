"""Phase C: explainable watchlist opportunity ranking.

Read-only ranking. Component maxima sum to 100; scores are heuristics,
not probabilities, signals, or execution instructions.
"""
from __future__ import annotations

import math
from typing import Any


class OpportunityRanker:
    """Rank scanner rows using transparent, bounded quality proxies."""

    WEIGHTS = {
        "volume": 25.0,
        "spread": 20.0,
        "range": 15.0,
        "trade_activity": 20.0,
        "momentum_proxy": 15.0,
        "activity_acceleration": 5.0,
    }

    def __init__(self, min_volume_usdt: float = 5_000_000,
                 max_spread_pct: float = 0.12,
                 preferred_range_pct: float = 8.0):
        self.min_volume_usdt = max(float(min_volume_usdt), 1.0)
        self.max_spread_pct = max(float(max_spread_pct), 0.0001)
        self.preferred_range_pct = max(float(preferred_range_pct), 0.1)

    @staticmethod
    def _num(row: dict[str, Any], key: str, default: float = 0.0) -> float:
        try:
            value = float(row.get(key))
            return value if math.isfinite(value) else default
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _cap(value: float, ceiling: float) -> float:
        return max(0.0, min(ceiling, value))

    def rank(self, rows: list[dict[str, Any]]) -> dict[str, Any]:
        ranked = []
        for source in rows:
            if not isinstance(source, dict) or not source.get("symbol"):
                continue
            row = dict(source)
            # Scanner's actual field name is quote_volume_24h.
            volume = self._num(row, "quote_volume_24h")
            spread = self._num(row, "spread_pct")
            range_pct = self._num(row, "range_24h_pct")
            trades = self._num(row, "trade_count_24h")
            momentum = self._num(row, "price_change_24h_pct")
            accel = row.get("volume_acceleration_ratio_5m")
            try:
                accel = float(accel) if accel is not None else None
                if accel is not None and not math.isfinite(accel):
                    accel = None
            except (TypeError, ValueError):
                accel = None

            volume_score = self._cap(volume / self.min_volume_usdt * self.WEIGHTS["volume"], self.WEIGHTS["volume"])
            spread_score = self._cap((self.max_spread_pct / max(spread, 0.0001)) * self.WEIGHTS["spread"], self.WEIGHTS["spread"]) if spread > 0 else self.WEIGHTS["spread"]
            range_score = self._cap((range_pct / self.preferred_range_pct) * self.WEIGHTS["range"], self.WEIGHTS["range"])
            activity_score = self._cap(trades / 10000 * self.WEIGHTS["trade_activity"], self.WEIGHTS["trade_activity"])
            momentum_score = self._cap((momentum + 10) * 0.75, self.WEIGHTS["momentum_proxy"])
            # Only reward acceleration above baseline (1x); stable/cooling flow gets 0.
            acceleration_score = self._cap((accel - 1.0) * 5.0, self.WEIGHTS["activity_acceleration"]) if accel is not None else 0.0
            components = {
                "volume": volume_score,
                "spread": spread_score,
                "range": range_score,
                "trade_activity": activity_score,
                "momentum_proxy": momentum_score,
                "activity_acceleration": acceleration_score,
            }
            total = round(sum(components.values()), 2)
            flags = []
            if volume < self.min_volume_usdt:
                flags.append("LOW_VOLUME")
            if spread > self.max_spread_pct:
                flags.append("WIDE_SPREAD")
            if range_pct <= 0:
                flags.append("RANGE_UNAVAILABLE")
            if accel is None:
                flags.append("ACTIVITY_ACCELERATION_UNAVAILABLE")
            row["phase_c_score"] = total
            row["phase_c_score_components"] = {key: round(value, 2) for key, value in components.items()}
            row["phase_c_quality_flags"] = flags
            row["phase_c_review_status"] = "REVIEW_CANDIDATE" if not flags[:2] and range_pct > 0 else "FILTERED"
            row["phase_c_score_note"] = "Bounded 0-100 heuristic ranking only; not a probability or trade signal."
            ranked.append(row)
        ranked.sort(key=lambda item: item.get("phase_c_score", 0), reverse=True)
        for index, row in enumerate(ranked, start=1):
            row["phase_c_rank"] = index
        return {
            "scanner": "phase_c_opportunity_ranker",
            "mode": "READ_ONLY_PUBLIC_MARKET_DATA",
            "trade_signal": False,
            "execution_enabled": False,
            "candidate_count": sum(1 for row in ranked if row["phase_c_review_status"] == "REVIEW_CANDIDATE"),
            "ranked_count": len(ranked),
            "score_maximum": 100,
            "score_weights": self.WEIGHTS.copy(),
            "score_note": "Scores are bounded, transparent heuristics and do not predict outcomes.",
            "markets": ranked,
        }
