
"""Flow-only entry-quality predictors built from 250 ms market observations.

The four estimates are empirical, side-conditioned diagnostics over a rolling
five-minute tape. They are not guarantees. Entry is fail-closed until the
symbol has a fresh, sufficiently populated baseline.
"""
from __future__ import annotations

def flow_five_second_quality_gate_enabled() -> bool:
    """Return whether the Flow five-second quality admission gate is enabled."""
    import os
    return os.getenv("FLOW_FIVE_SECOND_QUALITY_GATE_ENABLED", "true").strip().lower() not in {
        "0", "false", "no", "off", "disabled",
    }



import math
from statistics import median
from typing import Any


class FlowEntryQualityPredictor:
    HORIZON_MS = 5_000
    SAMPLE_INTERVAL_MS = 250
    HISTORY_WINDOW_MS = 300_000
    # Opportunity-expansion profile: retain all four checks, but reduce their
    # selectivity while collecting more Demo observations. These are provisional
    # admission thresholds, not claims of improved profitability.
    MIN_HISTORY_MS = 35_000
    MIN_VALID_WINDOWS = 6
    MIN_SURVIVAL_PROBABILITY = 0.55
    MAX_HAZARD_PROBABILITY = 0.55
    MAX_ADVERSE_TO_FAVOURABLE_RATIO = 1.75
    MAX_SAMPLE_AGE_MS = 1_000
    SLIPPAGE_RESERVE_BPS_PER_SIDE = 1.0
    # Keep cost-adjusted diagnostics available, but do not use them to admit or block entries.
    COST_ADJUSTED_PROFITABILITY_ENABLED = False

    @staticmethod
    def _finite(value: Any) -> float | None:
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return number if math.isfinite(number) else None

    @staticmethod
    def _percentile(values: list[float], probability: float) -> float:
        ordered = sorted(values)
        if not ordered:
            return 0.0
        position = max(0.0, min(1.0, probability)) * (len(ordered) - 1)
        lower = int(math.floor(position))
        upper = int(math.ceil(position))
        if lower == upper:
            return ordered[lower]
        weight = position - lower
        return ordered[lower] * (1.0 - weight) + ordered[upper] * weight

    @classmethod
    def _robust_upper_limit(cls, values: list[float]) -> dict[str, float]:
        center = median(values) if values else 0.0
        mad = median([abs(value - center) for value in values]) if values else 0.0
        robust = center + 5.0 * 1.4826 * mad
        p95 = cls._percentile(values, 0.99)
        return {
            "median_bps": round(center, 6),
            "mad_bps": round(mad, 6),
            "p95_bps": round(cls._percentile(values, 0.95), 6),
            "p99_bps": round(p95, 6),
            "limit_bps": round(max(p95, robust, 1e-6), 6),
        }

    @staticmethod
    def _realized_volatility_bps(window: list[dict[str, Any]]) -> float:
        if len(window) < 2:
            return 0.0
        squared = []
        for left, right in zip(window, window[1:]):
            p0 = float(left["close"])
            p1 = float(right["close"])
            if p0 <= 0 or p1 <= 0:
                continue
            value = math.log(p1 / p0) * 10_000.0
            squared.append(value * value)
        return math.sqrt(sum(squared)) if squared else 0.0

    @staticmethod
    def _window_metrics(window: list[dict[str, Any]], side: str) -> dict[str, float] | None:
        if len(window) != 20:
            return None
        entry = float(window[0]["open"])
        exit_price = float(window[-1]["close"])
        if min(entry, exit_price) <= 0:
            return None
        sign = 1.0 if side == "BUY" else -1.0
        if side == "BUY":
            favourable = max(0.0, (max(float(row["high"]) for row in window) - entry) / entry * 10_000.0)
            adverse = max(0.0, (entry - min(float(row["low"]) for row in window)) / entry * 10_000.0)
            running_peak = entry
            adverse_closes = []
            for row in window:
                running_peak = max(running_peak, float(row["close"]))
                adverse_closes.append((running_peak - float(row["close"])) / running_peak * 10_000.0)
        else:
            favourable = max(0.0, (entry - min(float(row["low"]) for row in window)) / entry * 10_000.0)
            adverse = max(0.0, (max(float(row["high"]) for row in window) - entry) / entry * 10_000.0)
            running_trough = entry
            adverse_closes = []
            for row in window:
                running_trough = min(running_trough, float(row["close"]))
                adverse_closes.append((float(row["close"]) - running_trough) / running_trough * 10_000.0)
        net_return = sign * (exit_price - entry) / entry * 10_000.0
        gross_flow = sum(float(row.get("buy_quote_usdt", 0.0)) + float(row.get("sell_quote_usdt", 0.0)) for row in window)
        signed_flow = sum(float(row.get("buy_quote_usdt", 0.0)) - float(row.get("sell_quote_usdt", 0.0)) for row in window)
        aligned_flow_share = (signed_flow / gross_flow) * sign if gross_flow > 0 else 0.0
        # A hazard must persist across at least two adjacent 250 ms closes.
        # A single isolated wick is retained in MAE but is not a hazard event.
        persistent_adverse_bps = max(
            (min(adverse_closes[index], adverse_closes[index + 1])
             for index in range(len(adverse_closes) - 1)),
            default=0.0,
        )
        return {
            "net_return_bps": net_return,
            "favourable_excursion_bps": favourable,
            "adverse_excursion_bps": adverse,
            "aligned_flow_share": aligned_flow_share,
            "persistent_adverse_bps": max(0.0, persistent_adverse_bps),
        }

    def evaluate(
        self,
        samples: list[dict[str, Any]] | None,
        side: str,
        *,
        spread_bps: float,
        taker_fee_rate: float = 0.001,
        now_ms: int | None = None,
        current_price_observed_at_ms: int | None = None,
    ) -> dict[str, Any]:
        side = str(side or "").upper()
        now = int(now_ms if now_ms is not None else __import__("time").time() * 1000)
        spread = self._finite(spread_bps)
        fee = self._finite(taker_fee_rate)
        base = {
            "model": "FLOW_ENTRY_QUALITY_V1",
            "horizon_ms": self.HORIZON_MS,
            "sample_interval_ms": self.SAMPLE_INTERVAL_MS,
            "history_window_ms": self.HISTORY_WINDOW_MS,
            "side": side,
            "eligible": False,
            "rejection_reasons": [],
        }
        if side not in {"BUY", "SELL"} or spread is None or spread < 0 or fee is None or fee < 0:
            return {**base, "data_quality": {"status": "INVALID_INPUT"},
                    "directional_survival": {"status": "UNAVAILABLE"},
                    "adverse_movement": {"status": "UNAVAILABLE"},
                    "hazard_entry": {"status": "UNAVAILABLE"},
                    "volatility_filter": {"status": "UNAVAILABLE"},
                    "rejection_reasons": ["INVALID_INPUT"]}

        normalized = []
        for raw in samples or []:
            if not isinstance(raw, dict):
                continue
            timestamp = self._finite(raw.get("timestamp_ms"))
            opened = self._finite(raw.get("open"))
            high = self._finite(raw.get("high"))
            low = self._finite(raw.get("low"))
            close = self._finite(raw.get("close"))
            if timestamp is None or any(x is None for x in (opened, high, low, close)):
                continue
            if min(opened, high, low, close) <= 0 or low > min(opened, close) or high < max(opened, close):
                continue
            normalized.append({
                "timestamp_ms": int(timestamp),
                "open": opened, "high": high, "low": low, "close": close,
                "buy_quote_usdt": max(0.0, self._finite(raw.get("buy_quote_usdt")) or 0.0),
                "sell_quote_usdt": max(0.0, self._finite(raw.get("sell_quote_usdt")) or 0.0),
                "trade_count": max(0, int(self._finite(raw.get("trade_count")) or 0)),
            })
        normalized.sort(key=lambda row: row["timestamp_ms"])
        # Deduplicate repeated bucket timestamps deterministically (last update wins).
        by_timestamp = {row["timestamp_ms"]: row for row in normalized}
        normalized = list(by_timestamp.values())[-(self.HISTORY_WINDOW_MS // self.SAMPLE_INTERVAL_MS):]
        if not normalized:
            return self._unavailable(base, "NO_PRICE_SAMPLES")

        # Trade-tape inactivity is not proof that the current order book is stale.
        observed_at = self._finite(current_price_observed_at_ms)
        age_ms = now - int(observed_at if observed_at is not None else normalized[-1]["timestamp_ms"])
        tape_age_ms = now - normalized[-1]["timestamp_ms"]
        observed_span_ms = normalized[-1]["timestamp_ms"] - normalized[0]["timestamp_ms"]
        gaps = sum(
            1 for left, right in zip(normalized, normalized[1:])
            if right["timestamp_ms"] - left["timestamp_ms"] != self.SAMPLE_INTERVAL_MS
        )
        data_quality = {
            "status": "READY",
            "sample_count": len(normalized),
            "observed_span_ms": observed_span_ms,
            "latest_market_price_age_ms": age_ms,
            "latest_trade_tape_age_ms": tape_age_ms,
            "market_price_timestamp_source": "fresh_order_book_snapshot" if observed_at is not None else "legacy_tape_fallback",
            "gap_count": gaps,
            "required_history_ms": self.MIN_HISTORY_MS,
            "max_sample_age_ms": self.MAX_SAMPLE_AGE_MS,
        }
        if age_ms < 0 or age_ms > self.MAX_SAMPLE_AGE_MS:
            return self._unavailable(base, "PRICE_SAMPLES_STALE", data_quality)
        if observed_span_ms < self.MIN_HISTORY_MS or len(normalized) < 261:
            return self._unavailable(base, "PRICE_HISTORY_WARMING_UP", data_quality)
        # Do not silently bridge a broken feed in the estimator. The monitor
        # explicitly emits carry-forward 250 ms buckets while the stream is live.
        if gaps > max(2, int(len(normalized) * 0.01)):
            return self._unavailable(base, "PRICE_SAMPLE_GAPS", data_quality)
        if len(normalized) < 40:
            return self._unavailable(base, "FIVE_SECOND_WINDOW_WARMING_UP", data_quality)

        current_window = normalized[-20:]
        historical = normalized[:-20]
        windows = []
        for offset in range(0, len(historical) - 19, 20):
            metrics = self._window_metrics(historical[offset:offset + 20], side)
            if metrics is not None and metrics["aligned_flow_share"] >= 0.05:
                windows.append(metrics)
        if len(windows) < self.MIN_VALID_WINDOWS:
            return self._unavailable(base, "CONDITIONED_FIVE_SECOND_HISTORY_INSUFFICIENT", data_quality)

        # Costs are expressed in price basis points, so leverage and position
        # size do not distort the price-movement comparison.
        fee_bps_each_side = fee * 10_000.0
        cost_bps = 2.0 * fee_bps_each_side + spread + 2.0 * self.SLIPPAGE_RESERVE_BPS_PER_SIDE
        directional_wins = sum(1 for row in windows if row["net_return_bps"] > 0.0)
        cost_wins = sum(1 for row in windows if row["net_return_bps"] > cost_bps)
        directional_probability = (directional_wins + 0.5) / (len(windows) + 1.0)
        cost_probability = (cost_wins + 0.5) / (len(windows) + 1.0)
        directional = {
            "status": "PASS" if (cost_probability if self.COST_ADJUSTED_PROFITABILITY_ENABLED else directional_probability) >= self.MIN_SURVIVAL_PROBABILITY else "BLOCK",
            "probability_directionally_positive": round(directional_probability, 6),
            "probability_net_favourable_after_costs": round(cost_probability, 6),
            "directionally_positive_windows": directional_wins,
            "cost_positive_windows": cost_wins,
            "successful_windows": directional_wins,
            "conditioned_windows": len(windows),
            "threshold_probability": self.MIN_SURVIVAL_PROBABILITY,
            "horizon_ms": self.HORIZON_MS,
            "cost_floor_bps": round(cost_bps, 6),
            "formula": "(side-aligned positive-net-return 5s windows + 0.5) / (aligned windows + 1)",
            "cost_adjusted_profitability_enabled": self.COST_ADJUSTED_PROFITABILITY_ENABLED,
            "admission_probability": "probability_net_favourable_after_costs" if self.COST_ADJUSTED_PROFITABILITY_ENABLED else "probability_directionally_positive",
            "cost_adjusted_formula": "(net return above round-trip cost + 0.5) / (aligned windows + 1)",
            "prior": "Jeffreys Beta(0.5, 0.5)",
        }

        favourable = [row["favourable_excursion_bps"] for row in windows]
        adverse = [row["adverse_excursion_bps"] for row in windows]
        favourable_p50 = self._percentile(favourable, 0.50)
        adverse_p50 = self._percentile(adverse, 0.50)
        adverse_p90 = self._percentile(adverse, 0.90)
        zero_favourable_excursion = favourable_p50 <= 0.0
        adverse_ratio = None if zero_favourable_excursion else adverse_p90 / favourable_p50
        adverse_probability = (sum(1 for value in adverse if value >= cost_bps) + 0.5) / (len(adverse) + 1.0)
        adverse_result = {
            "status": "BLOCK" if zero_favourable_excursion else
                      "PASS" if adverse_ratio <= self.MAX_ADVERSE_TO_FAVOURABLE_RATIO else "BLOCK",
            "mean_adverse_excursion_bps": round(sum(adverse) / len(adverse), 6),
            "median_adverse_excursion_bps": round(adverse_p50, 6),
            "p90_adverse_excursion_bps": round(adverse_p90, 6),
            "median_favourable_excursion_bps": round(favourable_p50, 6),
            "probability_adverse_excursion_exceeds_cost": round(adverse_probability, 6),
            "adverse_to_favourable_ratio": round(adverse_ratio, 6) if adverse_ratio is not None else None,
            "zero_favourable_excursion": zero_favourable_excursion,
            "threshold_ratio": self.MAX_ADVERSE_TO_FAVOURABLE_RATIO,
            "formula": "P90 adverse excursion / median favourable excursion; undefined and blocked when median favourable excursion is zero",
        }

        # A meaningful hazard is a cost-sized adverse excursion that persists
        # across adjacent 250 ms closes. Intrabar one-bucket wicks remain in MAE.
        hazard_threshold_bps = max(cost_bps, 2.0 * spread, 1.0)
        hazard_events = sum(1 for row in windows
                            if row["persistent_adverse_bps"] >= hazard_threshold_bps)
        hazard_probability = (hazard_events + 0.5) / (len(windows) + 1.0)
        hazard_rate = -math.log(max(1e-9, 1.0 - min(hazard_probability, 1.0 - 1e-9))) / 5.0
        hazard = {
            "status": "PASS" if hazard_probability <= self.MAX_HAZARD_PROBABILITY else "BLOCK",
            "probability_adverse_event_within_5s": round(hazard_probability, 6),
            "threshold_probability": self.MAX_HAZARD_PROBABILITY,
            "observed_hazard_windows": hazard_events,
            "conditioned_windows": len(windows),
            "adverse_event_threshold_bps": round(hazard_threshold_bps, 6),
            "estimated_hazard_rate_per_second": round(hazard_rate, 8),
            "estimated_mean_time_to_event_seconds": round(1.0 / hazard_rate, 4) if hazard_rate > 0 else None,
            "event_definition": "Cost-sized adverse excursion persisting across at least two adjacent 250 ms closes",
            "formula": "P(event in 5s) = (event windows + 0.5) / (conditioned windows + 1)",
            "prior": "Jeffreys Beta(0.5, 0.5)",
        }

        current_1s = self._realized_volatility_bps(current_window[-4:])
        current_5s = self._realized_volatility_bps(current_window)
        historical_1s = [
            self._realized_volatility_bps(historical[offset:offset + 4])
            for offset in range(0, len(historical) - 3, 4)
        ]
        historical_5s = [
            self._realized_volatility_bps(historical[offset:offset + 20])
            for offset in range(0, len(historical) - 19, 20)
        ]
        historical_1s = [value for value in historical_1s if math.isfinite(value)]
        historical_5s = [value for value in historical_5s if math.isfinite(value)]
        if len(historical_1s) < 12 or len(historical_5s) < self.MIN_VALID_WINDOWS:
            return self._unavailable(base, "VOLATILITY_BASELINE_INSUFFICIENT", data_quality)
        limit_1s = self._robust_upper_limit(historical_1s)
        limit_5s = self._robust_upper_limit(historical_5s)
        high_volatility = current_1s > limit_1s["limit_bps"] or current_5s > limit_5s["limit_bps"]
        volatility = {
            "status": "BLOCK" if high_volatility else "PASS",
            "high_volatility": high_volatility,
            "current_realized_volatility_1s_bps": round(current_1s, 6),
            "current_realized_volatility_5s_bps": round(current_5s, 6),
            "baseline_1s": limit_1s,
            "baseline_5s": limit_5s,
            "threshold_method": "max(empirical P99, median + 5 × 1.4826 × MAD)",
            "formula": "Realized volatility = sqrt(sum(log-return-bps squared))",
        }

        failures = []
        if directional["status"] != "PASS":
            failures.append("FIVE_SECOND_DIRECTIONAL_SURVIVAL_BELOW_THRESHOLD")
        if adverse_result["status"] != "PASS":
            failures.append("NO_FAVOURABLE_EXCURSION" if zero_favourable_excursion
                            else "ADVERSE_P90_EXCEEDS_MEDIAN_FAVOURABLE_EXCURSION")
        if hazard["status"] != "PASS":
            failures.append("HAZARD_PROBABILITY_ABOVE_THRESHOLD")
        if volatility["status"] != "PASS":
            failures.append("HIGH_REALIZED_VOLATILITY")
        return {
            **base,
            "data_quality": data_quality,
            "cost_model": {
                "taker_fee_rate_each_side": fee,
                "taker_fee_bps_each_side": round(fee_bps_each_side, 6),
                "fee_assumption": "Configured per-side taker fee; conservative default is 0.10% (FLOW_TAKER_FEE_RATE)",
                "observed_spread_bps": round(spread, 6),
                "slippage_reserve_bps_each_side": self.SLIPPAGE_RESERVE_BPS_PER_SIDE,
                "estimated_round_trip_cost_bps": round(cost_bps, 6),
            },
            "directional_survival": directional,
            "adverse_movement": adverse_result,
            "hazard_entry": hazard,
            "volatility_filter": volatility,
            "eligible": not failures,
            "rejection_reasons": failures,
            "calibration": {
                "method": "Per-symbol rolling empirical 5-second windows, side-conditioned on aligned aggressor flow",
                "valid_windows": len(windows),
                "history_span_ms": observed_span_ms,
                "out_of_sample_claim": False,
            },
        }

    @staticmethod
    def _unavailable(base: dict[str, Any], reason: str, quality: dict[str, Any] | None = None) -> dict[str, Any]:
        quality_payload = dict(quality or {"status": "INSUFFICIENT_DATA"})
        if quality_payload.get("status") == "READY":
            quality_payload["status"] = "INSUFFICIENT"
        quality_payload["reason"] = reason
        return {
            **base,
            "data_quality": quality_payload,
            "directional_survival": {"status": "UNAVAILABLE", "reason": reason},
            "adverse_movement": {"status": "UNAVAILABLE", "reason": reason},
            "hazard_entry": {"status": "UNAVAILABLE", "reason": reason},
            "volatility_filter": {"status": "UNAVAILABLE", "reason": reason},
            "rejection_reasons": [reason],
        }
