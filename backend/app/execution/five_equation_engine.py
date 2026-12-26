"""Five-equation directional survival decision engine.

This module is deliberately decision-only: it never places, modifies, or cancels
orders. A caller must pass an accepted StrategyDecision to the existing shared
Demo execution/order lifecycle, which remains responsible for risk, exchange
filters, TP/SL submission and verification, recovery, and reconciliation.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from math import exp, isfinite, sqrt
from typing import Any, Literal

Side = Literal["BUY", "SELL"]


def _number(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return result if isfinite(result) else default


def _clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


@dataclass(frozen=True)
class StrategyDecision:
    strategy_id: str
    symbol: str
    action: str
    side: str | None
    reference_price: float | None
    take_profit_price: float | None
    stop_loss_price: float | None
    confidence: float
    expected_direction_duration_ms: int | None
    estimated_reversal_eta_ms: int | None
    reversal_probability: float
    model_evidence: dict[str, Any]
    reason: str
    observed_at_ms: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class FiveEquationEngine:
    """Evaluate OFI, queue depletion, Markov survival, reversal hazard and Hawkes pressure."""

    strategy_id = "FIVE_EQUATION"

    def __init__(
        self,
        *,
        min_confidence: float = 0.68,
        min_survival_probability: float = 0.62,
        max_reversal_probability: float = 0.30,
        min_expected_move_bps: float = 4.0,
        max_snapshot_age_ms: int = 1500,
        fee_rate_per_side: float = 0.0005,
        slippage_bps_per_side: float = 2.0,
        tp_cost_buffer_bps: float = 2.0,
        stop_distance_bps: float = 12.0,
    ) -> None:
        self.min_confidence = _clamp(_number(min_confidence, 0.68), 0.5, 0.99)
        self.min_survival_probability = _clamp(_number(min_survival_probability, 0.62), 0.5, 0.99)
        self.max_reversal_probability = _clamp(_number(max_reversal_probability, 0.30), 0.01, 0.5)
        self.min_expected_move_bps = max(0.1, _number(min_expected_move_bps, 4.0))
        self.max_snapshot_age_ms = max(100, int(max_snapshot_age_ms))
        self.fee_rate_per_side = max(0.0, _number(fee_rate_per_side, 0.0005))
        self.slippage_bps_per_side = max(0.0, _number(slippage_bps_per_side, 2.0))
        self.tp_cost_buffer_bps = max(0.0, _number(tp_cost_buffer_bps, 2.0))
        self.stop_distance_bps = max(1.0, _number(stop_distance_bps, 12.0))

    @staticmethod
    def _ofi(data: dict[str, Any]) -> dict[str, float | bool]:
        samples = data.get("ofi_samples")
        if isinstance(samples, list) and samples:
            ofi = sum(_number(x) for x in samples[-100:])
        else:
            ofi = _number(data.get("ofi"))
        scale = max(abs(_number(data.get("ofi_scale"), 1.0)), 1e-9)
        normalized = max(-1.0, min(1.0, ofi / scale))
        beta = _number(data.get("ofi_beta_price_per_unit"))
        ofi_innovation = _number(data.get("ofi_innovation"))
        signed_move_bps = _number(data.get("ofi_signed_expected_move_bps"))
        observations = int(max(0.0, _number(data.get("ofi_regression_observations"))))
        r_squared = _clamp(_number(data.get("ofi_regression_r_squared")))
        t_stat = _number(data.get("ofi_beta_t_stat"))
        regression_valid = bool(data.get("ofi_regression_valid", False))
        impact_direction = 1.0 if signed_move_bps > 0 else -1.0 if signed_move_bps < 0 else 0.0
        return {
            "raw_ofi": ofi, "normalized": normalized, "score": abs(normalized),
            "beta_price_per_unit": beta, "ofi_innovation": ofi_innovation,
            "signed_expected_move_bps": signed_move_bps,
            "expected_move_bps": abs(signed_move_bps),
            "regression_observations": float(observations),
            "regression_r_squared": r_squared, "beta_t_stat": t_stat,
            "regression_valid": regression_valid, "impact_direction": impact_direction,
            "directional_consistency": float(impact_direction != 0 and normalized != 0
                                             and impact_direction == (1.0 if normalized * beta > 0 else -1.0)),
        }

    @staticmethod
    def _queue(data: dict[str, Any]) -> dict[str, Any]:
        q = _number(data.get("queue_ahead"))
        mu = _number(data.get("queue_consumption_rate"))
        lam = _number(data.get("queue_replenishment_rate"))
        # lambda is a signed net queue-addition rate: positive means
        # replenishment; negative means net cancellations. Therefore mu-lambda
        # is the observed net queue-depletion rate and can be positive even
        # when executed consumption (mu) is zero.
        net_depletion_rate = mu - lam
        interval_complete = data.get("queue_interval_complete")
        if interval_complete is False:
            interval_status = str(data.get("queue_interval_missing_reason") or "INTERVAL_INCOMPLETE")
        elif interval_complete is True:
            interval_status = "COMPLETE"
        else:
            interval_status = "LEGACY_OR_UNSPECIFIED"
        if q <= 0 or net_depletion_rate <= 0:
            depletion_time_ms = None
            score = 0.0
        else:
            seconds = q / net_depletion_rate
            depletion_time_ms = seconds * 1000.0
            score = _clamp(1.0 / max(seconds, 0.05))
        return {
            "depletion_time_ms": depletion_time_ms,
            "score": score,
            "net_depletion_rate": net_depletion_rate,
            "queue_ahead": q,
            "consumption_rate": mu,
            "replenishment_rate": lam,
            "interval_complete": interval_complete,
            "interval_status": interval_status,
            "level_count": int(_number(data.get("queue_level_count"))),
            "shared_level_count": int(_number(data.get("queue_shared_level_count"))),
            "level_overlap_ratio": _number(data.get("queue_level_overlap_ratio")),
            "interval_seconds": _number(data.get("queue_interval_seconds")),
            "trade_count": int(_number(data.get("queue_interval_trade_count"))),
            "consumed_quantity": _number(data.get("queue_interval_consumed_quantity")),
            "cancellation_residual_rate": _number(data.get("queue_cancellation_residual_rate")),
            "measurement_source": data.get("queue_measurement_source"),
        }

    @staticmethod
    def _markov(data: dict[str, Any]) -> dict[str, float]:
        # Continuous-time directional survival: estimate the adverse transition
        # rate from observed flips per second, then project survival over the
        # explicit forward horizon. A weak Gamma prior (one flip per ten seconds)
        # prevents a cold/quiet sample from claiming certain survival.
        stay = max(0.0, _number(data.get("markov_stay_count")))
        flip = max(0.0, _number(data.get("markov_flip_count")))
        exposure_seconds = max(0.0, _number(data.get("markov_exposure_ms"))) / 1000.0
        prior = max(0.0, _number(data.get("markov_prior"), 1.0))
        prior_exposure_seconds = max(0.001, _number(data.get("markov_prior_exposure_seconds"), 10.0))
        horizon_seconds = max(0.001, _number(data.get("markov_horizon_seconds"), 5.0))
        flip_rate = (flip + prior) / (exposure_seconds + prior_exposure_seconds)
        survival = exp(-flip_rate * horizon_seconds)
        return {
            "survival_probability": _clamp(survival),
            "transition_observations": stay + flip,
            "stay_count": stay,
            "flip_count": flip,
            "observed_exposure_seconds": exposure_seconds,
            "flip_rate_per_second": flip_rate,
            "prediction_horizon_seconds": horizon_seconds,
        }

    @staticmethod
    def _hazard(data: dict[str, Any]) -> dict[str, Any]:
        # Constant exponential hazard; the current episode is right-censored.
        durations = data.get("directional_episode_durations_ms")
        durations = durations if isinstance(durations, list) else []
        valid = [max(1.0, _number(x)) for x in durations if _number(x) > 0]
        count = max(0.0, _number(data.get("reversal_count"), float(len(valid))))
        completed = max(0.0, _number(data.get("directional_exposure_ms"), sum(valid)))
        ongoing = max(0.0, _number(data.get("current_direction_age_ms"))) if data.get("current_direction_exposure_valid", True) else 0.0
        total = completed + ongoing
        if completed <= 0 or count <= 0 or total <= 0:
            return {"hazard_per_ms": None, "reversal_probability": None, "reversal_eta_ms": None,
                    "hazard_status": "INSUFFICIENT_HISTORY", "reversal_count": count,
                    "completed_exposure_ms": completed, "ongoing_exposure_ms": ongoing,
                    "total_exposure_ms": total}
        hazard = count / total
        horizon = max(1.0, _number(data.get("forecast_horizon_ms"), 1000.0))
        probability = 1.0 - exp(-hazard * horizon)
        # Exponential residual waiting time is memoryless; do not subtract age.
        return {"hazard_per_ms": hazard, "reversal_probability": _clamp(probability),
                "reversal_eta_ms": 1.0 / hazard, "hazard_status": "ESTIMATED",
                "reversal_count": count, "completed_exposure_ms": completed,
                "ongoing_exposure_ms": ongoing, "total_exposure_ms": total}
    @staticmethod
    def _hawkes(data: dict[str, Any]) -> dict[str, float]:
        # Exponential event kernel. The input is a timestamp-bounded event
        # window; never truncate a busy symbol by an arbitrary event count.
        baseline = max(0.0, _number(data.get("hawkes_baseline")))
        alpha = max(0.0, _number(data.get("hawkes_alpha")))
        beta = max(1e-9, _number(data.get("hawkes_beta"), 1.0))
        now = _number(data.get("observed_at_ms"))
        window_ms = max(1.0, _number(data.get("hawkes_window_ms"), 30000.0))
        events = data.get("signed_events")
        events = events if isinstance(events, list) else []
        buy_intensity = baseline
        sell_intensity = baseline
        accepted = 0
        rejected = 0
        for event in events:
            if not isinstance(event, dict):
                rejected += 1
                continue
            timestamp = _number(event.get("timestamp_ms"), -1.0)
            side = str(event.get("side", "")).upper()
            age_ms = now - timestamp
            if (timestamp <= 0 or timestamp > now or age_ms > window_ms
                    or side not in {"BUY", "B", "SELL", "S"}):
                rejected += 1
                continue
            age_seconds = age_ms / 1000.0
            contribution = alpha * exp(-beta * age_seconds)
            if side in {"BUY", "B"}:
                buy_intensity += contribution
            else:
                sell_intensity += contribution
            accepted += 1
        total = buy_intensity + sell_intensity
        directional = (buy_intensity - sell_intensity) / total if total > 0 else 0.0
        return {"buy_intensity": buy_intensity, "sell_intensity": sell_intensity,
                "normalized_direction": directional, "score": abs(directional),
                "accepted_event_count": float(accepted),
                "rejected_event_count": float(rejected),
                "event_window_ms": window_ms}

    def evaluate(self, snapshot: dict[str, Any], proposed_side: str | None = None) -> StrategyDecision:
        """Originate direction from Five-Equation OFI; other models confirm it.

        proposed_side is accepted for backward compatibility but deliberately
        ignored so an upstream Flow signal cannot steer this engine.
        """
        if not isinstance(snapshot, dict):
            raise ValueError("Market snapshot must be a mapping")
        symbol = str(snapshot.get("symbol") or "").strip().upper()
        if not symbol or not symbol.endswith("USDT"):
            raise ValueError("A valid USDT perpetual symbol is required")
        now = int(_number(snapshot.get("observed_at_ms")))
        current = int(_number(snapshot.get("now_ms"), now))
        price = _number(snapshot.get("mid_price"))
        if now <= 0 or current < now or current - now > self.max_snapshot_age_ms:
            return self._wait(symbol, now, "MARKET_DATA_STALE_OR_INVALID", {
                "diagnostics": {"snapshot_age_ms": current - now if now > 0 else None,
                                "max_snapshot_age_ms": self.max_snapshot_age_ms,
                                "reference_price": price}})
        if price <= 0:
            return self._wait(symbol, now, "REFERENCE_PRICE_UNAVAILABLE", {
                "diagnostics": {"reference_price": price}})
        ofi = self._ofi(snapshot)
        if ofi["normalized"] == 0:
            return self._wait(symbol, now, "FIVE_EQUATION_OFI_HAS_NO_DIRECTION", {
                "ofi_price_impact": ofi,
                "diagnostics": {"failed_equations": ["ofi_price_impact"],
                                "direction_source": "OFI_PRICE_IMPACT"}})
        if not ofi["regression_valid"]:
            return self._wait(symbol, now, "OFI_PRICE_IMPACT_STATISTICS_INSUFFICIENT", {
                "ofi_price_impact": ofi,
                "diagnostics": {"failed_equations": ["ofi_price_impact"],
                                "required_regression_observations": 20,
                                "required_r_squared": 0.10,
                                "required_absolute_beta_t_stat": 2.0}})
        if ofi["impact_direction"] == 0:
            return self._wait(symbol, now, "OFI_PRICE_IMPACT_HAS_NO_SIGNED_DIRECTION", {
                "ofi_price_impact": ofi,
                "diagnostics": {"failed_equations": ["ofi_price_impact"]}})
        side = "BUY" if ofi["impact_direction"] > 0 else "SELL"
        queue = self._queue(snapshot)
        markov = self._markov(snapshot)
        hazard = self._hazard(snapshot)
        hawkes = self._hawkes(snapshot)

        # Direction is determined by the signed historical price impact
        # (beta × current OFI), not by raw OFI sign alone.
        signed_ofi = abs(ofi["normalized"]) * ofi["impact_direction"]
        signed_hawkes = hawkes["normalized_direction"]
        directional_score = 0.55 * signed_ofi + 0.45 * signed_hawkes

        # Queue evidence is valid only for the opposing side selected by the
        # signed OFI price-impact direction. Missing or mismatched side metadata
        # must never confirm depletion for a different candidate direction.
        measured_queue_direction = str(snapshot.get("queue_direction") or "").upper()
        queue_direction_matches = measured_queue_direction == side
        queue_confirmed = (
            queue_direction_matches
            and queue.get("interval_complete") is not False
            and queue["depletion_time_ms"] is not None
            and queue["score"] >= 0.005
        )
        markov_survival = markov["survival_probability"]
        reversal_probability = hazard["reversal_probability"]
        hazard_available = reversal_probability is not None
        hawkes_aligned = signed_hawkes > 0 if side == "BUY" else signed_hawkes < 0
        ofi_aligned = signed_ofi > 0 if side == "BUY" else signed_ofi < 0
        directional_score = directional_score if side == "BUY" else -directional_score
        model_votes = [ofi_aligned, queue_confirmed, markov_survival >= self.min_survival_probability,
                       hazard_available and reversal_probability <= self.max_reversal_probability, hawkes_aligned]
        vote_names = ["ofi_price_impact", "queue_depletion", "markov_survival",
                      "reversal_hazard", "hawkes_event_intensity"]
        failed_equations = [name for name, passed in zip(vote_names, model_votes) if not passed]
        confidence = (sum(1.0 for vote in model_votes if vote) / 5.0) * (
            0.5 + 0.5 * abs(directional_score)
        )
        expected_move_bps = abs(_number(ofi["signed_expected_move_bps"]))
        edge_passed = expected_move_bps >= self.min_expected_move_bps
        confidence_passed = confidence >= self.min_confidence
        evidence = {"ofi_price_impact": ofi, "queue_depletion": queue,
                    "queue_direction_validation": {
                        "candidate_side": side,
                        "measured_queue_direction": measured_queue_direction or None,
                        "matches_candidate": queue_direction_matches,
                    },
                    "markov_survival": markov, "reversal_hazard": hazard,
                    "hawkes_event_intensity": hawkes, "model_votes": model_votes,
                    "equation_votes": {name: {"passed": passed}
                                       for name, passed in zip(vote_names, model_votes)},
                    "directional_score": directional_score, "expected_move_bps": expected_move_bps,
                    "thresholds": {"min_confidence": self.min_confidence,
                                   "min_survival_probability": self.min_survival_probability,
                                   "max_reversal_probability": self.max_reversal_probability,
                                   "min_expected_move_bps": self.min_expected_move_bps,
                                   "queue_min_score": 0.005},
                    "diagnostics": {"direction_source": "FIVE_EQUATION_OFI",
                                    "derived_side": side,
                                    "failed_equations": failed_equations,
                                    "confidence_passed": confidence_passed,
                                    "expected_move_passed": edge_passed,
                                    "queue_direction_source": "SIGNED_OFI_PRICE_IMPACT",
                                    "queue_direction_matches_candidate": queue_direction_matches,
                                    "reversal_hazard_available": hazard_available,
                                    "upstream_proposed_side_ignored": True}}

        if not all(model_votes):
            return self._wait(symbol, now, "FIVE_EQUATION_CONFIRMATION_INCOMPLETE", evidence)
        if not confidence_passed or not edge_passed:
            evidence["diagnostics"]["failed_gates"] = [
                gate for gate, passed in (("confidence", confidence_passed),
                                          ("expected_move", edge_passed)) if not passed]
            return self._wait(symbol, now, "EDGE_OR_CONFIDENCE_BELOW_THRESHOLD", evidence)

        survival_ms = max(0.0, _number(queue["depletion_time_ms"], 0.0))
        if hazard["reversal_eta_ms"] is not None:
            survival_ms = min(survival_ms, hazard["reversal_eta_ms"]) if survival_ms else hazard["reversal_eta_ms"]
        expected_duration = int(max(100.0, min(survival_ms, _number(snapshot.get("max_hold_ms"), 120000))))
        fee_bps = self.fee_rate_per_side * 2.0 * 10000.0
        tp_bps = max(expected_move_bps, fee_bps + self.slippage_bps_per_side * 2 + self.tp_cost_buffer_bps)
        sl_bps = self.stop_distance_bps
        tp = price * (1 + tp_bps / 10000 if side == "BUY" else 1 - tp_bps / 10000)
        sl = price * (1 - sl_bps / 10000 if side == "BUY" else 1 + sl_bps / 10000)
        return StrategyDecision(
            strategy_id=self.strategy_id, symbol=symbol, action="ENTER", side=side,
            reference_price=price, take_profit_price=tp, stop_loss_price=sl,
            confidence=round(confidence, 4), expected_direction_duration_ms=expected_duration,
            estimated_reversal_eta_ms=int(hazard["reversal_eta_ms"]) if hazard["reversal_eta_ms"] is not None else None,
            reversal_probability=round(reversal_probability, 4) if reversal_probability is not None else 1.0,
            model_evidence=evidence,
            reason="ALL_FIVE_EQUATIONS_CONFIRMED", observed_at_ms=now,
        )

    def _wait(self, symbol: str, observed_at_ms: int, reason: str,
              evidence: dict[str, Any] | None = None) -> StrategyDecision:
        return StrategyDecision(
            strategy_id=self.strategy_id, symbol=symbol, action="WAIT", side=None,
            reference_price=None, take_profit_price=None, stop_loss_price=None,
            confidence=0.0, expected_direction_duration_ms=None,
            estimated_reversal_eta_ms=None, reversal_probability=1.0,
            model_evidence=evidence or {}, reason=reason, observed_at_ms=observed_at_ms,
        )


class StrategySelector:
    """Select the strategy for new opportunities; does not alter open positions."""

    ALLOWED = {"INDEPENDENT_FLOW", "FIVE_EQUATION"}

    def __init__(self, selected: str = "INDEPENDENT_FLOW") -> None:
        self._selected = self._validate(selected)

    @classmethod
    def _validate(cls, value: str) -> str:
        normalized = str(value or "").strip().upper()
        if normalized not in cls.ALLOWED:
            raise ValueError(f"Unsupported strategy: {normalized}")
        return normalized

    @property
    def selected(self) -> str:
        return self._selected

    def select(self, strategy_id: str) -> str:
        self._selected = self._validate(strategy_id)
        return self._selected

    def accepts(self, decision: StrategyDecision) -> bool:
        return decision.strategy_id == self._selected and decision.action == "ENTER"



class FiveEquationFeatureBuilder:
    """Build causal, rolling equation inputs from synchronized Flow snapshots.

    All rates are estimated from timestamped adjacent snapshots. A missing
    observation is not replaced with a fabricated zero-rate confirmation.
    """

    def __init__(self, *, max_history: int = 240) -> None:
        from collections import deque
        self.max_history = max(20, int(max_history))
        self._previous: dict[str, dict[str, float]] = {}
        self._directions: dict[str, list[tuple[int, int]]] = {}
        self._markov_intervals: dict[str, list[tuple[int, int, int]]] = {}
        self._episodes: dict[str, list[int]] = {}
        self._signed_events: dict[str, list[dict[str, Any]]] = {}
        self._impact_history: dict[str, list[tuple[float, float]]] = {}

    def build(self, snapshot: dict[str, Any], proposed_side: str | None = None) -> dict[str, Any]:
        from collections import deque
        symbol = str(snapshot.get("symbol") or "").upper()
        now = int(_number(snapshot.get("captured_at_ms")))
        if not symbol or now <= 0:
            raise ValueError("Snapshot requires symbol and captured_at_ms")
        depth = snapshot.get("depth", {}).get("10", {})
        flow = snapshot.get("trade_flow_15s", {})
        bid_qty = _number(depth.get("bid_quantity"))
        ask_qty = _number(depth.get("ask_quantity"))
        best_bid = _number(snapshot.get("best_bid"))
        best_ask = _number(snapshot.get("best_ask"))
        best_bid_qty = _number(snapshot.get("best_bid_quantity"))
        best_ask_qty = _number(snapshot.get("best_ask_quantity"))
        buy_qty = _number(flow.get("aggressive_buy_qty"))
        sell_qty = _number(flow.get("aggressive_sell_qty"))
        imbalance = _number(depth.get("imbalance_pct")) / 100.0
        delta = buy_qty - sell_qty
        total_flow = buy_qty + sell_qty
        raw_ofi = delta + imbalance * max(total_flow, 1e-9)

        price = _number(snapshot.get("mid_price"))
        prior = self._previous.get(symbol)
        dt_seconds = (now - prior["timestamp_ms"]) / 1000.0 if prior else 0.0
        if prior and now <= prior["timestamp_ms"]:
            raise ValueError("Snapshots must be strictly increasing in time")
        history = self._impact_history.setdefault(symbol, [])
        if prior and price > 0 and prior["mid_price"] > 0:
            # Adjacent, timestamp-ordered changes form the causal regression
            # observations. Reject non-finite or implausibly empty deltas.
            x_delta = raw_ofi - prior["ofi"]
            y_delta = price - prior["mid_price"]
            if isfinite(x_delta) and isfinite(y_delta):
                history.append((x_delta, y_delta))
                history[:] = history[-self.max_history:]
        beta = 0.0
        ofi_innovation = raw_ofi - prior["ofi"] if prior else 0.0
        r_squared = 0.0
        beta_t_stat = 0.0
        observations = len(history)
        variance = 0.0
        if observations >= 3:
            xs = [item[0] for item in history]
            ys = [item[1] for item in history]
            x_bar = sum(xs) / observations
            y_bar = sum(ys) / observations
            sxx = sum((x - x_bar) ** 2 for x in xs)
            syy = sum((y - y_bar) ** 2 for y in ys)
            sxy = sum((x - x_bar) * (y - y_bar) for x, y in zip(xs, ys))
            variance = sxx
            # Regression validity must not depend on the units/magnitude of OFI
            # or price. Absolute Sxx/Syy floors and a fixed beta-SE epsilon
            # incorrectly reject otherwise identical regressions after rescaling.
            # Correlation-based OLS significance is dimensionless and stable:
            # t = r * sqrt((n-2)/(1-r^2)).
            if sxx > 0.0 and syy > 0.0 and isfinite(sxx) and isfinite(syy):
                beta = sxy / sxx
                correlation = sxy / (sqrt(sxx) * sqrt(syy))
                r_squared = _clamp(correlation * correlation)
                if observations > 2 and isfinite(beta) and isfinite(r_squared):
                    denominator = max(1.0 - r_squared, 1e-15)
                    magnitude = sqrt(r_squared * (observations - 2) / denominator)
                    # Preserve sign for directional diagnostics. A perfect fit
                    # is represented by a large finite statistic for JSON safety.
                    beta_t_stat = (1.0 if beta > 0 else -1.0 if beta < 0 else 0.0) * min(magnitude, 1e12)
        # The regression is trained on adjacent OFI innovations (delta OFI),
        # so the live prediction must use that same innovation, never the raw
        # OFI level. This keeps the fitted input and prediction input identical.
        signed_expected_move_bps = beta * ofi_innovation / price * 10000.0 if price > 0 else 0.0
        expected_move_bps = abs(signed_expected_move_bps)
        regression_valid = bool(
            observations >= 20 and variance > 0.0 and isfinite(variance) and r_squared >= 0.10
            and abs(beta_t_stat) >= 2.0 and beta != 0.0
            and signed_expected_move_bps != 0.0
        )
        # Equation 3 must follow the same signed candidate direction as
        # Equation 1 (beta × current OFI). Raw OFI sign is not a valid proxy
        # when the learned price-impact coefficient is negative.
        direction = (
            1 if signed_expected_move_bps > 0
            else -1 if signed_expected_move_bps < 0
            else 0
        )
        prior_markov_direction = int(prior["direction"]) if prior else 0
        prior_markov_timestamp_ms = int(prior.get("markov_timestamp_ms", prior["timestamp_ms"])) if prior else 0
        prior_direction_started_ms = int(prior.get("direction_started_ms", now)) if prior else now
        direction_started_ms = prior_direction_started_ms
        episodes = self._episodes.get(symbol, [])

        # Neutral/warm-up observations are not transitions and do not reset the
        # last valid signed state. The next valid observation spans the full
        # elapsed time since that last valid Markov observation.
        if direction:
            if prior_markov_direction:
                interval_ms = now - prior_markov_timestamp_ms
                if interval_ms > 0:
                    transitions = self._directions.setdefault(symbol, [])
                    transitions.append((prior_markov_direction, direction))
                    transitions[:] = transitions[-self.max_history:]
                    intervals = self._markov_intervals.setdefault(symbol, [])
                    intervals.append((prior_markov_direction, direction, interval_ms))
                    intervals[:] = intervals[-self.max_history:]
            if prior_markov_direction and prior_markov_direction != direction:
                episodes = self._episodes.setdefault(symbol, [])
                episodes.append(max(1, now - prior_direction_started_ms))
                episodes[:] = episodes[-self.max_history:]
                direction_started_ms = now
            elif not prior_markov_direction:
                direction_started_ms = now
            markov_direction = direction
            markov_timestamp_ms = now
        else:
            markov_direction = prior_markov_direction
            markov_timestamp_ms = prior_markov_timestamp_ms

        transitions = self._directions.get(symbol, [])
        stay = sum(1 for old, new in transitions if old == new and old != 0)
        flip = sum(1 for old, new in transitions if old != 0 and new == -old)
        markov_exposure_ms = sum(
            dt_ms for old, _new, dt_ms in self._markov_intervals.get(symbol, [])
            if old != 0
        )

        # Track a queue band by price identity, not only the single best quote.
        # A one-tick best-price change therefore does not invalidate the entire
        # interval when the surrounding displayed levels remain observable.
        # Equation 2 must inspect the opposing book selected by Equation 1's
        # signed price-impact direction (beta × current OFI), not raw OFI sign.
        # If no signed impact is available, do not manufacture a queue side.
        queue_direction = (
            1 if signed_expected_move_bps > 0
            else -1 if signed_expected_move_bps < 0
            else (1 if raw_ofi > 0 else -1 if raw_ofi < 0 else 0)  # queue baseline only during OFI regression warm-up
        )
        queue_side = "ASK" if queue_direction > 0 else "BID" if queue_direction < 0 else "NONE"
        raw_levels = snapshot.get("ask_levels" if queue_direction > 0 else "bid_levels", [])
        queue_levels: dict[float, float] = {}
        if isinstance(raw_levels, list):
            for row in raw_levels[:10]:
                try:
                    level_price, level_qty = float(row[0]), float(row[1])
                except (TypeError, ValueError, IndexError):
                    continue
                if level_price > 0 and level_qty > 0:
                    queue_levels[level_price] = level_qty
        # Compatibility for older snapshot producers and isolated unit tests.
        if not queue_levels and queue_direction != 0:
            fallback_price = best_ask if queue_direction > 0 else best_bid
            fallback_qty = best_ask_qty if queue_direction > 0 else best_bid_qty
            if fallback_price and fallback_qty and fallback_price > 0 and fallback_qty > 0:
                queue_levels[float(fallback_price)] = float(fallback_qty)
        queue_price = min(queue_levels) if queue_direction > 0 and queue_levels else max(queue_levels) if queue_direction < 0 and queue_levels else None
        trades = snapshot.get("recent_trades")
        prior_levels = prior.get("queue_levels", {}) if prior else {}
        prior_side = prior.get("queue_side") if prior else None
        shared_prices = set(queue_levels).intersection(prior_levels) if isinstance(prior_levels, dict) else set()
        smaller_band_size = min(len(queue_levels), len(prior_levels)) if isinstance(prior_levels, dict) else 0
        overlap_ratio = len(shared_prices) / smaller_band_size if smaller_band_size else 0.0
        # Preserve a machine-readable reason for every invalid interval.
        if not prior:
            interval_missing_reason = "NO_PREVIOUS_SNAPSHOT"
        elif queue_direction == 0:
            interval_missing_reason = "QUEUE_DIRECTION_UNAVAILABLE"
        elif prior_side != queue_side:
            interval_missing_reason = "QUEUE_SIDE_CHANGED"
        elif len(shared_prices) < min(3, smaller_band_size):
            interval_missing_reason = "INSUFFICIENT_SHARED_PRICE_LEVELS"
        elif overlap_ratio < 0.5:
            interval_missing_reason = "INSUFFICIENT_PRICE_LEVEL_OVERLAP"
        elif not isinstance(trades, list):
            interval_missing_reason = "TRADE_TAPE_UNAVAILABLE"
        elif not (0 < dt_seconds <= 2.0):
            interval_missing_reason = "INVALID_SNAPSHOT_INTERVAL"
        else:
            interval_missing_reason = None
        interval_complete = interval_missing_reason is None
        interval_consumed = 0.0
        interval_trade_count = 0
        interval_first_trade_ms = None
        interval_last_trade_ms = None
        queue_delta = None
        cancellation_residual = 0.0
        replenishment = 0.0
        consumption_rate = 0.0
        queue_ahead = None
        if interval_complete:
            expected_aggressor = "BUY" if queue_direction > 0 else "SELL"
            for trade in trades:
                if not isinstance(trade, dict):
                    continue
                trade_side = str(trade.get("aggressor") or "").upper()
                trade_ts = int(_number(trade.get("timestamp_ms")))
                trade_price = _number(trade.get("price"))
                if (trade_side == expected_aggressor
                        and prior["timestamp_ms"] < trade_ts <= now
                        and trade_price in shared_prices):
                    interval_consumed += max(0.0, _number(trade.get("quantity")))
                    interval_trade_count += 1
                    interval_first_trade_ms = trade_ts if interval_first_trade_ms is None else min(interval_first_trade_ms, trade_ts)
                    interval_last_trade_ms = trade_ts if interval_last_trade_ms is None else max(interval_last_trade_ms, trade_ts)
            previous_queue = sum(max(0.0, _number(prior_levels[p])) for p in shared_prices)
            current_queue = sum(max(0.0, _number(queue_levels[p])) for p in shared_prices)
            queue_ahead = current_queue
            queue_delta = current_queue - previous_queue
            net_additions = queue_delta + interval_consumed
            # Positive lambda is net replenishment; negative lambda is net
            # cancellation. It is deliberately a net estimate because snapshots
            # cannot distinguish gross adds from cancels independently.
            replenishment = net_additions / dt_seconds
            cancellation_residual = max(0.0, -net_additions) / dt_seconds
            consumption_rate = interval_consumed / dt_seconds
        elif queue_levels:
            # A fresh baseline is established below. No unobserved gap, side
            # switch, or non-overlapping price band is interpreted as depletion.
            queue_ahead = sum(queue_levels.values())
        events = self._signed_events.setdefault(symbol, [])
        if isinstance(trades, list):
            # Prefer the exchange trade ID when supplied. Otherwise include
            # price and quantity in the stable signature so distinct prints
            # sharing a millisecond are not collapsed merely by side/time.
            known = {event["event_id"] for event in events}
            for trade in trades:
                if not isinstance(trade, dict):
                    continue
                side = str(trade.get("aggressor") or "").upper()
                timestamp = int(_number(trade.get("timestamp_ms")))
                price_value = _number(trade.get("price"))
                quantity = _number(trade.get("quantity"))
                if side not in {"BUY", "SELL"} or timestamp <= 0 or timestamp > now:
                    continue
                exchange_id = trade.get("trade_id", trade.get("id"))
                identity = (f"id:{exchange_id}" if exchange_id is not None
                            else f"tape:{side}:{timestamp}:{price_value:.12g}:{quantity:.12g}")
                if identity not in known:
                    events.append({"event_id": identity, "side": side,
                                   "timestamp_ms": timestamp})
                    known.add(identity)
        events[:] = [event for event in events
                     if 0 <= now - event["timestamp_ms"] <= 30000]

        self._previous[symbol] = {
            "timestamp_ms": float(now), "direction": float(markov_direction),
            "markov_timestamp_ms": float(markov_timestamp_ms),
            "direction_started_ms": float(direction_started_ms),
            "queue_ahead": float(queue_ahead or 0.0), "queue_price": float(queue_price or 0.0), "queue_side": queue_side, "queue_levels": dict(queue_levels), "ofi": float(raw_ofi), "mid_price": float(price),
        }
        return {
            "symbol": symbol, "observed_at_ms": now, "now_ms": now,
            "mid_price": price,
            "ofi": raw_ofi, "ofi_scale": max(abs(total_flow), 1e-9),
            "ofi_innovation": ofi_innovation,
            "ofi_beta_price_per_unit": beta,
            "ofi_regression_observations": observations,
            "ofi_regression_r_squared": r_squared,
            "ofi_beta_t_stat": beta_t_stat,
            "ofi_signed_expected_move_bps": signed_expected_move_bps,
            "ofi_regression_valid": regression_valid,
            "queue_ahead": queue_ahead,
            "queue_price": queue_price,
            "queue_measurement_source": "TOP_10_OPPOSING_PRICE_LEVELS",
            "queue_level_count": len(queue_levels),
            "queue_shared_level_count": len(shared_prices),
            "queue_level_overlap_ratio": overlap_ratio,
            "queue_interval_complete": interval_complete,
            "queue_interval_missing_reason": interval_missing_reason,
            "queue_interval_trade_count": interval_trade_count,
            "queue_interval_first_trade_ms": interval_first_trade_ms,
            "queue_interval_last_trade_ms": interval_last_trade_ms,
            "queue_trade_window_mode": "TIMESTAMP_FILTERED_NO_COUNT_CAP",
            "queue_cancellation_residual_rate": cancellation_residual,
            "queue_replenishment_rate_is_net_estimate": True,
            "queue_direction": "BUY" if queue_direction > 0 else "SELL" if queue_direction < 0 else "NONE",
            "queue_direction_source": (
                "SIGNED_OFI_PRICE_IMPACT" if signed_expected_move_bps != 0
                else "OFI_WARMUP_ONLY"
            ),
            "upstream_proposed_side_ignored": True,
            "queue_interval_consumed_quantity": interval_consumed,
            "queue_interval_seconds": dt_seconds if interval_complete else 0.0,
            "queue_consumption_rate": consumption_rate,
            "queue_replenishment_rate": replenishment,
            "markov_stay_count": stay, "markov_flip_count": flip,
            "markov_exposure_ms": markov_exposure_ms,
            "markov_direction": "BUY" if markov_direction > 0 else "SELL" if markov_direction < 0 else "NONE",
            "markov_direction_source": "SIGNED_OFI_PRICE_IMPACT",
            "markov_horizon_seconds": 5.0,
            "markov_prior": 1.0, "markov_prior_exposure_seconds": 10.0,
            "directional_episode_durations_ms": list(episodes),
            "reversal_count": len(episodes),
            "directional_exposure_ms": sum(episodes),
            "current_direction_age_ms": (max(0, now - direction_started_ms) if markov_direction != 0 and 0 < dt_seconds <= 2.0 else 0),
            "current_direction_exposure_valid": bool(markov_direction != 0 and 0 < dt_seconds <= 2.0),
            "forecast_horizon_ms": 1000.0,
            "hawkes_baseline": 0.01, "hawkes_alpha": 0.5, "hawkes_beta": 1.5,
            "hawkes_window_ms": 30000.0,
            "signed_events": list(events),
            "expected_move_bps": expected_move_bps,
        }
