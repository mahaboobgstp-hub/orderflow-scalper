"""Parallel, read-only momentum-survival research engine.

The engine learns from forward-labelled live directional opportunities. It prefers
same-symbol neighbours and uses a normalized cross-symbol cohort when a pair has
too few examples. It never places orders.
"""
from __future__ import annotations

import math
import time
from collections import defaultdict, deque
from typing import Any

HORIZONS_SECONDS = (5, 10, 15, 20, 30, 60)
_FEATURES = ("price_move_pct", "delta_ratio", "book_imbalance", "path_efficiency", "spread_pct")


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _quantile(values: list[float], q: float) -> float | None:
    clean = sorted(v for v in values if math.isfinite(v))
    if not clean:
        return None
    index = (len(clean) - 1) * max(0.0, min(1.0, q))
    lo = int(math.floor(index))
    hi = int(math.ceil(index))
    if lo == hi:
        return clean[lo]
    return clean[lo] + (clean[hi] - clean[lo]) * (index - lo)


class MomentumSurvivalEngine:
    """Online empirical predictor; shadow-only until separately certified."""

    def __init__(self, min_samples: int = 30, max_samples_per_symbol: int = 3000,
                 max_pending_per_symbol: int = 256, max_observation_gap_ms: int = 8000):
        self.min_samples = max(10, min(500, int(min_samples)))
        self.max_samples_per_symbol = max(100, min(20000, int(max_samples_per_symbol)))
        self.max_pending_per_symbol = max(20, min(2000, int(max_pending_per_symbol)))
        self.max_observation_gap_ms = max(1000, min(30000, int(max_observation_gap_ms)))
        self._pending: dict[str, deque] = defaultdict(lambda: deque(maxlen=self.max_pending_per_symbol))
        self._samples: dict[str, deque] = defaultdict(lambda: deque(maxlen=self.max_samples_per_symbol))
        self._pooled_samples: deque = deque(maxlen=10000)
        self._sample_ids_by_symbol: dict[str, set[str]] = defaultdict(set)
        self._pooled_sample_ids: set[str] = set()
        self._last_timestamp: dict[str, int] = {}
        self._observations = 0
        self._labelled = 0
        self._rejected_gaps = 0
        self._latest_predictions: dict[tuple[str, str], dict[str, Any]] = {}

    @staticmethod
    def _features_complete(features: dict[str, Any] | None) -> bool:
        return isinstance(features, dict) and all(_finite(features.get(key)) is not None for key in _FEATURES)

    @staticmethod
    def _normalize_features(features: dict[str, Any] | None) -> dict[str, float]:
        source = features if isinstance(features, dict) else {}
        defaults = {"price_move_pct": 0.0, "delta_ratio": 0.0,
                    "book_imbalance": 0.0, "path_efficiency": 0.0, "spread_pct": 0.0}
        limits = {"price_move_pct": 0.5, "delta_ratio": 1.0,
                  "book_imbalance": 1.0, "path_efficiency": 1.0, "spread_pct": 0.5}
        result = {}
        for key in _FEATURES:
            value = _finite(source.get(key))
            value = defaults[key] if value is None else value
            result[key] = max(-1.0, min(1.0, value / limits[key]))
        return result

    @staticmethod
    def _distance(left: dict[str, float], right: dict[str, float]) -> float:
        return math.sqrt(sum((left[key] - right[key]) ** 2 for key in _FEATURES) / len(_FEATURES))

    def observe(self, symbol: str, timestamp_ms: int, price: float,
                features: dict[str, Any] | None = None) -> dict[str, Any]:
        symbol = str(symbol or "").strip().upper()
        ts = _finite(timestamp_ms)
        px = _finite(price)
        if not symbol or ts is None or px is None or px <= 0:
            return {"accepted": False, "reason": "INVALID_OBSERVATION"}
        if not self._features_complete(features):
            return {"accepted": False, "reason": "INCOMPLETE_FEATURE_VECTOR"}
        ts = int(ts)
        previous_ts = self._last_timestamp.get(symbol)
        if previous_ts is not None and ts <= previous_ts:
            return {"accepted": False, "reason": "NON_MONOTONIC_TIMESTAMP"}
        gap_expired = []
        if previous_ts is not None and ts - previous_ts > self.max_observation_gap_ms:
            for prior in self._pending[symbol]:
                candidate = prior.get("candidate")
                if candidate and not prior.get("sample_saved"):
                    gap_expired.append({
                        "id": candidate["id"], "symbol": symbol,
                        "label_status": "INCOMPLETE_GAP", "labelled_at_ms": ts,
                    })
            self._pending[symbol].clear()
            self._rejected_gaps += 1
        normalized = self._normalize_features(features)
        history = self._pending[symbol]
        current = {"timestamp_ms": ts, "price": px, "features": normalized}
        history.append(current)
        self._last_timestamp[symbol] = ts
        self._observations += 1
        completed = gap_expired + self._mature(symbol, history, current)
        return {"accepted": True, "symbol": symbol, "timestamp_ms": ts,
                "completed_samples": completed}

    def mark_candidate(self, symbol: str, side: str, timestamp_ms: int, sample_id: str,
                       metadata: dict[str, Any] | None = None) -> dict[str, Any]:
        """Mark the exact Stage 3 observation as a directional opportunity origin."""
        symbol = str(symbol or "").strip().upper()
        side = str(side or "").strip().upper()
        try:
            ts = int(timestamp_ms)
        except (TypeError, ValueError, OverflowError):
            ts = -1
        history = self._pending.get(symbol)
        origin = next((point for point in reversed(history or ())
                       if point.get("timestamp_ms") == ts), None)
        record = {
            "id": str(sample_id), "symbol": symbol, "side": side,
            "observed_at_ms": ts, "label_status": "PENDING",
            "feature_vector": dict((metadata or {}).get("feature_vector") or {}),
            "decision_snapshot": dict((metadata or {}).get("decision_snapshot") or {}),
            "market_evidence": dict((metadata or {}).get("market_evidence") or {}),
            "origin_price": _finite((metadata or {}).get("price")),
            "stage4_status": str((metadata or {}).get("stage4_status") or "NOT_ATTEMPTED"),
        }
        if side not in ("BUY", "SELL") or not symbol:
            record["label_status"] = "UNTRAINABLE_DIRECTION"
            return record
        if origin is None:
            record["label_status"] = "UNTRAINABLE_MISSING_ORIGIN"
            return record
        if not self._features_complete(origin.get("features")):
            record["label_status"] = "UNTRAINABLE_FEATURES"
            return record
        origin["candidate"] = {
            "id": str(sample_id), "side": side,
            "metadata": record,
        }
        return record

    def _append_symbol_sample(self, symbol: str, sample: dict[str, Any]) -> None:
        bucket = self._samples[symbol]
        if bucket.maxlen and len(bucket) >= bucket.maxlen:
            self._sample_ids_by_symbol[symbol].discard(str(bucket[0].get("sample_id") or ""))
        bucket.append(sample)
        self._sample_ids_by_symbol[symbol].add(str(sample.get("sample_id") or ""))

    def _append_pooled_sample(self, sample: dict[str, Any]) -> None:
        if self._pooled_samples.maxlen and len(self._pooled_samples) >= self._pooled_samples.maxlen:
            self._pooled_sample_ids.discard(str(self._pooled_samples[0].get("sample_id") or ""))
        self._pooled_samples.append(sample)
        self._pooled_sample_ids.add(str(sample.get("sample_id") or ""))

    def load_completed_samples(self, symbol: str, rows: list[dict[str, Any]]) -> int:
        """Hydrate the bounded in-memory estimator from durable, completed DB rows."""
        symbol = str(symbol or "").strip().upper()
        loaded = 0
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, dict) or str(row.get("label_status", "")).upper() != "COMPLETE":
                continue
            features = row.get("feature_vector")
            labels = row.get("labels")
            if not self._features_complete(features) or not isinstance(labels, dict):
                continue
            normalized_labels = {}
            for horizon in HORIZONS_SECONDS:
                label = labels.get(str(horizon), labels.get(horizon))
                if not isinstance(label, dict):
                    break
                try:
                    normalized_labels[horizon] = {
                        "up_mfe_pct": float(label["up_mfe_pct"]),
                        "up_mae_pct": float(label["up_mae_pct"]),
                        "down_mfe_pct": float(label["down_mfe_pct"]),
                        "down_mae_pct": float(label["down_mae_pct"]),
                        "up_survived": bool(label["up_survived"]),
                        "down_survived": bool(label["down_survived"]),
                        "end_return_pct": float(label["end_return_pct"]),
                        "observed_duration_ms": int(label["observed_duration_ms"]),
                    }
                except (KeyError, TypeError, ValueError, OverflowError):
                    break
            if len(normalized_labels) != len(HORIZONS_SECONDS):
                continue
            sample_id = str(row.get("id") or f"{symbol}:{row.get('observed_at_ms')}")
            raw_path = labels.get("forward_path", [])
            forward_path = []
            if isinstance(raw_path, list):
                for point in raw_path:
                    if not isinstance(point, dict):
                        continue
                    offset = _finite(point.get("offset_ms"))
                    ret = _finite(point.get("return_pct"))
                    if offset is not None and ret is not None and offset > 0:
                        forward_path.append((int(offset), float(ret)))
            sample = {
                "features": self._normalize_features(features),
                "timestamp_ms": int(row.get("observed_at_ms") or 0),
                "labels": normalized_labels,
                "forward_path": forward_path,
                "sample_id": sample_id,
                "symbol": symbol,
            }
            if sample_id not in self._sample_ids_by_symbol[symbol]:
                self._append_symbol_sample(symbol, sample)
                loaded += 1
            if sample_id not in self._pooled_sample_ids:
                self._append_pooled_sample(sample)
        return loaded

    def load_pooled_completed_samples(self, rows: list[dict[str, Any]]) -> int:
        """Hydrate same-symbol and cross-symbol fallback pools from recent durable history."""
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in rows if isinstance(rows, list) else []:
            if isinstance(row, dict):
                symbol = str(row.get("symbol") or "").strip().upper()
                if symbol:
                    grouped[symbol].append(row)
        return sum(self.load_completed_samples(symbol, items) for symbol, items in grouped.items())

    def _mature(self, symbol: str, history: deque, current: dict[str, Any]) -> list[dict[str, Any]]:
        now = current["timestamp_ms"]
        matured: list[dict[str, Any]] = []
        for origin in list(history)[:-1]:
            elapsed = now - origin["timestamp_ms"]
            if elapsed < HORIZONS_SECONDS[0] * 1000:
                continue
            path = [point for point in history
                    if origin["timestamp_ms"] <= point["timestamp_ms"] <= now]
            if len(path) < 2:
                continue
            start = origin["price"]
            labels = origin.setdefault("labels", {})
            for horizon in HORIZONS_SECONDS:
                if horizon in labels:
                    continue
                target = origin["timestamp_ms"] + horizon * 1000
                future = [point for point in path if point["timestamp_ms"] >= target]
                if not future:
                    continue
                endpoint = future[0]
                lateness = endpoint["timestamp_ms"] - target
                if lateness > min(self.max_observation_gap_ms, max(2000, horizon * 250)):
                    continue
                segment = [point for point in path if point["timestamp_ms"] <= endpoint["timestamp_ms"]]
                prices = [point["price"] for point in segment]
                end_return = (endpoint["price"] - start) / start * 100.0
                labels[horizon] = {
                    "up_mfe_pct": max(0.0, (max(prices) - start) / start * 100.0),
                    "up_mae_pct": max(0.0, (start - min(prices)) / start * 100.0),
                    "down_mfe_pct": max(0.0, (start - min(prices)) / start * 100.0),
                    "down_mae_pct": max(0.0, (max(prices) - start) / start * 100.0),
                    "up_survived": end_return > 0.0,
                    "down_survived": end_return < 0.0,
                    "end_return_pct": end_return,
                    "observed_duration_ms": endpoint["timestamp_ms"] - origin["timestamp_ms"],
                }
            candidate = origin.get("candidate")
            if (candidate and len(labels) == len(HORIZONS_SECONDS)
                    and not origin.get("sample_saved")):
                forward_path = [
                    {
                        "offset_ms": point["timestamp_ms"] - origin["timestamp_ms"],
                        "return_pct": (point["price"] - start) / start * 100.0,
                    }
                    for point in path if point["timestamp_ms"] > origin["timestamp_ms"]
                ]
                persisted_labels = {str(k): dict(v) for k, v in labels.items()}
                persisted_labels["forward_path"] = forward_path
                sample = {
                    "id": candidate["id"], "symbol": symbol,
                    "side": candidate["side"],
                    "observed_at_ms": origin["timestamp_ms"],
                    "feature_vector": candidate["metadata"].get("feature_vector", {}),
                    "decision_snapshot": candidate["metadata"].get("decision_snapshot", {}),
                    "market_evidence": candidate["metadata"].get("market_evidence", {}),
                    "origin_price": start,
                    "labels": persisted_labels,
                    "label_status": "COMPLETE",
                    "labelled_at_ms": now,
                }
                sample_entry = {
                    "features": origin["features"], "timestamp_ms": origin["timestamp_ms"],
                    "labels": dict(labels), "forward_path": [
                        (point["offset_ms"], point["return_pct"]) for point in forward_path
                    ],
                    "sample_id": candidate["id"], "symbol": symbol,
                }
                sample_id = str(candidate["id"])
                if sample_id not in self._sample_ids_by_symbol[symbol]:
                    self._append_symbol_sample(symbol, sample_entry)
                if sample_id not in self._pooled_sample_ids:
                    self._append_pooled_sample(sample_entry)
                origin["sample_saved"] = True
                self._labelled += 1
                matured.append(sample)
        # Remove old origins once their longest horizon has matured or expired.
        while history and now - history[0]["timestamp_ms"] > (HORIZONS_SECONDS[-1] * 1000 + self.max_observation_gap_ms):
            expired = history.popleft()
            candidate = expired.get("candidate")
            if candidate and not expired.get("sample_saved"):
                matured.append({
                    "id": candidate["id"], "symbol": symbol,
                    "label_status": "INCOMPLETE_GAP",
                    "labelled_at_ms": now,
                })
        return matured

    def predict(self, symbol: str, side: str, features: dict[str, Any] | None = None,
                now_ms: int | None = None) -> dict[str, Any]:
        symbol = str(symbol or "").strip().upper()
        side = str(side or "").strip().upper()
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        if side not in ("BUY", "SELL"):
            return {"engine": "momentum_survival", "status": "NOT_APPLICABLE",
                    "reason": "DIRECTION_REQUIRED", "mode": "SHADOW_ONLY",
                    "execution_authorized": False}
        if not self._features_complete(features):
            return {"engine": "momentum_survival", "status": "INSUFFICIENT_FEATURES",
                    "reason": "INCOMPLETE_FEATURE_VECTOR", "mode": "SHADOW_ONLY",
                    "execution_authorized": False}
        current = self._normalize_features(features)
        same_symbol = list(self._samples.get(symbol, ()))
        pooled = list(self._pooled_samples)
        per_horizon = {}
        counts = {}
        same_counts = {}
        pooled_counts = {}
        scopes = set()
        for horizon in HORIZONS_SECONDS:
            same_eligible = [sample for sample in same_symbol if horizon in sample["labels"]]
            pooled_eligible = [sample for sample in pooled if horizon in sample["labels"]]
            same_counts[str(horizon)] = len(same_eligible)
            pooled_counts[str(horizon)] = len(pooled_eligible)
            if len(same_eligible) >= self.min_samples:
                eligible = same_eligible
                sample_scope = "SAME_SYMBOL"
            else:
                eligible = pooled_eligible
                sample_scope = "CROSS_SYMBOL_NEAREST_NEIGHBOURS"
            counts[str(horizon)] = len(eligible)
            if len(eligible) < self.min_samples:
                continue
            ranked = sorted(eligible, key=lambda sample: self._distance(current, sample["features"]))
            neighbors = ranked[:min(50, max(self.min_samples, int(math.sqrt(len(ranked)) * 3)))]
            weighted = []
            for sample in neighbors:
                distance = self._distance(current, sample["features"])
                weight = 1.0 / max(0.05, distance)
                label = sample["labels"][horizon]
                key = "up" if side == "BUY" else "down"
                weighted.append((weight, label, key))
            total_weight = sum(item[0] for item in weighted)
            survival = sum(w for w, label, key in weighted if label[f"{key}_survived"]) / total_weight
            mfe_key = "up_mfe_pct" if side == "BUY" else "down_mfe_pct"
            mae_key = "up_mae_pct" if side == "BUY" else "down_mae_pct"
            mfe = [label[mfe_key] for _, label, _ in weighted]
            mae = [label[mae_key] for _, label, _ in weighted]
            scopes.add(sample_scope)
            per_horizon[str(horizon)] = {
                "continuation_probability": round(survival, 4),
                "mfe_median_pct": round(_quantile(mfe, 0.50), 6),
                "mfe_p75_pct": round(_quantile(mfe, 0.75), 6),
                "mae_median_pct": round(_quantile(mae, 0.50), 6),
                "mae_p75_pct": round(_quantile(mae, 0.75), 6),
                "comparable_samples": len(weighted),
                "sample_scope": sample_scope,
                "median_feature_distance": round(_quantile(
                    [self._distance(current, sample["features"]) for sample in neighbors], 0.50), 5),
            }
        ready = len(per_horizon) == len(HORIZONS_SECONDS)
        return {
            "engine": "momentum_survival",
            "version": 2,
            "status": "RESEARCH_READY" if ready else "WARMING_UP",
            "reason": None if ready else "INSUFFICIENT_LABELLED_COMPARABLE_HISTORY",
            "mode": "SHADOW_ONLY",
            "symbol": symbol,
            "side": side,
            "generated_at_ms": now,
            "source": "DURABLE_LIVE_FORWARD_LABELLED_MARKET_OBSERVATIONS",
            "horizons_seconds": list(HORIZONS_SECONDS),
            "sample_counts_by_horizon": counts,
            "same_symbol_counts_by_horizon": same_counts,
            "pooled_counts_by_horizon": pooled_counts,
            "sample_scope": next(iter(scopes)) if len(scopes) == 1 else "MIXED" if scopes else "NONE",
            "minimum_samples_per_horizon": self.min_samples,
            "predictions": per_horizon,
            "execution_authorized": False,
            "diagnostics": [
                "Same-symbol examples are preferred whenever their per-horizon minimum is met.",
                "Otherwise nearest neighbours are drawn from a cross-symbol pool using normalized, dimensionless microstructure features.",
                "Cross-symbol estimates are research fallbacks and require separate calibration before execution use.",
                "Probabilities are empirical estimates, not guarantees; this engine is shadow-only.",
            ],
        }

    def barrier_assessment(
        self, symbol: str, side: str, take_profit_pct: float, stop_loss_pct: float,
        features: dict[str, Any] | None = None, horizons: tuple[int, ...] = HORIZONS_SECONDS,
        fee_round_trip_pct: float | None = None, slippage_round_trip_pct: float | None = None,
        funding_cost_pct: float | None = None,
    ) -> dict[str, Any]:
        """Estimate sampled-path TP/SL/expiry outcomes for caller-supplied barriers.

        Path resolution is the research sampling interval (currently two seconds),
        not exchange-tick resolution. Both barrier touches inside one interval
        cannot be ordered and are intentionally not inferred.
        """
        symbol = str(symbol or "").strip().upper()
        side = str(side or "").strip().upper()
        tp = _finite(take_profit_pct)
        sl = _finite(stop_loss_pct)
        if side not in ("BUY", "SELL") or tp is None or sl is None or tp <= 0 or sl <= 0:
            return {"status": "INVALID_BARRIERS", "execution_authorized": False}
        if not self._features_complete(features):
            return {"status": "INSUFFICIENT_FEATURES", "execution_authorized": False}
        current = self._normalize_features(features)
        same_symbol = [sample for sample in self._samples.get(symbol, ()) if sample.get("forward_path")]
        pooled = [sample for sample in self._pooled_samples if sample.get("forward_path")]
        source = same_symbol if len(same_symbol) >= self.min_samples else pooled
        scope = "SAME_SYMBOL" if source is same_symbol else "CROSS_SYMBOL_NEAREST_NEIGHBOURS"
        ranked = sorted(source, key=lambda sample: self._distance(current, sample["features"]))
        neighbors = ranked[:min(50, max(self.min_samples, int(math.sqrt(len(ranked)) * 3)))]
        path_steps = [
            right[0] - left[0]
            for sample in neighbors
            for left, right in zip(sample["forward_path"], sample["forward_path"][1:])
            if right[0] > left[0]
        ]
        path_resolution_ms = int(_quantile([float(step) for step in path_steps], 0.50) or 0)
        result = {}
        for horizon in horizons:
            horizon_ms = int(horizon) * 1000
            rows = []
            for sample in neighbors:
                path = [(offset, ret) for offset, ret in sample["forward_path"] if offset <= horizon_ms]
                if not path:
                    continue
                outcome = "TIMEOUT"
                realized = path[-1][1] if side == "BUY" else -path[-1][1]
                for _, raw_return in path:
                    directional_return = raw_return if side == "BUY" else -raw_return
                    if directional_return >= tp:
                        outcome, realized = "TAKE_PROFIT", tp
                        break
                    if directional_return <= -sl:
                        outcome, realized = "STOP_LOSS", -sl
                        break
                distance = self._distance(current, sample["features"])
                weight = 1.0 / max(0.05, distance)
                rows.append((weight, outcome, realized))
            total_weight = sum(row[0] for row in rows)
            if len(rows) < self.min_samples or total_weight <= 0:
                result[str(horizon)] = {
                    "status": "WARMING_UP", "comparable_samples": len(rows),
                    "sample_scope": scope, "tp_before_sl_probability": None,
                }
                continue
            tp_weight = sum(w for w, outcome, _ in rows if outcome == "TAKE_PROFIT")
            sl_weight = sum(w for w, outcome, _ in rows if outcome == "STOP_LOSS")
            timeout_weight = sum(w for w, outcome, _ in rows if outcome == "TIMEOUT")
            gross = sum(w * realized for w, _, realized in rows) / total_weight
            costs = [fee_round_trip_pct, slippage_round_trip_pct, funding_cost_pct]
            known_costs = [_finite(item) for item in costs]
            net = None
            if all(item is not None and item >= 0 for item in known_costs):
                net = gross - sum(known_costs)
            result[str(horizon)] = {
                "status": "RESEARCH_ESTIMATE",
                "tp_before_sl_probability": round(tp_weight / total_weight, 4),
                "conditional_tp_before_sl_probability": round(
                    tp_weight / (tp_weight + sl_weight), 4
                ) if tp_weight + sl_weight > 0 else None,
                "stop_loss_probability": round(sl_weight / total_weight, 4),
                "expiry_probability": round(timeout_weight / total_weight, 4),
                "expected_gross_price_return_pct": round(gross, 6),
                "expected_net_price_return_pct": round(net, 6) if net is not None else None,
                "cost_model_complete": net is not None,
                "comparable_samples": len(rows),
                "sample_scope": scope,
                "path_resolution_ms": path_resolution_ms,
            }
        return {
            "engine": "momentum_survival",
            "status": "RESEARCH_ESTIMATE" if result and all(
                item.get("status") == "RESEARCH_ESTIMATE" for item in result.values()
            ) else "WARMING_UP",
            "symbol": symbol, "side": side,
            "take_profit_pct": tp, "stop_loss_pct": sl,
            "horizons_seconds": list(horizons),
            "barrier_predictions": result,
            "mode": "SHADOW_ONLY", "execution_authorized": False,
            "diagnostics": [
                "Barrier outcomes use the stored two-second sampled mid-price path; intrainterval touches may be missed.",
                "Expiry outcomes use the last sampled mark at or before the horizon.",
                "Net return is withheld unless round-trip fee, slippage, and funding costs are all supplied.",
                "These are empirical research estimates, not calibrated probabilities or execution permission.",
            ],
        }

    def predict_and_cache(self, symbol: str, side: str, features: dict[str, Any] | None = None,
                          now_ms: int | None = None) -> dict[str, Any]:
        result = self.predict(symbol, side, features, now_ms)
        key = (str(symbol or "").strip().upper(), str(side or "").strip().upper())
        self._latest_predictions[key] = result
        return result

    def latest_prediction(self, symbol: str, side: str, now_ms: int | None = None,
                           max_age_ms: int = 10000) -> dict[str, Any]:
        key = (str(symbol or "").strip().upper(), str(side or "").strip().upper())
        cached = self._latest_predictions.get(key)
        if cached is None:
            return {
                "engine": "momentum_survival", "status": "WARMING_UP",
                "reason": "NO_ASYNC_PREDICTION_AVAILABLE", "mode": "SHADOW_ONLY",
                "execution_authorized": False,
            }
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        age = max(0, now - int(cached.get("generated_at_ms", 0)))
        if age > max(1000, int(max_age_ms)):
            return {
                "engine": "momentum_survival", "status": "STALE",
                "reason": "PREDICTION_EXCEEDED_MAX_AGE", "mode": "SHADOW_ONLY",
                "symbol": key[0], "side": key[1], "age_ms": age,
                "execution_authorized": False,
            }
        return {**cached, "age_ms": age, "cache_status": "FRESH"}

    def status(self) -> dict[str, Any]:
        return {
            "engine": "momentum_survival",
            "version": 1,
            "mode": "SHADOW_ONLY",
            "observations": self._observations,
            "labelled_examples": self._labelled,
            "pooled_examples": len(self._pooled_samples),
            "pooled_symbols": len({sample.get("symbol") for sample in self._pooled_samples}),
            "tracked_symbols": len(self._samples),
            "pending_symbols": len(self._pending),
            "rejected_observation_gaps": self._rejected_gaps,
            "minimum_samples_per_horizon": self.min_samples,
            "horizons_seconds": list(HORIZONS_SECONDS),
        }
