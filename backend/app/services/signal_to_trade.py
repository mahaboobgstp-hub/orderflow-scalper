"""Stage 6.2 signal-to-trade qualification.

Converts a nine-layer decision into an auditable, short-lived Demo candidate.
This module is deliberately read-only: it never submits, simulates, or routes orders.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import time
from typing import Any


_SYMBOL = re.compile(r"^[A-Z0-9]{2,30}$")


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


class SignalToTradeEngine:
    """Strict qualification boundary between signals and later execution stages."""

    def __init__(self, config: dict[str, Any] | None = None):
        self.config = dict(config or {})
        ttl = _finite(self.config.get("candidate_ttl_ms", 5000))
        # Signal validity is an absolute five-second ceiling; configuration cannot extend it.
        self.candidate_ttl_ms = int(max(250, min(5000, ttl if ttl is not None else 5000)))
        self.min_score = _finite(self.config.get("minimum_score", 55.0))
        self.min_score = max(0.0, min(100.0, self.min_score if self.min_score is not None else 55.0))
        self.min_consensus = _finite(self.config.get("minimum_consensus_ratio", 0.65))
        self.min_consensus = max(0.5, min(1.0, self.min_consensus if self.min_consensus is not None else 0.65))

    def status(self) -> dict[str, Any]:
        return {
            "stage": "6.2",
            "engine": "signal_to_trade_qualification",
            "mode": "BINANCE_FUTURES_DEMO_CANDIDATE",
            "candidate_ttl_ms": self.candidate_ttl_ms,
            "minimum_score": self.min_score,
            "minimum_consensus_ratio": self.min_consensus,
            "exchange_order_submission": False,
            "paper_order_submission": False,
            "live_execution_enabled": False,
        }

    def build_candidate(
        self,
        decision: dict[str, Any],
        market: dict[str, Any],
        *,
        exchange: str | None = None,
        book_synchronized: bool = False,
        book_stale: bool = True,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        now = int(now_ms if now_ms is not None else time.time() * 1000)
        decision = decision if isinstance(decision, dict) else {}
        market = market if isinstance(market, dict) else {}
        symbol = str(decision.get("symbol") or market.get("symbol") or "").strip().upper()
        side = str(decision.get("side") or "").strip().upper()
        selected_exchange = str(exchange or decision.get("exchange") or "binance").strip().lower()
        blockers: list[str] = []

        if selected_exchange != "binance":
            blockers.append("BINANCE_FUTURES_DEMO_ONLY")
        if not _SYMBOL.fullmatch(symbol):
            blockers.append("INVALID_SYMBOL")
        if decision.get("decision") not in ("BUY", "SELL") or decision.get("entry_eligible") is not True:
            blockers.append("DIRECTIONAL_SIGNAL_NOT_ELIGIBLE")
        if side not in ("BUY", "SELL") or side != decision.get("decision"):
            blockers.append("SIGNAL_SIDE_MISMATCH")
        if not book_synchronized or book_stale:
            blockers.append("ORDER_BOOK_NOT_SYNCHRONIZED_AND_FRESH")

        price = _finite(market.get("last_price", decision.get("price")))
        if price is None or price <= 0:
            blockers.append("INVALID_REFERENCE_PRICE")

        score = _finite(decision.get("score"))
        consensus = _finite(decision.get("consensus_ratio"))
        if score is None or abs(score) < self.min_score:
            blockers.append("SIGNAL_SCORE_BELOW_MINIMUM")
        elif (side == "BUY" and score <= 0) or (side == "SELL" and score >= 0):
            blockers.append("SIGNAL_SCORE_DIRECTION_MISMATCH")
        if consensus is None or consensus < self.min_consensus:
            blockers.append("DIRECTIONAL_CONSENSUS_BELOW_MINIMUM")

        layers = decision.get("layers") if isinstance(decision.get("layers"), dict) else {}
        risk = layers.get("risk_execution") if isinstance(layers.get("risk_execution"), dict) else {}
        risk_data = risk.get("data") if isinstance(risk.get("data"), dict) else {}
        if risk.get("available") is not True or risk.get("direction") == "BLOCK" or risk_data.get("allowed") is not True:
            blockers.append("RISK_EXECUTION_GATE_NOT_PASSED")
        liquidity = layers.get("spread_liquidity") if isinstance(layers.get("spread_liquidity"), dict) else {}
        liquidity_data = liquidity.get("data") if isinstance(liquidity.get("data"), dict) else {}
        if liquidity.get("available") is not True or liquidity.get("direction") == "BLOCK" or liquidity_data.get("passed") is not True:
            blockers.append("SPREAD_LIQUIDITY_GATE_NOT_PASSED")
        missing_critical = decision.get("critical_unavailable_layers")
        if not isinstance(missing_critical, list) or missing_critical:
            blockers.append("CRITICAL_SIGNAL_LAYER_UNAVAILABLE")

        if blockers:
            return {
                "stage": "6.2",
                "status": "BLOCKED",
                "eligible": False,
                "candidate": None,
                "blockers": list(dict.fromkeys(blockers)),
                "mode": "BINANCE_FUTURES_DEMO_CANDIDATE",
                "exchange_order_submission": False,
                "live_execution_enabled": False,
            }

        evidence_key = {
            "symbol": symbol,
            "side": side,
            "exchange": selected_exchange,
            "score": round(score, 4),
            "consensus": round(consensus, 6),
            "reference_price": round(price, 12),
            "book_update_id": market.get("book_update_id"),
            "scan_id": market.get("scan_id"),
            "book_received_at_ms": market.get("book_received_at_ms"),
            "trade_window_start_ms": market.get("trade_window_start_ms"),
            "trade_window_end_ms": market.get("trade_window_end_ms"),
            "market_event_id": market.get("market_event_id"),
        }
        encoded = json.dumps(evidence_key, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        candidate_id = "s62_" + hashlib.sha256(encoded).hexdigest()[:32]
        candidate = {
            "candidate_id": candidate_id,
            "symbol": symbol,
            "side": side,
            "exchange": evidence_key["exchange"],
            "reference_price": price,
            "scan_id": evidence_key.get("scan_id"),
            "book_update_id": evidence_key.get("book_update_id"),
            "book_received_at_ms": evidence_key.get("book_received_at_ms"),
            "trade_window_start_ms": evidence_key.get("trade_window_start_ms"),
            "trade_window_end_ms": evidence_key.get("trade_window_end_ms"),
            "signal_score": score,
            "consensus_ratio": consensus,
            "directional_layers_available": decision.get("directional_layers_available"),
            "minimum_layers_required": decision.get("minimum_layers_required"),
            "critical_unavailable_layers": [],
            "risk_gate": {
                "allowed": True,
                "blockers": [],
                "risk_limit_basis_equity": risk_data.get("risk_limit_basis_equity"),
            },
            "market_quality": {
                "spread_pct": _finite(market.get("spread_pct")),
                "quote_volume_24h": _finite(market.get("quote_volume_24h")),
                "book_synchronized": True,
                "book_stale": False,
            },
            "layer_evidence": layers,
            "created_at_ms": now,
            "expires_at_ms": now + self.candidate_ttl_ms,
            "status": "ELIGIBLE_DEMO_CANDIDATE",
            "mode": "BINANCE_FUTURES_DEMO_CANDIDATE",
            "execution_authorized": False,
            "order_placement_attempted": False,
            "live_execution_enabled": False,
        }
        return {
            "stage": "6.2",
            "status": "ELIGIBLE",
            "eligible": True,
            "candidate": candidate,
            "blockers": [],
            "mode": "BINANCE_FUTURES_DEMO_CANDIDATE",
            "exchange_order_submission": False,
            "live_execution_enabled": False,
        }
