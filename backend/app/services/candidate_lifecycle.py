"""Freshness-aware lifecycle for qualified Binance Futures Demo candidates.

This module never places orders. It separates signal lifetime from the short,
fresh execution lease granted only after live market data has been revalidated.
"""
from __future__ import annotations

import math
from typing import Any


_ALLOWED = {
    "CREATED": {"QUEUED", "REJECTED"},
    "QUEUED": {"PREFLIGHT", "REJECTED"},
    "PREFLIGHT": {"REVALIDATING", "REJECTED"},
    "REVALIDATING": {"READY_FOR_RISK", "REJECTED"},
    "READY_FOR_RISK": {"RISK_APPROVED", "REJECTED"},
    "RISK_APPROVED": {"FINAL_REVALIDATION", "REJECTED"},
    "FINAL_REVALIDATION": {"RESERVED", "REJECTED"},
    "RESERVED": {"ORDER_SUBMITTED", "REJECTED"},
    "ORDER_SUBMITTED": {"PROTECTED", "REJECTED"},
    "PROTECTED": set(),
    "REJECTED": set(),
}


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def candidate_signal_expired(candidate: dict[str, Any], validated_at_ms: int) -> bool:
    """Fail closed unless the original signal is valid at completed Stage 4 validation."""
    if not isinstance(candidate, dict):
        return True
    expires_at_ms = _number(candidate.get("expires_at_ms"))
    validated_at = _number(validated_at_ms)
    if expires_at_ms is None or validated_at is None:
        return True
    return int(validated_at) >= int(expires_at_ms)


class CandidateLifecycle:
    """Small in-memory state machine; durable risk reservation remains authoritative."""

    def __init__(self, candidate: dict[str, Any]):
        self.candidate = dict(candidate)
        self.state = "CREATED"
        self.events = [{"state": self.state}]
        self.signal_expires_at_ms = candidate.get("expires_at_ms")

    def transition(self, state: str, **details: Any) -> None:
        if state not in _ALLOWED.get(self.state, set()):
            raise ValueError(f"Invalid candidate lifecycle transition: {self.state} -> {state}")
        self.state = state
        self.events.append({"state": state, **details})

    def reject(self, reason: str, *, status: str = "REJECTED") -> dict[str, Any]:
        if self.state not in {"PROTECTED", "REJECTED"}:
            self.transition("REJECTED", reason=str(reason)[:200])
        return {
            "status": status,
            "reason": str(reason)[:200],
            "candidate_id": self.candidate.get("candidate_id"),
            "candidate_lifecycle": self.snapshot(),
            "live_execution_enabled": False,
        }

    def execution_lease(self, *, now_ms: int, ttl_ms: int, reference_price: float) -> dict[str, Any]:
        if self.state != "REVALIDATING":
            raise ValueError("Fresh execution lease requires successful revalidation.")
        lease_ttl = max(1000, min(15000, int(ttl_ms)))
        result = dict(self.candidate)
        result["signal_expires_at_ms"] = self.signal_expires_at_ms
        result["execution_lease_created_at_ms"] = int(now_ms)
        result["expires_at_ms"] = int(now_ms) + lease_ttl
        result["reference_price"] = float(reference_price)
        result["candidate_lifecycle_state"] = "READY_FOR_RISK"
        self.candidate = result
        self.transition("READY_FOR_RISK", lease_expires_at_ms=result["expires_at_ms"])
        return result

    def renew_execution_lease(self, *, now_ms: int, ttl_ms: int, reference_price: float) -> dict[str, Any]:
        if self.state not in {"READY_FOR_RISK", "RISK_APPROVED"}:
            raise ValueError("Execution lease renewal requires a revalidated candidate.")
        lease_ttl = max(1000, min(15000, int(ttl_ms)))
        self.candidate["reference_price"] = float(reference_price)
        self.candidate["execution_lease_created_at_ms"] = int(now_ms)
        self.candidate["expires_at_ms"] = int(now_ms) + lease_ttl
        self.events.append({
            "state": self.state,
            "event": "EXECUTION_LEASE_RENEWED_AFTER_REVALIDATION",
            "lease_expires_at_ms": self.candidate["expires_at_ms"],
        })
        return self.candidate

    def snapshot(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "signal_expires_at_ms": self.signal_expires_at_ms,
            "events": [dict(event) for event in self.events],
        }


def validate_candidate_freshness(
    candidate: dict[str, Any],
    quote: dict[str, Any],
    book: dict[str, Any] | None,
    *,
    now_ms: int,
    max_quote_age_ms: int = 2500,
    max_book_age_ms: int = 3000,
    max_price_drift_pct: float = 1.0,
) -> dict[str, Any]:
    """Validate a fresh quote and synchronized book against the qualified signal."""
    if not isinstance(candidate, dict) or candidate.get("status") != "ELIGIBLE_DEMO_CANDIDATE":
        return {"valid": False, "reason": "CANDIDATE_NOT_ELIGIBLE"}
    side = str(candidate.get("side", "")).upper()
    if side not in {"BUY", "SELL"}:
        return {"valid": False, "reason": "INVALID_CANDIDATE_SIDE"}

    observed = _number(quote.get("observed_at_ms"))
    bid = _number(quote.get("bidPrice"))
    ask = _number(quote.get("askPrice"))
    if observed is None or bid is None or ask is None or bid <= 0 or ask < bid:
        return {"valid": False, "reason": "LIVE_DEMO_QUOTE_INVALID"}
    quote_age = max(0, int(now_ms - observed))
    if quote_age > max_quote_age_ms:
        return {"valid": False, "reason": "LIVE_DEMO_QUOTE_STALE"}

    if not isinstance(book, dict):
        return {"valid": False, "reason": "FRESH_SYNCHRONIZED_ORDER_BOOK_UNAVAILABLE"}
    if book.get("synchronized") is not True or book.get("stale") is not False or book.get("integrity_error"):
        return {"valid": False, "reason": "FRESH_SYNCHRONIZED_ORDER_BOOK_REQUIRED"}
    book_received = _number(book.get("received_timestamp_ms"))
    if book_received is None:
        return {"valid": False, "reason": "ORDER_BOOK_TIMESTAMP_MISSING"}
    book_age = max(0, int(now_ms - book_received))
    if book_age > max_book_age_ms:
        return {"valid": False, "reason": "ORDER_BOOK_EVIDENCE_STALE"}

    book_bid = _number(book.get("best_bid"))
    book_ask = _number(book.get("best_ask"))
    if book_bid is None or book_ask is None:
        bids, asks = book.get("bids") or [], book.get("asks") or []
        try:
            book_bid = _number(bids[0][0])
            book_ask = _number(asks[0][0])
        except (TypeError, IndexError, KeyError):
            return {"valid": False, "reason": "ORDER_BOOK_TOP_OF_BOOK_INVALID"}
    if book_bid is None or book_ask is None or book_bid <= 0 or book_ask < book_bid:
        return {"valid": False, "reason": "ORDER_BOOK_TOP_OF_BOOK_INVALID"}

    mid = (bid + ask) / 2
    book_mid = (book_bid + book_ask) / 2
    book_quote_drift = abs(mid - book_mid) / book_mid * 100
    if book_quote_drift > max_price_drift_pct:
        return {"valid": False, "reason": "LIVE_QUOTE_BOOK_DIVERGENCE"}

    execution_price = ask if side == "BUY" else bid
    # The signal reference price is audit evidence, not an execution limit.
    # A qualified signal executes at the current market price; ordinary movement
    # away from the signal price must never invalidate it. Quote freshness,
    # synchronized-book integrity and quote/book divergence remain enforced.
    return {
        "valid": True,
        "reason": None,
        "execution_price": execution_price,
        "quote_age_ms": quote_age,
        "book_age_ms": book_age,
        "signal_price_drift_pct": None,
        "quote_book_drift_pct": book_quote_drift,
    }
