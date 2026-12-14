import time

from app.services.candidate_lifecycle import CandidateLifecycle, candidate_signal_expired, validate_candidate_freshness


def candidate():
    return {
        "candidate_id": "candidate-1",
        "symbol": "SYRUPUSDT",
        "side": "SELL",
        "reference_price": 1.0,
        "expires_at_ms": 1000,
        "status": "ELIGIBLE_DEMO_CANDIDATE",
    }


def fresh_quote(now):
    return {"bidPrice": "0.999", "askPrice": "1.001", "observed_at_ms": now}


def fresh_book(now):
    return {
        "synchronized": True,
        "stale": False,
        "integrity_error": None,
        "received_timestamp_ms": now,
        "best_bid": 0.999,
        "best_ask": 1.001,
    }


def test_expired_signal_can_receive_new_execution_lease_only_after_fresh_revalidation():
    now = int(time.time() * 1000)
    item = candidate()
    item["expires_at_ms"] = now - 10000
    lifecycle = CandidateLifecycle(item)
    lifecycle.transition("QUEUED")
    lifecycle.transition("PREFLIGHT")
    lifecycle.transition("REVALIDATING")

    validation = validate_candidate_freshness(item, fresh_quote(now), fresh_book(now), now_ms=now)
    assert validation["valid"] is True

    leased = lifecycle.execution_lease(now_ms=now, ttl_ms=5000, reference_price=validation["execution_price"])
    assert leased["signal_expires_at_ms"] == now - 10000
    assert leased["expires_at_ms"] == now + 5000
    assert leased["candidate_id"] == item["candidate_id"]
    assert lifecycle.state == "READY_FOR_RISK"


def test_stale_or_unsynchronized_book_is_rejected():
    now = int(time.time() * 1000)
    book = fresh_book(now)
    book["stale"] = True
    result = validate_candidate_freshness(candidate(), fresh_quote(now), book, now_ms=now)
    assert result["valid"] is False
    assert result["reason"] == "FRESH_SYNCHRONIZED_ORDER_BOOK_REQUIRED"


def test_market_price_movement_does_not_invalidate_directional_signal():
    now = int(time.time() * 1000)
    quote = {"bidPrice": "1.03", "askPrice": "1.031", "observed_at_ms": now}
    book = fresh_book(now)
    book.update({"best_bid": 1.03, "best_ask": 1.031})
    result = validate_candidate_freshness(candidate(), quote, book, now_ms=now)
    assert result["valid"] is True
    assert result["execution_price"] == 1.03
    assert result["signal_price_drift_pct"] is None


def test_lifecycle_rejects_invalid_transition():
    lifecycle = CandidateLifecycle(candidate())
    try:
        lifecycle.transition("PROTECTED")
    except ValueError as exc:
        assert "Invalid candidate lifecycle transition" in str(exc)
    else:
        raise AssertionError("Invalid lifecycle transition was accepted")


def test_original_five_second_signal_expiry_is_checked_at_validation_completion():
    item = candidate()
    item["expires_at_ms"] = 6000

    assert candidate_signal_expired(item, 5999) is False
    assert candidate_signal_expired(item, 6000) is True
    assert candidate_signal_expired(item, 6001) is True


def test_original_signal_expiry_fails_closed_for_missing_or_invalid_deadline():
    item = candidate()
    item.pop("expires_at_ms")
    assert candidate_signal_expired(item, 1000) is True
    item["expires_at_ms"] = True
    assert candidate_signal_expired(item, 1000) is True
