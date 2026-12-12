import pytest

from app.services.signal_to_trade import SignalToTradeEngine


def eligible_decision():
    return {
        "symbol": "BTCUSDT",
        "decision": "BUY",
        "side": "BUY",
        "entry_eligible": True,
        "score": 82.5,
        "consensus_ratio": 0.9,
        "directional_layers_available": 6,
        "minimum_layers_required": 4,
        "critical_unavailable_layers": [],
        "layers": {
            "risk_execution": {
                "available": True,
                "direction": "NEUTRAL",
                "data": {"allowed": True, "blockers": [], "risk_limit_basis_equity": 10000},
            },
            "spread_liquidity": {
                "available": True,
                "direction": "NEUTRAL",
                "data": {"passed": True},
            },
        },
    }


def eligible_market():
    return {
        "symbol": "BTCUSDT",
        "last_price": 100000,
        "spread_pct": 0.02,
        "quote_volume_24h": 50000000,
        "book_update_id": 12345,
    }


def test_valid_buy_signal_becomes_read_only_demo_candidate():
    result = SignalToTradeEngine().build_candidate(
        eligible_decision(), eligible_market(),
        exchange="binance", book_synchronized=True, book_stale=False, now_ms=1000,
    )
    assert result["status"] == "ELIGIBLE"
    candidate = result["candidate"]
    assert candidate["status"] == "ELIGIBLE_DEMO_CANDIDATE"
    assert candidate["side"] == "BUY"
    assert candidate["reference_price"] == 100000
    assert candidate["created_at_ms"] == 1000
    assert candidate["expires_at_ms"] == 31000
    assert candidate["execution_authorized"] is False
    assert candidate["order_placement_attempted"] is False
    assert candidate["live_execution_enabled"] is False


def test_valid_sell_signal_becomes_sell_candidate():
    decision = eligible_decision()
    decision.update({"decision": "SELL", "side": "SELL", "score": -82.5})
    result = SignalToTradeEngine().build_candidate(
        decision, eligible_market(), book_synchronized=True, book_stale=False, now_ms=1000,
    )
    assert result["eligible"] is True
    assert result["candidate"]["side"] == "SELL"


@pytest.mark.parametrize("decision_patch,market_patch,book_sync,book_stale,expected", [
    ({"decision": "HOLD", "side": "NEUTRAL", "entry_eligible": False}, {}, True, False, "DIRECTIONAL_SIGNAL_NOT_ELIGIBLE"),
    ({"decision": "BUY", "side": "SELL"}, {}, True, False, "SIGNAL_SIDE_MISMATCH"),
    ({"score": 40}, {}, True, False, "SIGNAL_SCORE_BELOW_MINIMUM"),
    ({"consensus_ratio": 0.51}, {}, True, False, "DIRECTIONAL_CONSENSUS_BELOW_MINIMUM"),
    ({}, {"last_price": float("nan")}, True, False, "INVALID_REFERENCE_PRICE"),
    ({}, {}, False, False, "ORDER_BOOK_NOT_SYNCHRONIZED_AND_FRESH"),
    ({}, {}, True, True, "ORDER_BOOK_NOT_SYNCHRONIZED_AND_FRESH"),
    ({}, {}, True, False, "RISK_EXECUTION_GATE_NOT_PASSED"),
    ({}, {}, True, False, "SPREAD_LIQUIDITY_GATE_NOT_PASSED"),
    ({"critical_unavailable_layers": ["aggressive_order_flow"]}, {}, True, False, "CRITICAL_SIGNAL_LAYER_UNAVAILABLE"),
])
def test_blockers_prevent_candidate_creation(decision_patch, market_patch, book_sync, book_stale, expected):
    decision = eligible_decision()
    decision.update(decision_patch)
    market = eligible_market()
    market.update(market_patch)
    if expected == "RISK_EXECUTION_GATE_NOT_PASSED":
        decision["layers"]["risk_execution"]["data"]["allowed"] = False
    if expected == "SPREAD_LIQUIDITY_GATE_NOT_PASSED":
        decision["layers"]["spread_liquidity"]["data"]["passed"] = False
    result = SignalToTradeEngine().build_candidate(
        decision, market, book_synchronized=book_sync, book_stale=book_stale, now_ms=1000,
    )
    assert result["status"] == "BLOCKED"
    assert result["candidate"] is None
    assert expected in result["blockers"]


def test_candidate_identity_is_idempotent_for_same_signal_evidence():
    engine = SignalToTradeEngine()
    first = engine.build_candidate(
        eligible_decision(), eligible_market(), book_synchronized=True, book_stale=False, now_ms=1000,
    )["candidate"]
    second = engine.build_candidate(
        eligible_decision(), eligible_market(), book_synchronized=True, book_stale=False, now_ms=2000,
    )["candidate"]
    assert first["candidate_id"] == second["candidate_id"]


def test_market_event_changes_candidate_identity():
    engine = SignalToTradeEngine()
    market = eligible_market()
    first = engine.build_candidate(
        eligible_decision(), market, book_synchronized=True, book_stale=False,
    )["candidate"]
    market["book_update_id"] += 1
    second = engine.build_candidate(
        eligible_decision(), market, book_synchronized=True, book_stale=False,
    )["candidate"]
    assert first["candidate_id"] != second["candidate_id"]


def test_candidate_ttl_defaults_to_thirty_seconds_and_is_bounded():
    default_engine = SignalToTradeEngine()
    assert default_engine.status()["candidate_ttl_ms"] == 30000
    engine = SignalToTradeEngine({"candidate_ttl_ms": 999999})
    assert engine.status()["candidate_ttl_ms"] == 30000
    assert engine.status()["exchange_order_submission"] is False
    assert engine.status()["paper_order_submission"] is False


def test_score_direction_mismatch_is_rejected():
    decision = eligible_decision()
    decision["score"] = -82.5
    result = SignalToTradeEngine().build_candidate(
        decision, eligible_market(), book_synchronized=True, book_stale=False,
    )
    assert result["status"] == "BLOCKED"
    assert "SIGNAL_SCORE_DIRECTION_MISMATCH" in result["blockers"]


def test_boolean_reference_price_is_rejected():
    market = eligible_market()
    market["last_price"] = True
    result = SignalToTradeEngine().build_candidate(
        eligible_decision(), market, book_synchronized=True, book_stale=False,
    )
    assert result["status"] == "BLOCKED"
    assert "INVALID_REFERENCE_PRICE" in result["blockers"]


def test_non_binance_candidate_is_blocked_by_phase6_demo_only_scope():
    result = SignalToTradeEngine().build_candidate(
        eligible_decision(), eligible_market(),
        exchange="bybit", book_synchronized=True, book_stale=False,
    )
    assert result["status"] == "BLOCKED"
    assert "BINANCE_FUTURES_DEMO_ONLY" in result["blockers"]
