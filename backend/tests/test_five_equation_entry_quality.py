from app.execution.five_equation_entry_quality import FiveEquationEntryQualityGate


def make_history(gate, *, adverse_at_ms=None):
    trades = []
    for i in range(61):
        ts = 10_000 + i * 100
        trades.append({"timestamp_ms": ts, "quantity": 0.1, "aggressor": "SELL", "trade_id": i})
        mid = 100.0 + i * 0.0002
        if adverse_at_ms is not None and ts >= adverse_at_ms:
            mid = 100.0 + ((adverse_at_ms - 10_000) / 1000.0) * 0.0002 - 0.12
        bids = [[mid - 0.01, 10.0], [mid - 0.02, 8.0], [mid - 0.03, 7.0],
                [mid - 0.04, 6.0], [mid - 0.05, 5.0]]
        asks = [[mid + 0.01, 10.0], [mid + 0.02, 8.0], [mid + 0.03, 7.0],
                [mid + 0.04, 6.0], [mid + 0.05, 5.0]]
        snapshot = {
            "symbol": "BTCUSDT", "book_ready": True,
            "feed": {"stale": False, "last_update_id": i + 1},
            "captured_at_ms": ts, "mid_price": mid, "spread_bps": 2.0,
            "depth": {"10": {"imbalance_pct": 12.0}},
            "book_levels": {"bids": bids, "asks": asks},
            "trade_flow_1s": {"aggressive_buy_qty": 10.0, "aggressive_sell_qty": 1.0},
            "recent_trades": [dict(x) for x in reversed(trades)],
        }
        gate.observe(snapshot)
    return 16_000


def test_gate_requires_two_consecutive_positive_market_observations():
    gate = FiveEquationEntryQualityGate()
    one = {
        "symbol": "BTCUSDT", "book_ready": True, "feed": {"stale": False, "last_update_id": 1},
        "captured_at_ms": 1000, "mid_price": 100, "spread_bps": 2,
        "depth": {"10": {"imbalance_pct": 10}},
        "book_levels": {"bids": [[99, 10]], "asks": [[101, 10]]},
        "trade_flow_1s": {"aggressive_buy_qty": 10, "aggressive_sell_qty": 1},
        "recent_trades": [{"trade_id": 1, "timestamp_ms": 1000, "quantity": 1, "aggressor": "BUY"}],
    }
    gate.observe(one)
    assert gate._consecutive("BTCUSDT", list(gate.history["BTCUSDT"]), "BUY", 1000)["passed"] is False
    one["feed"] = {"stale": False, "last_update_id": 2}
    one["captured_at_ms"] = 1100
    one["recent_trades"] = [{"trade_id": 2, "timestamp_ms": 1100, "quantity": 1, "aggressor": "BUY"}]
    gate.observe(one)
    assert gate._consecutive("BTCUSDT", list(gate.history["BTCUSDT"]), "BUY", 1100)["passed"] is True


def test_two_second_markov_horizon_is_explicit_and_returns_bounded_probability():
    gate = FiveEquationEntryQualityGate()
    now = make_history(gate)
    result = gate._markov(list(gate.history["BTCUSDT"]), "BUY", now)
    assert result["ready"] is True
    assert result["horizon_seconds"] == 2.0
    assert 0.0 <= result["adverse_probability"] <= 1.0


def test_followthrough_uses_prior_observations_without_waiting_for_future_ticks():
    gate = FiveEquationEntryQualityGate()
    now = make_history(gate)
    result = gate._followthrough(list(gate.history["BTCUSDT"]), "BUY", now)
    assert result["ready"] is True
    assert result["passed"] is True
    assert result["method"] == "CAUSAL_PRICE_TREND_PLUS_ORDER_FLOW_HEURISTIC"
    assert result["predicted_aligned_move_bps"]["3s"] > 0


def test_hazardous_entry_detector_rejects_confirmed_shock():
    gate = FiveEquationEntryQualityGate()
    now = make_history(gate, adverse_at_ms=15_000)
    result = gate._hazard("BTCUSDT", list(gate.history["BTCUSDT"]), "BUY", now)
    assert result["ready"] is True
    assert result["confirmed"] is True
    full_decision = gate.evaluate("BTCUSDT", "BUY", now_ms=now)
    assert full_decision["checks"]["hazardous_entry_veto"] is False


def test_all_entry_gates_pass_on_stable_favourable_market_history():
    gate = FiveEquationEntryQualityGate()
    now = make_history(gate)
    result = gate.evaluate("BTCUSDT", "BUY", now_ms=now)
    assert result["passed"] is True
    assert all(result["checks"].values())
    assert result["markov_two_second"]["horizon_seconds"] == 2.0
    assert result["initial_followthrough"]["predicted_aligned_move_bps"]["3s"] > 0


def test_feature_flag_can_restore_original_five_equation_entry_path():
    gate = FiveEquationEntryQualityGate(enabled=False)
    result = gate.evaluate("BTCUSDT", "BUY", now_ms=1000)
    assert result["passed"] is True
    assert result["reason"] == "ENTRY_QUALITY_GATES_DISABLED"

def test_unchanged_healthy_book_refreshes_feed_liveness_without_duplicate_transition_sample():
    gate = FiveEquationEntryQualityGate()
    snapshot = {
        "symbol": "BTCUSDT", "book_ready": True,
        "feed": {"stale": False, "last_update_id": 101},
        "captured_at_ms": 1000, "mid_price": 100, "spread_bps": 2,
        "depth": {"10": {"imbalance_pct": 10}},
        "book_levels": {"bids": [[99, 10]], "asks": [[101, 10]]},
        "trade_flow_1s": {"aggressive_buy_qty": 10, "aggressive_sell_qty": 1},
        "recent_trades": [{"trade_id": 7, "timestamp_ms": 1000,
                           "quantity": 1, "aggressor": "BUY"}],
    }
    assert gate.observe(snapshot) is True
    assert len(gate.history["BTCUSDT"]) == 1

    # No new depth sequence or trade ID: refresh liveness only.
    snapshot["captured_at_ms"] = 1400
    assert gate.observe(snapshot) is False
    assert gate.last_feed_seen_at_ms["BTCUSDT"] == 1400
    assert len(gate.history["BTCUSDT"]) == 1

    result = gate.evaluate("BTCUSDT", "BUY", now_ms=1500)
    assert result["reason"] != "ENTRY_OBSERVATION_STALE"

