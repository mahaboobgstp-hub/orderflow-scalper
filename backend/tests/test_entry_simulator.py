import pytest

from app.services.entry_simulator import EntrySimulator


def candidate(side="BUY"):
    return {
        "candidate_id": "s62_test_candidate",
        "symbol": "BTCUSDT",
        "side": side,
        "status": "ELIGIBLE_DEMO_CANDIDATE",
        "mode": "BINANCE_FUTURES_DEMO_CANDIDATE",
        "execution_authorized": False,
        "expires_at_ms": 6000,
    }


def quote():
    return {
        "bid_price": 99.95,
        "ask_price": 100.05,
        "event_time_ms": 1000,
        "synchronized": True,
        "stale": False,
        "integrity_error": False,
    }


def test_buy_fill_applies_spread_slippage_fee_and_exchange_rounding():
    result = EntrySimulator().simulate(
        candidate("BUY"), quote(), quantity="1.239",
        filters={"quantity_step":"0.01","min_quantity":"0.01","min_notional":"10","price_tick":"0.01"},
        now_ms=1000,
    )
    assert result["status"] == "SIMULATED_FILL"
    fill = result["fill"]
    assert fill["quantity_filled"] == 1.23
    assert fill["reference_price"] == 100
    assert fill["touch_price"] == 100.05
    assert fill["fill_price"] == 100.08
    assert fill["notional"] == pytest.approx(123.0984)
    assert fill["spread_cost"] == pytest.approx(0.0615)
    assert fill["slippage_cost"] == pytest.approx(0.0369)
    assert fill["fee"] == pytest.approx(0.04923936)
    assert fill["status"] == "SIMULATED_FILL"
    assert fill["exchange_order_submission"] is False
    assert fill["paper_order_submission"] is False
    assert fill["live_execution_enabled"] is False


def test_sell_fill_applies_adverse_slippage_and_floors_to_tick():
    result = EntrySimulator().simulate(
        candidate("SELL"), quote(), quantity=1,
        filters={"quantity_step":"0.001","min_quantity":"0.001","price_tick":"0.01"},
        now_ms=1000,
    )
    assert result["status"] == "SIMULATED_FILL"
    assert result["fill"]["touch_price"] == 99.95
    assert result["fill"]["fill_price"] == 99.93
    assert result["fill"]["slippage_cost"] == pytest.approx(0.02)


@pytest.mark.parametrize("candidate_patch,quote_patch,quantity,expected", [
    ({"status":"BLOCKED"}, {}, 1, "CANDIDATE_NOT_ELIGIBLE"),
    ({"execution_authorized":True}, {}, 1, "CANDIDATE_EXECUTION_BOUNDARY_INVALID"),
    ({"expires_at_ms":1000}, {}, 1, "CANDIDATE_EXPIRED_OR_INVALID"),
    ({}, {"synchronized":False}, 1, "QUOTE_NOT_SYNCHRONIZED_FRESH_AND_VALID"),
    ({}, {"stale":True}, 1, "QUOTE_NOT_SYNCHRONIZED_FRESH_AND_VALID"),
    ({}, {"event_time_ms":-1000}, 1, "QUOTE_TOO_OLD_OR_FUTURE_DATED"),
    ({}, {"bid_price":101,"ask_price":100}, 1, "INVALID_BID_ASK"),
    ({}, {"bid_price":99,"ask_price":101}, 1, "SPREAD_EXCEEDS_SIMULATION_LIMIT"),
    ({}, {}, float("nan"), "INVALID_QUANTITY"),
])
def test_invalid_candidate_or_quote_is_rejected(candidate_patch,quote_patch,quantity,expected):
    c = candidate()
    c.update(candidate_patch)
    q = quote()
    q.update(quote_patch)
    result = EntrySimulator().simulate(c,q,quantity=quantity,now_ms=1000)
    assert result["status"] == "REJECTED"
    assert result["fill"] is None
    assert expected in result["blockers"]


def test_quantity_below_exchange_minimum_after_rounding_is_rejected():
    result = EntrySimulator().simulate(
        candidate(),quote(),quantity="0.009",
        filters={"quantity_step":"0.01","min_quantity":"0.01"},
        now_ms=1000,
    )
    assert result["status"] == "REJECTED"
    assert "QUANTITY_BELOW_EXCHANGE_MINIMUM_AFTER_ROUNDING" in result["blockers"]


def test_notional_below_exchange_minimum_is_rejected():
    result = EntrySimulator().simulate(
        candidate(),quote(),quantity="0.1",
        filters={"quantity_step":"0.01","min_notional":"100"},
        now_ms=1000,
    )
    assert result["status"] == "REJECTED"
    assert "NOTIONAL_BELOW_EXCHANGE_MINIMUM" in result["blockers"]


def test_simulation_id_is_deterministic_for_same_fill_evidence():
    engine = EntrySimulator()
    first = engine.simulate(candidate(),quote(),quantity=1,now_ms=1000)["fill"]
    second = engine.simulate(candidate(),quote(),quantity=1,now_ms=1001)["fill"]
    assert first["simulation_id"] == second["simulation_id"]


def test_entry_fill_simulator_is_separate_and_has_no_execution_capability():
    status = EntrySimulator().status()
    assert status["stage"] == "6.3"
    assert status["mode"] == "PAPER_ONLY"
    assert status["exchange_order_submission"] is False
    assert status["paper_order_submission"] is False
    assert status["live_execution_enabled"] is False
