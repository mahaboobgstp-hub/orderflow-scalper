import pytest

from app.services.protective_exit import ProtectiveExitEngine


def entry(side="BUY"):
    return {
        "simulation_id": "s63_test_fill",
        "symbol": "BTCUSDT",
        "side": side,
        "status": "SIMULATED_FILL",
        "mode": "BINANCE_FUTURES_DEMO_ONLY",
        "quantity_filled": 2,
        "fill_price": 100,
        "fee": 0.08,
        "exchange_order_submission": False,
        "paper_order_submission": False,
    }


def quote(bid, ask, event=1000):
    return {
        "bid_price": bid,
        "ask_price": ask,
        "event_time_ms": event,
        "synchronized": True,
        "stale": False,
        "integrity_error": False,
    }


def make_plan(side="BUY"):
    result = ProtectiveExitEngine().plan(entry(side), price_tick="0.01")
    assert result["status"] == "PROTECTION_PLANNED"
    return result["plan"]


def test_long_protective_plan_places_stop_below_and_take_profit_above_entry():
    result = ProtectiveExitEngine().plan(entry("BUY"), stop_loss_pct=1, take_profit_pct=1.5, price_tick="0.01")
    plan = result["plan"]
    assert result["status"] == "PROTECTION_PLANNED"
    assert plan["position_side"] == "LONG"
    assert plan["stop_loss_price"] == 99
    assert plan["take_profit_price"] == 101.5
    assert plan["entry_fee"] == 0.08
    assert plan["price_tick"] == 0.01


def test_short_protective_plan_places_stop_above_and_take_profit_below_entry():
    result = ProtectiveExitEngine().plan(entry("SELL"), stop_loss_pct=1, take_profit_pct=1.5, price_tick="0.01")
    plan = result["plan"]
    assert plan["position_side"] == "SHORT"
    assert plan["stop_loss_price"] == 101
    assert plan["take_profit_price"] == 98.5


@pytest.mark.parametrize("side,patch,expected", [
    ("BUY", {"status":"REJECTED"}, "ENTRY_SIMULATION_NOT_VALID"),
    ("BUY", {"exchange_order_submission":True}, "ENTRY_SIMULATION_EXECUTION_BOUNDARY_INVALID"),
    ("BUY", {"fill_price":float("nan")}, "INVALID_ENTRY_FILL"),
    ("BUY", {"quantity_filled":0}, "INVALID_ENTRY_FILL"),
])
def test_invalid_entry_simulation_cannot_create_protection(side,patch,expected):
    data = entry(side)
    data.update(patch)
    result = ProtectiveExitEngine().plan(data)
    assert result["status"] == "REJECTED"
    assert expected in result["blockers"]


def test_long_stop_loss_trigger_uses_gap_price_and_adverse_exit_slippage():
    plan = make_plan("BUY")
    result = ProtectiveExitEngine().evaluate(plan, quote(98.5,98.6), now_ms=1000)
    assert result["status"] == "EXIT_TRIGGERED"
    exit_data = result["exit"]
    assert exit_data["reason"] == "STOP_LOSS"
    assert exit_data["exit_side"] == "SELL"
    assert exit_data["trigger_price"] == 99
    assert exit_data["observed_touch_price"] == 98.5
    assert exit_data["simulated_exit_price"] == 98.48
    assert exit_data["gross_pnl"] == pytest.approx(-3.04)
    assert exit_data["entry_fee"] == 0.08
    assert exit_data["net_pnl"] < exit_data["gross_pnl"]
    assert exit_data["exchange_order_submission"] is False


def test_long_take_profit_trigger_is_simulated_without_order():
    result = ProtectiveExitEngine().evaluate(make_plan("BUY"), quote(102,102.1), now_ms=1000)
    assert result["status"] == "EXIT_TRIGGERED"
    assert result["exit"]["reason"] == "TAKE_PROFIT"
    assert result["exit"]["exit_side"] == "SELL"
    assert result["exit"]["simulated_exit_price"] < 102
    assert result["paper_order_submission"] is False


def test_short_stop_loss_trigger_uses_adverse_buy_exit():
    result = ProtectiveExitEngine().evaluate(make_plan("SELL"), quote(101.4,101.5), now_ms=1000)
    assert result["status"] == "EXIT_TRIGGERED"
    assert result["exit"]["reason"] == "STOP_LOSS"
    assert result["exit"]["exit_side"] == "BUY"
    assert result["exit"]["simulated_exit_price"] > 101.5
    assert result["exit"]["net_pnl"] < 0


def test_short_take_profit_trigger_is_simulated():
    result = ProtectiveExitEngine().evaluate(make_plan("SELL"), quote(98.4,98.5), now_ms=1000)
    assert result["status"] == "EXIT_TRIGGERED"
    assert result["exit"]["reason"] == "TAKE_PROFIT"
    assert result["exit"]["exit_side"] == "BUY"


def test_no_trigger_returns_protected_watching_state():
    result = ProtectiveExitEngine().evaluate(make_plan("BUY"), quote(100,100.1), now_ms=1000)
    assert result["status"] == "PROTECTED_POSITION_WATCHING"
    assert result["triggered"] is False
    assert result["exit"] is None


@pytest.mark.parametrize("quote_patch,expected", [
    ({"synchronized":False}, "EXIT_QUOTE_NOT_SYNCHRONIZED_FRESH_AND_VALID"),
    ({"stale":True}, "EXIT_QUOTE_NOT_SYNCHRONIZED_FRESH_AND_VALID"),
    ({"event_time_ms":-1000}, "EXIT_QUOTE_TOO_OLD_OR_FUTURE_DATED"),
    ({"bid_price":102,"ask_price":101}, "INVALID_EXIT_MARKET_OR_PLAN"),
])
def test_invalid_exit_quotes_fail_closed(quote_patch,expected):
    q = quote(100,100.1)
    q.update(quote_patch)
    result = ProtectiveExitEngine().evaluate(make_plan("BUY"),q,now_ms=1000)
    assert result["status"] == "REJECTED"
    assert expected in result["blockers"]


def test_missing_protection_plan_is_rejected():
    result = ProtectiveExitEngine().evaluate({},quote(100,100.1),now_ms=1000)
    assert result["status"] == "REJECTED"
    assert "PROTECTIVE_PLAN_NOT_VALID" in result["blockers"]


def test_status_remains_binance_demo_only():
    status = ProtectiveExitEngine().status()
    assert status["stage"] == "6.4"
    assert status["exchange_order_submission"] is False
    assert status["paper_order_submission"] is False
    assert status["live_execution_enabled"] is False
