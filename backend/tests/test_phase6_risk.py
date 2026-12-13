import pytest

from app.execution.risk_ledger import ReservationRejected, RiskLimits
from app.services.phase6_risk import Phase6RiskEngine


def candidate():
    return {
        "candidate_id": "s62_risk_candidate",
        "symbol": "BTCUSDT",
        "side": "BUY",
        "exchange": "binance",
        "reference_price": 100.0,
        "expires_at_ms": 6000,
        "status": "ELIGIBLE_DEMO_CANDIDATE",
        "mode": "BINANCE_FUTURES_DEMO_CANDIDATE",
        "execution_authorized": False,
    }


class FakeLedger:
    def __init__(self, active=False, fail=False):
        self.active = active
        self.fail = fail
        self.calls = []

    def kill_switch_status(self):
        if self.fail:
            raise RuntimeError("database offline")
        return {"active": self.active}

    def reserve_entry(self, **kwargs):
        self.calls.append(kwargs)
        if self.fail:
            raise ReservationRejected("risk budget exceeded")
        return {"status":"RESERVED","idempotency_key":kwargs["idempotency_key"],"symbol":kwargs["symbol"]}


def test_risk_sizing_caps_by_risk_budget_and_position_notional():
    engine = Phase6RiskEngine()
    result = engine.calculate(candidate(),account_equity=10000,stop_loss_pct=1,leverage=3,
                              filters={"quantity_step":"0.01","min_quantity":"0.01","min_notional":"10"},
                              now_ms=1000)
    assert result["status"] == "SIZED"
    sizing = result["sizing"]
    assert sizing["quantity"] <= 25.0
    assert sizing["notional"] <= 2500
    assert sizing["worst_case_entry_price"] == pytest.approx(100.25)
    assert sizing["max_adverse_slippage_pct"] == pytest.approx(0.25)
    assert sizing["risk_cash"] <= sizing["risk_budget_cash"]
    assert sizing["stop_loss_price"] == 99
    assert result["exchange_order_submission"] is False


def test_manual_short_risk_sizing_uses_exact_exchange_rounded_stop_without_reconstruction():
    data = candidate()
    data.update({"side": "SELL", "reference_price": 0.8068})
    result = Phase6RiskEngine().calculate(
        data, account_equity=10000, stop_loss_pct=0.2602875563,
        stop_loss_price="0.8089", leverage=5,
        filters={"price_tick":"0.0001","quantity_step":"0.1","min_quantity":"0.1","min_notional":"5"},
        now_ms=1000,
    )
    assert result["status"] == "SIZED"
    assert result["sizing"]["stop_loss_price"] == pytest.approx(0.8089)


def test_manual_short_risk_sizing_rejects_stop_not_aligned_to_exchange_tick():
    data = candidate()
    data.update({"side": "SELL", "reference_price": 0.8068})
    result = Phase6RiskEngine().calculate(
        data, account_equity=10000, stop_loss_pct=0.25,
        stop_loss_price="0.80887", leverage=5,
        filters={"price_tick":"0.0001","quantity_step":"0.1","min_quantity":"0.1","min_notional":"5"},
        now_ms=1000,
    )
    assert result["status"] == "BLOCKED"
    assert "STOP_LOSS_PRICE_NOT_ALIGNED_TO_TICK" in result["blockers"]


def test_adverse_slippage_buffer_caps_quantity_below_exposure_ceiling():
    result = Phase6RiskEngine(limits=RiskLimits(max_position_notional_pct=10)).calculate(
        candidate(), account_equity=10000, stop_loss_pct=1,
        filters={"quantity_step":"0.001","min_quantity":"0.001","min_notional":"1"},
        now_ms=1000, max_adverse_slippage_pct=0.25,
    )
    assert result["status"] == "SIZED"
    sizing = result["sizing"]
    assert sizing["quantity"] * sizing["worst_case_entry_price"] <= sizing["max_position_notional_cash"] + 1e-8
    assert sizing["quantity"] * 100.20 <= sizing["max_position_notional_cash"] + 1e-8


@pytest.mark.parametrize("patch,expected", [
    ({"side":"HOLD"}, "INVALID_SIDE"),
    ({"expires_at_ms":1000}, "CANDIDATE_EXPIRED_OR_INVALID"),
    ({"exchange":"bybit"}, "BINANCE_FUTURES_DEMO_ONLY"),
    ({"execution_authorized":True}, "CANDIDATE_EXECUTION_BOUNDARY_INVALID"),
])
def test_invalid_candidate_is_blocked(patch,expected):
    data = candidate()
    data.update(patch)
    result = Phase6RiskEngine().calculate(data,account_equity=10000,now_ms=1000)
    assert result["status"] == "BLOCKED"
    assert expected in result["blockers"]


def test_leverage_and_account_equity_limits_fail_closed():
    engine = Phase6RiskEngine(limits=RiskLimits(max_leverage=3))
    result = engine.calculate(candidate(),account_equity=10000,leverage=5,now_ms=1000)
    assert result["status"] == "BLOCKED"
    assert "LEVERAGE_LIMIT_EXCEEDED" in result["blockers"]
    result = engine.calculate(candidate(),account_equity=0,now_ms=1000)
    assert "INVALID_ACCOUNT_EQUITY" in result["blockers"]


def test_exchange_minimums_are_checked_after_risk_sizing():
    result = Phase6RiskEngine().calculate(
        candidate(),account_equity=10000,requested_quantity=0.001,
        filters={"quantity_step":"0.01","min_quantity":"0.01","min_notional":"10"},now_ms=1000,
    )
    assert result["status"] == "BLOCKED"
    assert "RISK_SIZED_QUANTITY_BELOW_EXCHANGE_MINIMUM" in result["blockers"]


def test_reservation_is_atomic_and_deterministic_with_server_ledger():
    ledger = FakeLedger()
    engine = Phase6RiskEngine(ledger=ledger)
    sized = engine.calculate(candidate(),account_equity=10000,requested_quantity=1,now_ms=1000)
    first = engine.reserve(candidate(),sized,now_ms=1000)
    second = engine.reserve(candidate(),sized,now_ms=1001)
    assert first["status"] == "RESERVED"
    assert first["idempotency_key"] == second["idempotency_key"]
    assert first["client_order_id"] == second["client_order_id"]
    assert len(ledger.calls) == 2
    assert ledger.calls[0]["quantity"] == 1


def test_persistent_kill_switch_blocks_reservation():
    ledger = FakeLedger(active=True)
    engine = Phase6RiskEngine(ledger=ledger)
    sized = engine.calculate(candidate(),account_equity=10000,requested_quantity=1,now_ms=1000)
    result = engine.reserve(candidate(),sized,now_ms=1000)
    assert result["status"] == "BLOCKED"
    assert "PERSISTENT_RISK_KILL_SWITCH_ACTIVE" in result["blockers"]
    assert ledger.calls == []


def test_missing_or_unavailable_persistent_ledger_fails_closed():
    engine = Phase6RiskEngine()
    sized = engine.calculate(candidate(),account_equity=10000,requested_quantity=1,now_ms=1000)
    result = engine.reserve(candidate(),sized,now_ms=1000)
    assert "DURABLE_RISK_LEDGER_UNAVAILABLE" in result["blockers"]
    failing = Phase6RiskEngine(ledger=FakeLedger(fail=True))
    result = failing.reserve(candidate(),sized,now_ms=1000)
    assert result["status"] == "BLOCKED"
    assert "PERSISTENT_RISK_LEDGER_UNAVAILABLE" in result["blockers"]


def test_status_is_demo_only_and_execution_disabled():
    status = Phase6RiskEngine().status()
    assert status["stage"] == "6.6"
    assert status["mode"] == "BINANCE_FUTURES_DEMO_ONLY"
    assert status["exchange_order_submission"] is False
    assert status["paper_order_submission"] is False
    assert status["live_execution_enabled"] is False


def test_exchange_max_quantity_is_enforced_without_global_symbol_blind_cap():
    data = candidate()
    data["symbol"] = "LOWPRICEUSDT"
    data["reference_price"] = 0.01
    result = Phase6RiskEngine(limits=RiskLimits(max_risk_per_trade_pct=0.5, max_position_notional_pct=25)).calculate(
        data, account_equity=10000, stop_loss_pct=1, leverage=3,
        filters={"quantity_step":"1","min_quantity":"1","max_quantity":"100000","min_notional":"5","price_tick":"0.0001"},
        now_ms=1000,
    )
    assert result["status"] == "SIZED"
    assert result["sizing"]["quantity"] <= 100000
    assert result["sizing"]["notional"] >= 5


def test_exchange_max_quantity_filter_is_fail_closed_when_invalid():
    result = Phase6RiskEngine().calculate(
        candidate(), account_equity=10000,
        filters={"quantity_step":"0.01","min_quantity":"0.01","min_notional":"10","max_quantity":"0"},
        now_ms=1000,
    )
    assert result["status"] == "BLOCKED"
    assert "INVALID_EXCHANGE_FILTERS" in result["blockers"]



def test_notional_caps_default_to_100_and_10_percent_but_are_unchecked():
    limits = RiskLimits()
    assert limits.max_total_exposure_pct == 100.0
    assert limits.max_position_notional_pct == 10.0
    assert limits.enforce_total_exposure is False
    assert limits.enforce_single_position_notional is False


def test_manual_notional_controls_are_independently_optional():
    data = candidate()
    filters = {"quantity_step":"0.001","min_quantity":"0.001","min_notional":"1"}
    single_only = Phase6RiskEngine(limits=RiskLimits(
        max_position_notional_pct=10, max_total_exposure_pct=50,
        enforce_single_position_notional=True, enforce_total_exposure=False,
    )).calculate(data, account_equity=10000, requested_quantity=100, filters=filters, now_ms=1000)
    total_only = Phase6RiskEngine(limits=RiskLimits(
        max_position_notional_pct=10, max_total_exposure_pct=40,
        enforce_single_position_notional=False, enforce_total_exposure=True,
    )).calculate(data, account_equity=10000, requested_quantity=100, filters=filters, now_ms=1000)
    neither = Phase6RiskEngine(limits=RiskLimits(
        max_position_notional_pct=10, max_total_exposure_pct=40,
        enforce_single_position_notional=False, enforce_total_exposure=False,
    )).calculate(data, account_equity=10000, requested_quantity=100, filters=filters, now_ms=1000)
    assert single_only["status"] == total_only["status"] == neither["status"] == "SIZED"
    assert single_only["sizing"]["notional"] <= 1000
    assert total_only["sizing"]["notional"] <= 4000
    assert neither["sizing"]["notional"] > 1000
    assert neither["sizing"]["max_position_notional_cash"] is None
    assert neither["sizing"]["enforce_single_position_notional"] is False
    assert neither["sizing"]["enforce_total_exposure"] is False
