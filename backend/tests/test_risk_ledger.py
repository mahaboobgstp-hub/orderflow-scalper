from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pytest

from app.execution.risk_ledger import ReservationRejected, RiskLedgerError, RiskLimits, SQLiteRiskLedger


NOW = int(datetime(2026, 11, 30, 12, tzinfo=timezone.utc).timestamp() * 1000)


@pytest.fixture
def ledger(tmp_path):
    item = SQLiteRiskLedger(tmp_path / "risk.sqlite3")
    item.set_kill_switch(False, "TEST_SETUP", now_ms=NOW)
    return item


def reserve(ledger, key="k1", symbol="BTCUSDT", **kwargs):
    quantity = kwargs.pop("quantity", 0.01)
    requested_notional = kwargs.pop("notional", 1000)
    requested_risk = kwargs.pop("risk_cash", 50)
    side = kwargs.pop("side", "BUY")
    entry_price = kwargs.pop("entry_price", requested_notional / quantity)
    fee_rate = kwargs.pop("fee_rate", 0.0)
    stop_loss_price = kwargs.pop(
        "stop_loss_price",
        entry_price - requested_risk / quantity if str(side).upper() == "BUY" else entry_price + requested_risk / quantity,
    )
    client_order_id = kwargs.pop("client_order_id", f"client-{key}")
    params = dict(
        idempotency_key=key,
        client_order_id=client_order_id,
        symbol=symbol,
        side=side,
        quantity=quantity,
        entry_price=entry_price,
        stop_loss_price=stop_loss_price,
        fee_rate=fee_rate,
        leverage=1,
        equity=10000,
        limits=RiskLimits(),
        now_ms=NOW,
    )
    params.update(kwargs)
    return ledger.reserve_entry(**params)


def open_position(ledger, key="open-protection"):
    reserve(ledger, key=key)
    ledger.mark_submitted(key, f"exchange-{key}", now_ms=NOW + 1)
    ledger.record_fill(key, fill_id=f"fill-{key}", quantity=0.01, notional=1000, order_id=f"exchange-{key}", now_ms=NOW + 2)


def test_kill_switch_is_safe_default_and_blocks_reservation(tmp_path):
    ledger = SQLiteRiskLedger(tmp_path / "risk.sqlite3")
    with pytest.raises(ReservationRejected, match="KILL_SWITCH"):
        reserve(ledger)
    ledger.set_kill_switch(False, "OPERATOR_CONFIRMED", now_ms=NOW)
    assert reserve(ledger)["status"] == "RESERVED"


def test_reservation_idempotency_does_not_duplicate_exposure(ledger):
    first = reserve(ledger, key="same")
    second = reserve(ledger, key="same")
    assert first["idempotency_key"] == second["idempotency_key"]
    assert ledger.status(NOW)["active_reservations"] == 1
    assert ledger.status(NOW)["reserved_notional"] == 1000


def test_idempotency_key_reuse_with_different_payload_is_rejected(ledger):
    reserve(ledger, key="same")
    with pytest.raises(ReservationRejected, match="IDEMPOTENCY"):
        reserve(ledger, key="same", symbol="ETHUSDT", notional=500)


def test_unknown_submission_retains_reservation_and_cannot_be_released(ledger):
    reserve(ledger)
    ledger.mark_submitted("k1", "order-123", now_ms=NOW + 1)
    ledger.mark_unknown("k1", now_ms=NOW + 2)
    with pytest.raises(ReservationRejected, match="INVALID_CONFIRMED_RELEASE_STATE"):
        ledger.release_confirmed("k1", reason="timeout is not a confirmed cancellation", exchange_status="CANCELED", client_order_id="client-k1", reconciliation_id="recon-timeout", now_ms=NOW + 3)
    status = ledger.status(NOW + 3)
    assert status["active_reservations"] == 1
    assert status["reserved_notional"] == 1000
    assert ledger.kill_switch_status()["active"] is True



def test_pre_submission_release_requires_proven_unsubmitted_zero_fill_reservation(ledger):
    reserve(ledger, key="preflight-release")
    released = ledger.release_pre_submission(
        "preflight-release",
        reason="FINAL_QUOTE_PREFLIGHT_TIMEOUT",
        preflight_completed=True,
        submission_not_started=True,
        now_ms=NOW + 1,
    )
    assert released["status"] == "RELEASED"
    assert released["filled_quantity"] == 0
    assert ledger.status(NOW + 2)["active_reservations"] == 0


def test_pre_submission_release_is_refused_after_submission_boundary(ledger):
    reserve(ledger, key="submission-started")
    ledger.mark_submission_started("submission-started", now_ms=NOW + 1)
    with pytest.raises(ReservationRejected, match="PRE_SUBMISSION_RELEASE_STATE_NOT_PROVEN"):
        ledger.release_pre_submission(
            "submission-started",
            reason="timeout",
            preflight_completed=True,
            submission_not_started=True,
            now_ms=NOW + 2,
        )
    assert ledger.get_reservation("submission-started")["status"] == "RESERVED"
    assert ledger.get_reservation("submission-started")["submission_started"] == 1


def test_submission_boundary_is_atomic_and_cannot_be_started_twice(ledger):
    reserve(ledger, key="single-submit")
    first = ledger.mark_submission_started("single-submit", now_ms=NOW + 1)
    assert first["submission_started"] == 1
    with pytest.raises(ReservationRejected, match="INVALID_SUBMISSION_START_TRANSITION"):
        ledger.mark_submission_started("single-submit", now_ms=NOW + 2)


def test_confirmed_cancel_releases_capacity(ledger):
    reserve(ledger)
    ledger.mark_submitted("k1", "order-123", now_ms=NOW + 1)
    released = ledger.release_confirmed("k1", reason="exchange confirmed cancellation", exchange_status="CANCELED", client_order_id="client-k1", reconciliation_id="recon-cancel-k1", now_ms=NOW + 2)
    assert released["status"] == "RELEASED"
    assert ledger.status(NOW + 3)["active_reservations"] == 0


def test_fill_and_close_are_durable_and_daily_pnl_is_recorded(ledger):
    reserve(ledger)
    ledger.mark_submitted("k1", "order-123", now_ms=NOW + 1)
    ledger.confirm_fill("k1", quantity=0.01, notional=1000, now_ms=NOW + 2)
    closed = ledger.record_close("k1", net_pnl=-25, now_ms=NOW + 3)
    assert closed["status"] == "CLOSED"
    assert ledger.status(NOW + 4)["daily_net_pnl"] == -25
    reopened = SQLiteRiskLedger(ledger.db_path)
    assert reopened.get_reservation("k1")["status"] == "CLOSED"
    assert reopened.status(NOW + 4)["daily_realized_loss"] == 25


def test_daily_loss_budget_includes_new_trade_risk(ledger):
    reserve(ledger)
    ledger.mark_submitted("k1", "order-123", now_ms=NOW + 1)
    ledger.confirm_fill("k1", quantity=0.01, notional=1000, now_ms=NOW + 2)
    ledger.record_close("k1", net_pnl=-180, now_ms=NOW + 3)
    with pytest.raises(ReservationRejected, match="DAILY_LOSS_RISK_BUDGET"):
        reserve(ledger, key="k2", symbol="ETHUSDT", risk_cash=30, now_ms=NOW + 4)


def test_daily_trade_count_limit(ledger):
    limits = RiskLimits(max_trades_per_day=1)
    reserve(ledger, limits=limits)
    with pytest.raises(ReservationRejected, match="DAILY_TRADE_LIMIT"):
        reserve(ledger, key="k2", symbol="ETHUSDT", limits=limits, now_ms=NOW + 1)


def test_consecutive_loss_limit_blocks_new_entries(ledger):
    limits = RiskLimits(max_consecutive_losses=3)
    for idx, symbol in enumerate(("BTCUSDT", "ETHUSDT", "SOLUSDT")):
        key = f"loss-{idx}"
        reserve(ledger, key=key, symbol=symbol, risk_cash=1, limits=limits, now_ms=NOW + idx)
        ledger.mark_submitted(key, f"order-{idx}", now_ms=NOW + idx + 10)
        ledger.confirm_fill(key, quantity=0.01, notional=1000, now_ms=NOW + idx + 20)
        ledger.record_close(key, net_pnl=-1, now_ms=NOW + idx + 30)
    assert ledger.kill_switch_status()["active"] is True
    with pytest.raises(ReservationRejected, match="KILL_SWITCH"):
        reserve(ledger, key="next", symbol="ADAUSDT", risk_cash=1, limits=limits, now_ms=NOW + 100)


def test_atomic_reservation_under_concurrent_requests(tmp_path):
    ledger = SQLiteRiskLedger(tmp_path / "race.sqlite3")
    ledger.set_kill_switch(False, "TEST_SETUP", now_ms=NOW)
    limits = RiskLimits(max_total_exposure_pct=30, max_position_notional_pct=10, max_open_positions=3)
    def attempt(i):
        try:
            reserve(ledger, key=f"race-{i}", symbol=f"COIN{i}USDT", notional=1000, risk_cash=50, limits=limits, now_ms=NOW + i)
            return "approved"
        except ReservationRejected:
            return "blocked"
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(attempt, range(8)))
    assert results.count("approved") == 3
    assert results.count("blocked") == 5
    assert ledger.status(NOW + 20)["active_reservations"] == 3
    assert ledger.status(NOW + 20)["reserved_notional"] == 3000


def test_kill_switch_persists_across_ledger_reopen(tmp_path):
    path = tmp_path / "risk.sqlite3"
    ledger = SQLiteRiskLedger(path)
    ledger.set_kill_switch(False, "INITIALIZED", now_ms=NOW)
    ledger.set_kill_switch(True, "EMERGENCY_TEST", now_ms=NOW + 1)
    reopened = SQLiteRiskLedger(path)
    assert reopened.kill_switch_status()["active"] is True
    assert reopened.kill_switch_status()["reason"] == "EMERGENCY_TEST"
    with pytest.raises(ReservationRejected):
        reserve(reopened, key="blocked-after-restart", now_ms=NOW + 2)


@pytest.mark.parametrize("field,value", [
    ("quantity", float("nan")),
    ("notional", float("inf")),
    ("risk_cash", -1),
    ("equity", 0),
    ("leverage", 0),
])
def test_invalid_numeric_reservation_inputs_fail_closed(ledger, field, value):
    with pytest.raises(ReservationRejected):
        reserve(ledger, **{field: value})


def test_risk_limits_reject_invalid_configuration():
    with pytest.raises(ValueError):
        RiskLimits(max_daily_loss_pct=0)
    with pytest.raises(ValueError):
        RiskLimits(max_open_positions=0)



def test_partial_fill_keeps_full_reservation_until_cancel_then_tracks_position(ledger):
    reserve(ledger, key="partial")
    ledger.mark_submitted("partial", "order-partial", now_ms=NOW + 1)
    partial = ledger.record_fill("partial", fill_id="fill-1", quantity=0.004, notional=400, now_ms=NOW + 2)
    assert partial["status"] == "PARTIAL"
    assert partial["filled_quantity"] == pytest.approx(0.004)
    assert ledger.status(NOW + 2)["reserved_notional"] == 1000
    cancelled = ledger.release_confirmed("partial", reason="exchange confirms remaining quantity cancelled", exchange_status="CANCELED", client_order_id="client-partial", reconciliation_id="recon-partial-cancel", now_ms=NOW + 3)
    assert cancelled["status"] == "OPEN"
    assert cancelled["quantity"] == pytest.approx(0.004)
    assert ledger.status(NOW + 4)["reserved_notional"] == 400
    assert ledger.status(NOW + 4)["reserved_stop_risk"] == 20


def test_overfill_is_recorded_and_triggers_persistent_halt(ledger):
    reserve(ledger, key="partial")
    ledger.mark_submitted("partial", "order-overfill", now_ms=NOW + 1)
    result = ledger.record_fill("partial", fill_id="fill-over", quantity=0.011, notional=1100, now_ms=NOW + 2)
    assert result["status"] == "OPEN"
    assert result["quantity"] == pytest.approx(0.011)
    assert result["risk_breach"] == ["OVERFILL_EXCEEDS_RESERVED_QUANTITY", "PER_TRADE_RISK_LIMIT_BREACHED_AFTER_FILL"]
    assert ledger.kill_switch_status()["active"] is True
    assert ledger.status(NOW + 3)["reserved_notional"] == 1100


def test_fill_event_idempotency_after_full_fill_and_conflict_rejection(ledger):
    reserve(ledger, key="filled")
    ledger.mark_submitted("filled", "order-filled", now_ms=NOW + 1)
    first = ledger.record_fill("filled", fill_id="fill-once", quantity=0.01, notional=1000, now_ms=NOW + 2)
    duplicate = ledger.record_fill("filled", fill_id="fill-once", quantity=0.01, notional=1000, now_ms=NOW + 3)
    assert first["status"] == duplicate["status"] == "OPEN"
    with pytest.raises(ReservationRejected, match="FILL_ID_REUSED"):
        ledger.record_fill("filled", fill_id="fill-once", quantity=0.005, notional=500, now_ms=NOW + 4)


def test_partial_fill_can_be_marked_unknown_without_releasing_remaining_risk(ledger):
    reserve(ledger, key="partial-unknown")
    ledger.mark_submitted("partial-unknown", "order-pu", now_ms=NOW + 1)
    ledger.record_fill("partial-unknown", fill_id="fill-pu", quantity=0.002, notional=200, now_ms=NOW + 2)
    ledger.mark_unknown("partial-unknown", now_ms=NOW + 3)
    assert ledger.get_reservation("partial-unknown")["status"] == "UNKNOWN"
    assert ledger.status(NOW + 4)["reserved_notional"] == 1000
    assert ledger.kill_switch_status()["active"] is True


def test_shared_in_memory_ledger_persists_between_connections():
    ledger = SQLiteRiskLedger(":memory:")
    ledger.set_kill_switch(False, "MEMORY_TEST", now_ms=NOW)
    reserve(ledger, key="memory")
    assert ledger.get_reservation("memory")["status"] == "RESERVED"
    assert ledger.status(NOW)["active_reservations"] == 1


def test_boolean_values_are_not_accepted_as_numeric_risk_inputs(ledger):
    with pytest.raises(ReservationRejected, match="numeric and finite"):
        reserve(ledger, quantity=True)
    with pytest.raises(ValueError):
        RiskLimits(max_leverage=True)


def test_zero_stop_risk_and_non_numeric_limits_are_rejected(ledger):
    with pytest.raises(ReservationRejected, match="protective side"):
        reserve(ledger, risk_cash=0)
    with pytest.raises(ValueError):
        RiskLimits(max_total_exposure_pct="25")


def test_status_warns_when_persistent_volume_is_not_verified(ledger):
    status = ledger.status(NOW)
    assert "persistent host-mounted volume" in status["storage_warning"]


def test_reconciliation_of_unknown_no_fill_releases_reservation(ledger):
    reserve(ledger, key="uncertain")
    ledger.mark_submitted("uncertain", "order-uncertain", now_ms=NOW + 1)
    ledger.mark_unknown("uncertain", now_ms=NOW + 2)
    resolved = ledger.resolve_unknown("uncertain", reconciliation_id="recon-cancel-1", exchange_status="CANCELED", client_order_id="client-uncertain", order_id="order-uncertain", filled_quantity=0, filled_notional=0, now_ms=NOW + 3)
    assert resolved["status"] == "RELEASED"
    assert ledger.status(NOW + 4)["active_reservations"] == 0


def test_reconciliation_of_unknown_partial_fill_keeps_only_filled_position(ledger):
    reserve(ledger, key="uncertain-partial")
    ledger.mark_submitted("uncertain-partial", "order-uncertain-partial", now_ms=NOW + 1)
    ledger.record_fill("uncertain-partial", fill_id="known-fill", quantity=0.003, notional=300, now_ms=NOW + 2)
    ledger.mark_unknown("uncertain-partial", now_ms=NOW + 3)
    resolved = ledger.resolve_unknown("uncertain-partial", reconciliation_id="recon-cancel-partial", exchange_status="CANCELED", client_order_id="client-uncertain-partial", order_id="order-uncertain-partial", filled_quantity=0.003, filled_notional=300, now_ms=NOW + 4)
    assert resolved["status"] == "OPEN"
    assert resolved["quantity"] == pytest.approx(0.003)
    assert ledger.status(NOW + 5)["reserved_notional"] == 300
    assert ledger.status(NOW + 5)["reserved_stop_risk"] == 15


def test_unknown_order_reconciliation_is_idempotent_and_rejects_key_conflict(ledger):
    reserve(ledger, key="recon-idempotent")
    ledger.mark_submitted("recon-idempotent", "order-recon", now_ms=NOW + 1)
    ledger.mark_unknown("recon-idempotent", now_ms=NOW + 2)
    args = dict(reconciliation_id="recon-key", exchange_status="REJECTED", client_order_id="client-recon-idempotent", order_id="order-recon", filled_quantity=0, filled_notional=0, now_ms=NOW + 3)
    first = ledger.resolve_unknown("recon-idempotent", **args)
    second = ledger.resolve_unknown("recon-idempotent", **args)
    assert first["status"] == second["status"] == "RELEASED"
    with pytest.raises(ReservationRejected, match="RECONCILIATION_ID_REUSED"):
        ledger.resolve_unknown("recon-idempotent", **{**args, "exchange_status":"EXPIRED"})


def test_unknown_order_reconciliation_requires_terminal_and_matching_order_id(ledger):
    reserve(ledger, key="recon-invalid")
    ledger.mark_submitted("recon-invalid", "order-valid", now_ms=NOW + 1)
    ledger.mark_unknown("recon-invalid", now_ms=NOW + 2)
    with pytest.raises(ReservationRejected, match="TERMINAL_EXCHANGE_STATUS"):
        ledger.resolve_unknown("recon-invalid", reconciliation_id="recon-bad-status", exchange_status="NEW", client_order_id="client-recon-invalid", order_id="order-valid", filled_quantity=0, filled_notional=0, now_ms=NOW + 3)
    with pytest.raises(ReservationRejected, match="ORDER_ID_MISMATCH"):
        ledger.resolve_unknown("recon-invalid", reconciliation_id="recon-bad-id", exchange_status="CANCELED", client_order_id="client-recon-invalid", order_id="wrong-order", filled_quantity=0, filled_notional=0, now_ms=NOW + 4)


def test_notional_and_stop_risk_are_derived_from_price_inputs(ledger):
    result = reserve(ledger, key="price-derived", quantity=0.01, entry_price=100000, stop_loss_price=95100, fee_rate=0.0001)
    assert result["notional"] == pytest.approx(1000)
    assert result["risk_cash"] == pytest.approx(49.1951)


def test_wrong_side_stop_is_rejected_for_long_and_short(ledger):
    with pytest.raises(ReservationRejected, match="protective side"):
        reserve(ledger, key="bad-long-stop", entry_price=100000, stop_loss_price=101000)
    with pytest.raises(ReservationRejected, match="protective side"):
        reserve(ledger, key="bad-short-stop", side="SELL", entry_price=100000, stop_loss_price=99000)


def test_caller_cannot_override_calculated_notional_or_risk(ledger):
    with pytest.raises(TypeError):
        ledger.reserve_entry(idempotency_key="untrusted", symbol="BTCUSDT", side="BUY", quantity=0.01, notional=1, risk_cash=1, leverage=1, equity=10000)


def test_fill_through_stop_is_recorded_and_halts_new_risk(ledger):
    reserve(ledger, key="stop-cross")
    ledger.mark_submitted("stop-cross", "order-stop-cross", now_ms=NOW + 1)
    result = ledger.record_fill("stop-cross", fill_id="fill-stop-cross", quantity=0.01, notional=900, now_ms=NOW + 2)
    assert result["status"] == "OPEN"
    assert "FILL_CROSSED_PROTECTIVE_STOP" in result["risk_breach"]
    assert ledger.kill_switch_status()["active"] is True
    with pytest.raises(ReservationRejected, match="KILL_SWITCH"):
        reserve(ledger, key="blocked-after-stop-cross", symbol="ETHUSDT", now_ms=NOW + 3)


def test_reconciliation_records_overfill_and_triggers_kill_switch(ledger):
    reserve(ledger, key="recon-overfill")
    ledger.mark_submitted("recon-overfill", "order-recon-overfill", now_ms=NOW + 1)
    ledger.mark_unknown("recon-overfill", now_ms=NOW + 2)
    result = ledger.resolve_unknown("recon-overfill", reconciliation_id="recon-overfill-id", exchange_status="FILLED", client_order_id="client-recon-overfill", order_id="order-recon-overfill", filled_quantity=0.011, filled_notional=1100, now_ms=NOW + 3)
    assert result["status"] == "OPEN"
    assert result["quantity"] == pytest.approx(0.011)
    assert result["risk_breach"] == ["RECONCILED_OVERFILL_EXCEEDS_RESERVED_QUANTITY", "RECONCILED_PER_TRADE_RISK_LIMIT_BREACHED"]
    assert ledger.kill_switch_status()["active"] is True
    replay = ledger.resolve_unknown("recon-overfill", reconciliation_id="recon-overfill-id", exchange_status="FILLED", client_order_id="client-recon-overfill", order_id="order-recon-overfill", filled_quantity=0.011, filled_notional=1100, now_ms=NOW + 4)
    assert replay["risk_breach"] == result["risk_breach"]


def test_partial_fill_slippage_updates_reserved_totals_and_halts_if_risk_breached(ledger):
    reserve(ledger, key="slippage")
    ledger.mark_submitted("slippage", "order-slippage", now_ms=NOW + 1)
    result = ledger.record_fill("slippage", fill_id="fill-slip", quantity=0.004, notional=440, now_ms=NOW + 2)
    assert result["status"] == "PARTIAL"
    assert "PER_TRADE_RISK_LIMIT_BREACHED_AFTER_FILL" in result["risk_breach"]
    summary = ledger.status(NOW + 3)
    assert summary["reserved_notional"] == pytest.approx(1040)
    assert summary["reserved_stop_risk"] == pytest.approx(90)
    assert summary["kill_switch"]["active"] is True


def test_daily_realized_loss_limit_activates_persistent_halt(ledger):
    reserve(ledger, key="daily-loss")
    ledger.mark_submitted("daily-loss", "order-daily-loss", now_ms=NOW + 1)
    ledger.confirm_fill("daily-loss", quantity=0.01, notional=1000, now_ms=NOW + 2)
    closed = ledger.record_close("daily-loss", net_pnl=-200, now_ms=NOW + 3)
    assert closed["risk_halt"] is True
    assert "DAILY_REALIZED_LOSS_LIMIT_REACHED" in closed["risk_halt_reasons"]
    assert ledger.kill_switch_status()["active"] is True
    with pytest.raises(ReservationRejected, match="KILL_SWITCH"):
        reserve(ledger, key="daily-loss-next", symbol="ETHUSDT", now_ms=NOW + 4)


def test_daily_loss_plus_open_risk_triggers_halt(ledger):
    reserve(ledger, key="open-risk")
    ledger.mark_submitted("open-risk", "order-open-risk", now_ms=NOW + 1)
    ledger.confirm_fill("open-risk", quantity=0.01, notional=1000, now_ms=NOW + 2)
    reserve(ledger, key="loss-trade", symbol="ETHUSDT", risk_cash=10, now_ms=NOW + 3)
    ledger.mark_submitted("loss-trade", "order-loss-trade", now_ms=NOW + 4)
    ledger.confirm_fill("loss-trade", quantity=0.01, notional=1000, now_ms=NOW + 5)
    closed = ledger.record_close("loss-trade", net_pnl=-190, now_ms=NOW + 6)
    assert closed["risk_halt"] is True
    assert "DAILY_LOSS_PLUS_OPEN_RISK_LIMIT_REACHED" in closed["risk_halt_reasons"]
    assert ledger.kill_switch_status()["active"] is True


def test_status_exposes_breach_records_for_operator_review(ledger):
    reserve(ledger, key="breach-status")
    ledger.mark_submitted("breach-status", "order-breach-status", now_ms=NOW + 1)
    ledger.record_fill("breach-status", fill_id="fill-breach-status", quantity=0.011, notional=1100, now_ms=NOW + 2)
    status = ledger.status(NOW + 3)
    assert status["risk_breaches"]
    assert status["risk_breaches"][0]["idempotency_key"] == "breach-status"


def test_unknown_exchange_outcome_halts_all_new_reservations(ledger):
    reserve(ledger, key="unknown-halt")
    ledger.mark_submitted("unknown-halt", "order-unknown-halt", now_ms=NOW + 1)
    ledger.mark_unknown("unknown-halt", now_ms=NOW + 2)
    assert ledger.kill_switch_status()["reason"] == "UNKNOWN_EXCHANGE_ORDER:unknown-halt"
    with pytest.raises(ReservationRejected, match="KILL_SWITCH"):
        reserve(ledger, key="blocked-while-unknown", symbol="ETHUSDT", now_ms=NOW + 3)


def test_client_order_id_is_required_unique_and_persisted(ledger):
    result = reserve(ledger, key="client-id")
    assert result["client_order_id"] == "client-client-id"
    with pytest.raises(ReservationRejected, match="valid 1-36"):
        reserve(ledger, key="bad-client-id", client_order_id="not valid with spaces")
    with pytest.raises(ReservationRejected, match="valid 1-36"):
        reserve(ledger, key="bad-client-id-2", client_order_id="")


def test_unknown_order_can_reconcile_by_persisted_client_id_without_exchange_id(ledger):
    reserve(ledger, key="client-reconcile")
    ledger.mark_unknown("client-reconcile", now_ms=NOW + 1)
    result = ledger.resolve_unknown("client-reconcile", reconciliation_id="client-recon-event", exchange_status="REJECTED", client_order_id="client-client-reconcile", filled_quantity=0, filled_notional=0, now_ms=NOW + 2)
    assert result["status"] == "RELEASED"
    assert result["exchange_order_id"] is None
    assert ledger.status(NOW + 3)["active_reservations"] == 0


def test_reconcile_by_client_id_preserves_known_exchange_order_id(ledger):
    reserve(ledger, key="preserve-order-id")
    ledger.mark_submitted("preserve-order-id", "known-exchange-id", now_ms=NOW + 1)
    ledger.mark_unknown("preserve-order-id", now_ms=NOW + 2)
    result = ledger.resolve_unknown("preserve-order-id", reconciliation_id="preserve-id-recon", exchange_status="CANCELED", client_order_id="client-preserve-order-id", filled_quantity=0, filled_notional=0, now_ms=NOW + 3)
    assert result["status"] == "RELEASED"
    assert result["exchange_order_id"] == "known-exchange-id"


def test_client_order_id_cannot_be_reused_for_different_reservations(ledger):
    reserve(ledger, key="client-unique", client_order_id="one-client-id")
    with pytest.raises(ReservationRejected, match="CLIENT_ORDER_ID_ALREADY_USED"):
        reserve(ledger, key="different-key", client_order_id="one-client-id", symbol="ETHUSDT")


def test_protective_orders_must_both_be_confirmed_to_mark_position_protected(ledger):
    open_position(ledger, key="protected")
    stop = ledger.register_protection("protected", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="stop-protected", now_ms=NOW + 3)
    take = ledger.register_protection("protected", role="TAKE_PROFIT", side="SELL", trigger_price=105000, client_order_id="tp-protected", now_ms=NOW + 3)
    assert stop["status"] == take["status"] == "PLANNED"
    ledger.mark_protection_submitted("protected:STOP_LOSS", "stop-order", now_ms=NOW + 4)
    ledger.mark_protection_submitted("protected:TAKE_PROFIT", "tp-order", now_ms=NOW + 4)
    ledger.confirm_protection("protected:STOP_LOSS", exchange_order_id="stop-order", exchange_status="NEW", verified_values={"symbol":"BTCUSDT","side":"SELL","type":"STOP_MARKET","trigger_price":95}, position_quantity=1, now_ms=NOW + 5)
    ledger.confirm_protection("protected:TAKE_PROFIT", exchange_order_id="tp-order", exchange_status="NEW", verified_values={"symbol":"BTCUSDT","side":"SELL","type":"TAKE_PROFIT_MARKET","trigger_price":105}, position_quantity=1, now_ms=NOW + 5)
    coverage = ledger.protection_status("protected")
    assert coverage["protected"] is True
    assert coverage["missing_roles"] == []
    status = ledger.status(NOW + 6)
    assert status["protection_coverage"][0]["protected"] is True
    assert status["unprotected_open_positions"] == []


def test_open_position_cannot_be_closed_until_protective_orders_are_canceled(ledger):
    open_position(ledger, key="close-protected")
    ledger.register_protection("close-protected", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="stop-close-protected", now_ms=NOW + 3)
    ledger.register_protection("close-protected", role="TAKE_PROFIT", side="SELL", trigger_price=105000, client_order_id="tp-close-protected", now_ms=NOW + 3)
    ledger.mark_protection_submitted("close-protected:STOP_LOSS", "stop-close-order", now_ms=NOW + 4)
    ledger.mark_protection_submitted("close-protected:TAKE_PROFIT", "tp-close-order", now_ms=NOW + 4)
    ledger.confirm_protection("close-protected:STOP_LOSS", exchange_order_id="stop-close-order", exchange_status="NEW", verified_values={"symbol":"BTCUSDT","side":"SELL","type":"STOP_MARKET","trigger_price":95000}, position_quantity=0.01, now_ms=NOW + 5)
    ledger.confirm_protection("close-protected:TAKE_PROFIT", exchange_order_id="tp-close-order", exchange_status="NEW", verified_values={"symbol":"BTCUSDT","side":"SELL","type":"TAKE_PROFIT_MARKET","trigger_price":105000}, position_quantity=0.01, now_ms=NOW + 5)
    with pytest.raises(ReservationRejected, match="PROTECTIVE_ORDERS_NOT_CANCELED"):
        ledger.record_close("close-protected", net_pnl=0, now_ms=NOW + 6)
    ledger.cancel_protection_confirmed("close-protected:STOP_LOSS", exchange_status="CANCELED", now_ms=NOW + 7)
    ledger.cancel_protection_confirmed("close-protected:TAKE_PROFIT", exchange_status="CANCELED", now_ms=NOW + 8)
    closed = ledger.record_close("close-protected", net_pnl=0, now_ms=NOW + 9)
    assert closed["status"] == "CLOSED"
    assert ledger.kill_switch_status()["active"] is True


def test_protection_registration_rejects_wrong_side_and_wrong_stop_price(ledger):
    open_position(ledger, key="invalid-protection")
    with pytest.raises(ReservationRejected, match="SIDE_MUST_CLOSE"):
        ledger.register_protection("invalid-protection", role="STOP_LOSS", side="BUY", trigger_price=95000, client_order_id="bad-protection-side")
    with pytest.raises(ReservationRejected, match="MATCH_RESERVED"):
        ledger.register_protection("invalid-protection", role="STOP_LOSS", side="SELL", trigger_price=94000, client_order_id="bad-protection-price")
    with pytest.raises(ReservationRejected, match="DIRECTION_INVALID"):
        ledger.register_protection("invalid-protection", role="TAKE_PROFIT", side="SELL", trigger_price=99000, client_order_id="bad-protection-tp")
    assert ledger.kill_switch_status()["active"] is True


def test_unprotected_open_position_is_reported_by_status(ledger):
    open_position(ledger, key="unprotected-status")
    status = ledger.status(NOW + 3)
    assert status["unprotected_open_positions"] == [{"idempotency_key":"unprotected-status","symbol":"BTCUSDT","missing_or_unconfirmed_roles":["STOP_LOSS","TAKE_PROFIT"]}]


def test_unknown_protective_order_triggers_global_halt(ledger):
    open_position(ledger, key="protection-unknown")
    ledger.register_protection("protection-unknown", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="unknown-stop")
    ledger.mark_protection_submitted("protection-unknown:STOP_LOSS", "unknown-stop-id")
    unknown = ledger.mark_protection_unknown("protection-unknown:STOP_LOSS")
    assert unknown["status"] == "UNKNOWN"
    assert ledger.kill_switch_status()["active"] is True
    assert "UNKNOWN_PROTECTIVE_ORDER" in ledger.kill_switch_status()["reason"]


def test_unknown_protection_can_be_reconciled_by_client_id(ledger):
    open_position(ledger, key="protect-reconcile")
    ledger.register_protection("protect-reconcile", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="reconcile-stop")
    ledger.mark_protection_unknown("protect-reconcile:STOP_LOSS", now_ms=NOW + 3)
    result=ledger.reconcile_protection("protect-reconcile:STOP_LOSS", reconciliation_id="protect-recon-event", client_order_id="reconcile-stop", exchange_status="NEW", now_ms=NOW + 4)
    assert result["status"]=="CONFIRMED"
    assert result["exchange_order_id"] is None
    replay=ledger.reconcile_protection("protect-reconcile:STOP_LOSS", reconciliation_id="protect-recon-event", client_order_id="reconcile-stop", exchange_status="NEW", now_ms=NOW + 5)
    assert replay["status"]=="CONFIRMED"
    assert ledger.kill_switch_status()["active"] is True


def test_protection_reconciliation_cancel_or_trigger_halts_open_position(ledger):
    open_position(ledger, key="protect-cancel")
    ledger.register_protection("protect-cancel", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="reconcile-cancel-stop")
    canceled=ledger.reconcile_protection("protect-cancel:STOP_LOSS", reconciliation_id="protect-cancel-event", client_order_id="reconcile-cancel-stop", exchange_status="CANCELED", exchange_order_id="cancelled-stop-id", now_ms=NOW + 3)
    assert canceled["status"]=="CANCELED"
    assert ledger.kill_switch_status()["active"] is True


def test_protection_filled_status_requires_position_reconciliation(ledger):
    open_position(ledger, key="protect-triggered")
    ledger.register_protection("protect-triggered", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="triggered-stop")
    triggered=ledger.reconcile_protection("protect-triggered:STOP_LOSS", reconciliation_id="protect-triggered-event", client_order_id="triggered-stop", exchange_status="FILLED", exchange_order_id="triggered-stop-id", now_ms=NOW + 3)
    assert triggered["status"]=="TRIGGERED"
    assert ledger.kill_switch_status()["active"] is True
    assert ledger.protection_status("protect-triggered")["protected"] is False
    closed=ledger.record_close("protect-triggered", net_pnl=-50, now_ms=NOW + 4)
    assert closed["status"]=="CLOSED"


def test_protective_client_id_conflict_triggers_persistent_halt(ledger):
    open_position(ledger, key="protection-id-conflict")
    ledger.register_protection("protection-id-conflict", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="shared-protection-id")
    with pytest.raises(ReservationRejected, match="PROTECTIVE_CLIENT_ORDER_ID_ALREADY_USED"):
        ledger.register_protection("protection-id-conflict", role="TAKE_PROFIT", side="SELL", trigger_price=105000, client_order_id="shared-protection-id")
    assert ledger.kill_switch_status()["active"] is True


def test_existing_incompatible_schema_fails_closed_without_data_loss(tmp_path):
    import sqlite3
    path=tmp_path / "legacy-risk.sqlite3"
    with sqlite3.connect(path) as conn:
        conn.executescript("""
            CREATE TABLE risk_reservations (
                idempotency_key TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                quantity REAL NOT NULL,
                notional REAL NOT NULL,
                risk_cash REAL NOT NULL,
                leverage REAL NOT NULL,
                status TEXT NOT NULL,
                exchange_order_id TEXT UNIQUE,
                created_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
            );
            CREATE TABLE risk_closed_trades (
                idempotency_key TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                net_pnl REAL NOT NULL,
                closed_ms INTEGER NOT NULL
            );
            CREATE TABLE risk_control_state (
                singleton_id INTEGER PRIMARY KEY,
                kill_switch_active INTEGER NOT NULL,
                kill_switch_reason TEXT,
                updated_ms INTEGER NOT NULL
            );
            INSERT INTO risk_reservations VALUES ('legacy-key','BTCUSDT','BUY',0.01,1000,50,1,'RESERVED',NULL,1,1);
            INSERT INTO risk_control_state VALUES (1,0,NULL,1);
        """)
    with pytest.raises(RiskLedgerError, match="schema is incompatible"):
        SQLiteRiskLedger(str(path))
    with sqlite3.connect(path) as conn:
        preserved=conn.execute("SELECT idempotency_key,status FROM risk_reservations").fetchone()
        halt=conn.execute("SELECT kill_switch_active,kill_switch_reason FROM risk_control_state").fetchone()
    assert preserved == ("legacy-key","RESERVED")
    assert halt == (1,"SCHEMA_MIGRATION_REQUIRED")


def test_rejected_protection_is_recorded_as_failed_not_canceled(ledger):
    open_position(ledger, key="protect-rejected")
    ledger.register_protection("protect-rejected", role="STOP_LOSS", side="SELL", trigger_price=95000, client_order_id="rejected-stop")
    failed=ledger.reconcile_protection("protect-rejected:STOP_LOSS", reconciliation_id="protect-rejected-event", client_order_id="rejected-stop", exchange_status="REJECTED", now_ms=NOW + 3)
    assert failed["status"]=="FAILED"
    assert failed["failure_reason"]=="EXCHANGE_REJECTED"
    assert ledger.kill_switch_status()["active"] is True
    with pytest.raises(ReservationRejected, match="CANCELED or EXPIRED"):
        ledger.cancel_protection_confirmed("protect-rejected:STOP_LOSS", exchange_status="REJECTED", now_ms=NOW + 4)


def test_fresh_schema_version_includes_protection_tables(tmp_path):
    import sqlite3
    path=tmp_path / "versioned-risk.sqlite3"
    SQLiteRiskLedger(str(path))
    with sqlite3.connect(path) as conn:
        version=conn.execute("PRAGMA user_version").fetchone()[0]
        tables={row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert version == 7
    assert "risk_protective_orders" in tables
    assert "risk_protection_reconciliation_events" in tables



def test_release_requires_terminal_exchange_status_and_matching_client_id(ledger):
    reserve(ledger, key="release-proof")
    ledger.mark_submitted("release-proof", "exchange-release-proof", now_ms=NOW + 1)
    with pytest.raises(ReservationRejected, match="CONFIRMED_RELEASE_REQUIRES"):
        ledger.release_confirmed(
            "release-proof", reason="operator says canceled", exchange_status="NEW",
            client_order_id="client-release-proof", reconciliation_id="release-proof-new",
            now_ms=NOW + 2,
        )
    with pytest.raises(ReservationRejected, match="CLIENT_ORDER_ID_MISMATCH"):
        ledger.release_confirmed(
            "release-proof", reason="exchange canceled", exchange_status="CANCELED",
            client_order_id="wrong-client-id", reconciliation_id="release-proof-wrong",
            now_ms=NOW + 3,
        )
    assert ledger.get_reservation("release-proof")["status"] == "SUBMITTED"
    assert ledger.status(NOW + 4)["active_reservations"] == 1


def test_confirmed_release_reconciliation_is_idempotent(ledger):
    reserve(ledger, key="release-idempotent")
    ledger.mark_submitted("release-idempotent", "exchange-release-idempotent", now_ms=NOW + 1)
    first = ledger.release_confirmed(
        "release-idempotent", reason="exchange confirmed cancellation",
        exchange_status="CANCELED", client_order_id="client-release-idempotent",
        reconciliation_id="release-idempotent-event", now_ms=NOW + 2,
    )
    assert first["status"] == "RELEASED"
    # Replaying the same authoritative event is safe even after the reservation is released.
    replay = ledger.release_confirmed(
        "release-idempotent", reason="exchange confirmed cancellation",
        exchange_status="CANCELED", client_order_id="client-release-idempotent",
        reconciliation_id="release-idempotent-event", now_ms=NOW + 3,
    )
    assert replay["status"] == "RELEASED"

def test_restart_recovery_halts_and_preserves_unresolved_reservations(tmp_path):
    ledger_path = tmp_path / "restart-recovery.sqlite3"
    ledger = SQLiteRiskLedger(str(ledger_path))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="restart-reserved",
        client_order_id="client-restart-reserved",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95000,
        fee_rate=0,
        leverage=1,
        equity=10000,
        limits=RiskLimits(),
        now_ms=1,
    )

    restarted = SQLiteRiskLedger(str(ledger_path))
    recovery = restarted.recover_after_restart(now_ms=2)

    assert recovery["recovered"] is True
    assert recovery["requires_reconciliation"] is True
    assert recovery["kill_switch_active"] is True
    assert recovery["kill_switch_reason"] == "STARTUP_RECONCILIATION_REQUIRED"
    assert recovery["automatic_release_performed"] is False
    assert recovery["automatic_kill_switch_reset"] is False
    assert recovery["active_reservations"][0]["idempotency_key"] == "restart-reserved"
    assert restarted.get_reservation("restart-reserved")["status"] == "RESERVED"
    assert restarted.kill_switch_status()["active"] is True


def test_restart_recovery_requires_exchange_recheck_even_for_previously_protected_position(tmp_path):
    ledger_path = tmp_path / "restart-protected.sqlite3"
    ledger = SQLiteRiskLedger(str(ledger_path))
    ledger.set_kill_switch(False, "TEST_SETUP")
    ledger.reserve_entry(
        idempotency_key="restart-open",
        client_order_id="client-restart-open",
        symbol="BTCUSDT",
        side="BUY",
        quantity=0.01,
        entry_price=100000,
        stop_loss_price=95000,
        fee_rate=0,
        leverage=1,
        equity=10000,
        limits=RiskLimits(),
        now_ms=1,
    )
    ledger.mark_submitted("restart-open", "exchange-entry", now_ms=2)
    ledger.record_fill(
        "restart-open",
        fill_id="restart-fill",
        quantity=0.01,
        notional=1000,
        order_id="exchange-entry",
        now_ms=3,
    )
    ledger.register_protection(
        "restart-open",
        role="STOP_LOSS",
        side="SELL",
        trigger_price=95000,
        client_order_id="client-restart-stop",
        now_ms=4,
    )
    ledger.mark_protection_submitted("restart-open:STOP_LOSS", "exchange-stop", now_ms=5)
    ledger.confirm_protection(
        "restart-open:STOP_LOSS",
        exchange_order_id="exchange-stop",
        exchange_status="NEW",
        verified_values={"symbol":"BTCUSDT","side":"SELL","type":"STOP_MARKET","trigger_price":95000},
        position_quantity=0.01,
        now_ms=6,
    )
    ledger.register_protection(
        "restart-open",
        role="TAKE_PROFIT",
        side="SELL",
        trigger_price=105000,
        client_order_id="client-restart-tp",
        now_ms=7,
    )
    ledger.mark_protection_submitted("restart-open:TAKE_PROFIT", "exchange-tp", now_ms=8)
    ledger.confirm_protection(
        "restart-open:TAKE_PROFIT",
        exchange_order_id="exchange-tp",
        exchange_status="NEW",
        verified_values={"symbol":"BTCUSDT","side":"SELL","type":"TAKE_PROFIT_MARKET","trigger_price":105000},
        position_quantity=0.01,
        now_ms=9,
    )
    assert ledger.protection_status("restart-open")["protected"] is True

    restarted = SQLiteRiskLedger(str(ledger_path))
    recovery = restarted.recover_after_restart(now_ms=10)

    assert recovery["requires_reconciliation"] is True
    assert recovery["kill_switch_active"] is True
    assert {item["role"] for item in recovery["protective_orders"]} == {"STOP_LOSS", "TAKE_PROFIT"}
    assert restarted.get_reservation("restart-open")["status"] == "OPEN"
    assert restarted.protection_status("restart-open")["protected"] is True
    assert restarted.kill_switch_status()["active"] is True




def test_multi_symbol_limit_allows_ten_distinct_positions_and_blocks_eleventh(ledger):
    limits = RiskLimits(max_open_positions=10, max_total_exposure_pct=25.0)
    symbols = [
        "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT",
        "DOGEUSDT", "LINKUSDT", "AVAXUSDT", "BNBUSDT", "DOTUSDT",
    ]
    for index, symbol in enumerate(symbols):
        reserve(
            ledger, key=f"multi-{index}", symbol=symbol,
            quantity=0.01, notional=100, risk_cash=1,
            limits=limits, now_ms=NOW + index,
        )
    with pytest.raises(ReservationRejected, match="MAX_OPEN_POSITIONS_REACHED"):
        reserve(
            ledger, key="multi-eleventh", symbol="LTCUSDT",
            quantity=0.01, notional=100, risk_cash=1,
            limits=limits, now_ms=NOW + 20,
        )


def test_same_symbol_cooldown_persists_after_position_is_closed(ledger):
    limits = RiskLimits(same_symbol_cooldown_seconds=120)
    reserve(ledger, key="cooldown-first", symbol="BTCUSDT", limits=limits, now_ms=NOW)
    ledger.mark_submitted("cooldown-first", "exchange-cooldown-first", now_ms=NOW + 1)
    ledger.record_fill(
        "cooldown-first", fill_id="fill-cooldown-first",
        quantity=0.01, notional=1000, order_id="exchange-cooldown-first",
        now_ms=NOW + 2,
    )
    ledger.record_close("cooldown-first", net_pnl=1.0, now_ms=NOW + 300_000)
    # Cooldown starts at the confirmed close, not at the original entry.
    with pytest.raises(ReservationRejected, match="SAME_SYMBOL_ENTRY_COOLDOWN_ACTIVE"):
        reserve(
            ledger, key="cooldown-too-soon", symbol="BTCUSDT",
            limits=limits, now_ms=NOW + 360_000,
        )
    allowed = reserve(
        ledger, key="cooldown-expired", symbol="BTCUSDT",
        limits=limits, now_ms=NOW + 420_000,
    )
    assert allowed["status"] == "RESERVED"


def test_live_execution_mode_is_persisted_and_survives_restart(tmp_path):
    path = tmp_path / "live-risk.sqlite3"
    live_ledger = SQLiteRiskLedger(path)
    live_ledger.set_kill_switch(False, "TEST_SETUP", now_ms=NOW)
    created = reserve(live_ledger, key="live-mode", execution_mode="AUTONOMOUS_LIVE")
    assert created["execution_mode"] == "AUTONOMOUS_LIVE"
    live_ledger.mark_submitted("live-mode", "live-exchange-order", now_ms=NOW + 1)
    live_ledger.record_fill(
        "live-mode", fill_id="live-fill-1", quantity=0.01,
        notional=1000, order_id="live-exchange-order", now_ms=NOW + 2,
    )
    live_ledger.close()

    reopened = SQLiteRiskLedger(path)
    recovered = reopened.get_reservation("live-mode")
    assert recovered["execution_mode"] == "AUTONOMOUS_LIVE"
    assert recovered["status"] == "OPEN"
    assert recovered["filled_quantity"] == pytest.approx(0.01)
