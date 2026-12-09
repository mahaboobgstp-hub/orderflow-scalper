import pytest

from app.execution.risk_ledger import ReservationRejected, RiskLimits
from datetime import datetime, timezone

from app.execution.risk_ledger import SQLiteRiskLedger

NOW = int(datetime(2026, 11, 30, 12, tzinfo=timezone.utc).timestamp() * 1000)


def reserve(ledger, key, symbol, **kwargs):
    notional = kwargs.pop("notional", 1000)
    quantity = kwargs.pop("quantity", 0.01)
    side = kwargs.pop("side", "BUY")
    risk_cash = kwargs.pop("risk_cash", 25)
    entry_price = kwargs.pop("entry_price", notional / quantity)
    stop_loss_price = kwargs.pop(
        "stop_loss_price",
        entry_price - risk_cash / quantity if side == "BUY" else entry_price + risk_cash / quantity,
    )
    return ledger.reserve_entry(
        idempotency_key=key,
        client_order_id=f"client-{key}",
        symbol=symbol,
        side=side,
        quantity=quantity,
        entry_price=entry_price,
        stop_loss_price=stop_loss_price,
        leverage=1,
        equity=10000,
        fee_rate=0,
        limits=kwargs.pop("limits", RiskLimits(max_position_notional_pct=50)),
        now_ms=kwargs.pop("now_ms", NOW),
        execution_mode=kwargs.pop("execution_mode", "AUTONOMOUS_DEMO"),
    )


@pytest.fixture
def ledger(tmp_path):
    item = SQLiteRiskLedger(tmp_path / "manual-multi-entry.sqlite3")
    item.set_kill_switch(False, "TEST_SETUP", now_ms=NOW)
    return item


def _open_manual(ledger, key="manual-open", side="BUY", notional=1000, limits=None):
    result = reserve(
        ledger,
        key=key,
        symbol="BTCUSDT",
        side=side,
        notional=notional,
        risk_cash=25,
        execution_mode="MANUAL_DEMO",
        limits=limits or RiskLimits(max_position_notional_pct=50),
    )
    ledger.mark_submitted(key, f"exchange-{key}", now_ms=NOW + 1)
    ledger.record_fill(
        key,
        fill_id=f"fill-{key}",
        quantity=result["quantity"],
        notional=notional,
        now_ms=NOW + 2,
    )
    return result


def test_manual_unknown_order_does_not_activate_or_change_autonomous_kill_switch(ledger):
    ledger.set_kill_switch(True, "AUTONOMOUS_RECONCILIATION_INCOMPLETE", now_ms=NOW)
    row = reserve(
        ledger, key="manual-unknown-isolated", symbol="SOLUSDT",
        side="BUY", notional=1000, execution_mode="MANUAL_DEMO",
    )
    ledger.mark_submitted(row["idempotency_key"], "manual-exchange-unknown", now_ms=NOW + 1)
    ledger.mark_unknown(row["idempotency_key"], now_ms=NOW + 2)
    state = ledger.kill_switch_status()
    assert state["active"] is True
    assert state["reason"] == "AUTONOMOUS_RECONCILIATION_INCOMPLETE"


def test_manual_unknown_protective_order_does_not_change_autonomous_kill_switch(ledger):
    ledger.set_kill_switch(True, "AUTONOMOUS_RECONCILIATION_INCOMPLETE", now_ms=NOW)
    position = _open_manual(ledger, "manual-protection-unknown")
    ledger.register_protection(
        "manual-protection-unknown",
        role="STOP_LOSS",
        side="SELL",
        trigger_price=position["stop_loss_price"],
        client_order_id="manual_protection_stop",
        now_ms=NOW + 3,
    )
    ledger.mark_protection_submitted(
        "manual-protection-unknown:STOP_LOSS", "manual-algo-1", now_ms=NOW + 4,
    )
    ledger.mark_protection_unknown(
        "manual-protection-unknown:STOP_LOSS", now_ms=NOW + 5,
    )
    state = ledger.kill_switch_status()
    assert state["active"] is True
    assert state["reason"] == "AUTONOMOUS_RECONCILIATION_INCOMPLETE"


def test_manual_only_restart_recovery_does_not_activate_autonomous_halt(ledger):
    _open_manual(ledger, "manual-restart-only")
    snapshot = ledger.recover_after_restart(now_ms=NOW + 10)
    assert snapshot["requires_reconciliation"] is True
    assert snapshot["kill_switch_active"] is False
    assert ledger.kill_switch_status()["active"] is False


def test_manual_demo_allows_additional_confirmed_same_direction_entry(ledger):
    _open_manual(ledger, "manual-first")
    second = reserve(
        ledger,
        key="manual-second",
        symbol="BTCUSDT",
        side="BUY",
        notional=1000,
        risk_cash=25,
        execution_mode="MANUAL_DEMO",
        limits=RiskLimits(max_position_notional_pct=50),
        now_ms=NOW + 10,
    )
    assert second["status"] == "RESERVED"
    assert second["execution_mode"] == "MANUAL_DEMO"


def test_manual_demo_rejects_opposite_direction_entry(ledger):
    _open_manual(ledger, "manual-long")
    with pytest.raises(ReservationRejected, match="SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT"):
        reserve(
            ledger,
            key="manual-short",
            symbol="BTCUSDT",
            side="SELL",
            notional=500,
            risk_cash=25,
            execution_mode="MANUAL_DEMO",
            limits=RiskLimits(max_position_notional_pct=50),
            now_ms=NOW + 10,
        )


@pytest.mark.parametrize("state", ["RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL"])
def test_manual_demo_rejects_add_on_while_same_symbol_order_is_unresolved(ledger, state):
    first = reserve(
        ledger,
        key=f"manual-{state.lower()}",
        symbol="BTCUSDT",
        side="BUY",
        notional=1000,
        risk_cash=25,
        execution_mode="MANUAL_DEMO",
        limits=RiskLimits(max_position_notional_pct=50),
    )
    if state in {"SUBMITTED", "UNKNOWN", "PARTIAL"}:
        ledger.mark_submitted(first["idempotency_key"], f"exchange-{state}", now_ms=NOW + 1)
    if state == "UNKNOWN":
        ledger.mark_unknown(first["idempotency_key"], now_ms=NOW + 2)
        # Isolate the reservation-state assertion from the ledger-wide halt behavior.
        ledger.set_kill_switch(False, "TEST_CONTINUES_TO_ASSERT_SYMBOL_LOCK", now_ms=NOW + 3)
    if state == "PARTIAL":
        ledger.record_fill(
            first["idempotency_key"],
            fill_id="partial-fill",
            quantity=0.004,
            notional=400,
            now_ms=NOW + 2,
        )
    with pytest.raises(ReservationRejected, match="SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT"):
        reserve(
            ledger,
            key=f"manual-add-{state.lower()}",
            symbol="BTCUSDT",
            side="BUY",
            notional=500,
            risk_cash=25,
            execution_mode="MANUAL_DEMO",
            limits=RiskLimits(max_position_notional_pct=50),
            now_ms=NOW + 10,
        )


def test_manual_demo_add_on_obeys_aggregate_symbol_notional_cap(ledger):
    limits = RiskLimits(max_position_notional_pct=25)
    _open_manual(ledger, "manual-cap-first", notional=2000, limits=limits)
    with pytest.raises(ReservationRejected, match="AGGREGATE_POSITION_NOTIONAL_LIMIT_EXCEEDED"):
        reserve(
            ledger,
            key="manual-cap-second",
            symbol="BTCUSDT",
            side="BUY",
            notional=1000,
            risk_cash=25,
            execution_mode="MANUAL_DEMO",
            limits=limits,
            now_ms=NOW + 10,
        )


def test_manual_group_close_is_atomic_and_idempotent(ledger):
    limits = RiskLimits(
        max_total_exposure_pct=50,
        max_position_notional_pct=50,
        max_total_open_risk_pct=5,
        max_risk_per_trade_pct=1,
    )
    _open_manual(ledger, "manual-group-close-a", notional=1000, limits=limits)
    _open_manual(ledger, "manual-group-close-b", notional=2000, limits=limits)
    result = ledger.record_close_manual_group(
        "BTCUSDT", "BUY",
        close_client_order_id="manual_group_close_1",
        close_order_id="exchange_close_1",
        net_pnl=30,
        now_ms=NOW + 20,
    )
    assert result["status"] == "CLOSED"
    assert result["idempotent_replay"] is False
    assert len(result["closed_reservations"]) == 2
    assert {row["status"] for row in result["closed_reservations"]} == {"CLOSED"}
    assert sum(item["net_pnl"] for item in result["allocations"]) == pytest.approx(30)

    replay = ledger.record_close_manual_group(
        "BTCUSDT", "BUY",
        close_client_order_id="manual_group_close_1",
        close_order_id="exchange_close_1",
        net_pnl=30,
        now_ms=NOW + 20,
    )
    assert replay["idempotent_replay"] is True
    assert len(replay["closed_reservations"]) == 2


def test_manual_demo_add_on_obeys_aggregate_symbol_risk_cap(ledger):
    limits = RiskLimits(
        max_position_notional_pct=50,
        max_total_open_risk_pct=0.4,
        max_risk_per_trade_pct=0.3,
    )
    _open_manual(ledger, "manual-risk-first", notional=1000, limits=limits)
    with pytest.raises(ReservationRejected, match="AGGREGATE_POSITION_RISK_LIMIT_EXCEEDED"):
        reserve(
            ledger,
            key="manual-risk-second",
            symbol="BTCUSDT",
            side="BUY",
            notional=1000,
            risk_cash=25,
            execution_mode="MANUAL_DEMO",
            limits=limits,
            now_ms=NOW + 10,
        )


def test_manual_demo_does_not_allow_adding_to_autonomous_position(ledger):
    first = reserve(ledger, key="autonomous-btc", symbol="BTCUSDT", side="BUY")
    ledger.mark_submitted(first["idempotency_key"], "exchange-autonomous", now_ms=NOW + 1)
    ledger.record_fill(first["idempotency_key"], fill_id="fill-autonomous", quantity=0.01, notional=1000, now_ms=NOW + 2)
    with pytest.raises(ReservationRejected, match="SAME_SYMBOL_POSITION_DIRECTION_OR_STATE_CONFLICT"):
        reserve(
            ledger,
            key="manual-after-autonomous",
            symbol="BTCUSDT",
            side="BUY",
            notional=500,
            risk_cash=25,
            execution_mode="MANUAL_DEMO",
            limits=RiskLimits(max_position_notional_pct=50),
            now_ms=NOW + 10,
        )
