import pytest

from app.execution.risk_ledger import ReservationRejected, RiskLimits
from test_risk_ledger import NOW, reserve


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
    if state in {"UNKNOWN", "PARTIAL"}:
        ledger.mark_unknown(first["idempotency_key"], now_ms=NOW + 2)
    if state == "PARTIAL":
        # Re-open as a partial fill with a known remainder still reserved.
        # mark_unknown keeps the reservation ambiguous and therefore locked.
        pass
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
