import time

import pytest

from app.execution.order_service import DemoOrderService
from app.execution.risk_ledger import SQLiteRiskLedger


class NetPositionClient:
    api_key = "demo-test-key"
    api_secret = "demo-test-secret"

    def __init__(self, amount):
        self.amount = amount

    async def get_position_risk(self, *, symbol=None):
        return [{"symbol": "BTCUSDT", "positionAmt": str(self.amount)}]

    async def get_all_open_orders(self):
        return []

    async def get_all_orders(self, **kwargs):
        return []

    async def get_order(self, **kwargs):
        raise AssertionError("OPEN reservations must not be re-resolved as entry orders")


def _initialize_test_ledger(ledger, now_ms):
    # SQLiteRiskLedger starts fail-closed by design. Initialize only this isolated
    # temporary test database before exercising reservation lifecycle behavior.
    ledger.set_kill_switch(False, reason="TEST_FIXTURE_INITIALIZED", now_ms=now_ms)


def _open_entry(service, ledger, key, client_id, quantity, now_ms):
    service.reserve_entry_risk(
        idempotency_key=key,
        client_order_id=client_id,
        symbol="BTCUSDT",
        side="BUY",
        quantity=quantity,
        entry_price=100000,
        stop_loss_price=99000,
        leverage=2,
        equity=20000,
        fee_rate=0,
        now_ms=now_ms,
    )
    service.mark_entry_submitted(key, f"entry-{key}", now_ms=now_ms + 1)
    service.record_entry_fill(
        key,
        fill_id=f"fill-{key}",
        quantity=quantity,
        notional=quantity * 100000,
        order_id=f"entry-{key}",
        now_ms=now_ms + 2,
    )
    assert ledger.get_reservation(key)["status"] == "OPEN"


@pytest.mark.asyncio
async def test_same_symbol_same_direction_entries_are_compared_as_aggregate_net_position(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "same-symbol-entries.sqlite3"))
    _initialize_test_ledger(ledger, now)
    service = DemoOrderService(client=NetPositionClient(0.03), risk_ledger=ledger)
    _open_entry(service, ledger, "entry-a", "client-a", 0.01, now)
    _open_entry(service, ledger, "entry-b", "client-b", 0.02, now + 10)

    result = await service.reconcile_persisted_state()

    reasons = [item.get("reason", "") for item in result["failures"] if isinstance(item, dict)]
    assert not any("AGGREGATE_SYMBOL_POSITION_DOES_NOT_MATCH" in reason for reason in reasons)
    assert not any("MULTIPLE_OPEN_RESERVATIONS_HAVE_CONFLICTING_DIRECTIONS" in reason for reason in reasons)
    # Protection is intentionally not fabricated by this test; the reservations
    # remain open and the reconciliation reports their missing protection plan.


@pytest.mark.asyncio
async def test_partial_net_exit_is_detected_without_closing_or_releasing_reservations(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "partial-net-exit.sqlite3"))
    _initialize_test_ledger(ledger, now)
    service = DemoOrderService(client=NetPositionClient(0.02), risk_ledger=ledger)
    _open_entry(service, ledger, "entry-a", "client-a", 0.01, now)
    _open_entry(service, ledger, "entry-b", "client-b", 0.02, now + 10)

    result = await service.reconcile_persisted_state()

    partial_failures = [
        item for item in result["failures"]
        if isinstance(item, dict) and "PARTIAL_EXIT_DETECTED" in item.get("reason", "")
    ]
    assert len(partial_failures) == 2
    assert ledger.get_reservation("entry-a")["status"] == "OPEN"
    assert ledger.get_reservation("entry-b")["status"] == "OPEN"


def test_duplicate_fill_event_is_idempotent_and_conflicting_replay_is_rejected(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "duplicate-fill.sqlite3"))
    _initialize_test_ledger(ledger, now)
    service = DemoOrderService(client=NetPositionClient(0.01), risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="entry-dup", client_order_id="client-dup",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=99000, leverage=2,
        equity=20000, fee_rate=0, now_ms=now,
    )
    service.mark_entry_submitted("entry-dup", "entry-entry-dup", now_ms=now + 1)

    first = ledger.record_fill(
        "entry-dup", fill_id="BINANCE:entry-entry-dup:trade-1",
        quantity=0.005, notional=500, order_id="entry-entry-dup", now_ms=now + 2,
    )
    replay = ledger.record_fill(
        "entry-dup", fill_id="BINANCE:entry-entry-dup:trade-1",
        quantity=0.005, notional=500, order_id="entry-entry-dup", now_ms=now + 3,
    )
    assert first["filled_quantity"] == replay["filled_quantity"] == 0.005
    assert ledger.get_reservation("entry-dup")["status"] == "PARTIAL"

    second = ledger.record_fill(
        "entry-dup", fill_id="BINANCE:entry-entry-dup:trade-2",
        quantity=0.005, notional=500, order_id="entry-entry-dup", now_ms=now + 4,
    )
    delayed_replay = ledger.record_fill(
        "entry-dup", fill_id="BINANCE:entry-entry-dup:trade-1",
        quantity=0.005, notional=500, order_id="entry-entry-dup", now_ms=now + 5,
    )
    assert second["filled_quantity"] == delayed_replay["filled_quantity"] == 0.01
    assert ledger.get_reservation("entry-dup")["status"] == "OPEN"

    with pytest.raises(Exception, match="FILL_ID_REUSED_WITH_DIFFERENT_PAYLOAD"):
        ledger.record_fill(
            "entry-dup", fill_id="BINANCE:entry-entry-dup:trade-1",
            quantity=0.006, notional=600, order_id="entry-entry-dup",
        )


def test_duplicate_confirmed_close_is_idempotent_and_does_not_duplicate_pnl(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "duplicate-close.sqlite3"))
    _initialize_test_ledger(ledger, now)
    service = DemoOrderService(client=NetPositionClient(0.01), risk_ledger=ledger)
    _open_entry(service, ledger, "entry-close", "client-close", 0.01, now)

    first = ledger.record_close("entry-close", net_pnl=12.5, now_ms=now + 10)
    replay = ledger.record_close("entry-close", net_pnl=12.5, now_ms=now + 20)

    assert first["status"] == replay["status"] == "CLOSED"
    assert replay["idempotent_replay"] is True
    with ledger._connection() as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM risk_closed_trades WHERE idempotency_key=?",
            ("entry-close",),
        ).fetchone()[0]
    assert count == 1


def test_delayed_close_replay_with_different_pnl_is_rejected(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "delayed-close.sqlite3"))
    _initialize_test_ledger(ledger, now)
    service = DemoOrderService(client=NetPositionClient(0.01), risk_ledger=ledger)
    _open_entry(service, ledger, "entry-delayed", "client-delayed", 0.01, now)
    ledger.record_close("entry-delayed", net_pnl=8.0, now_ms=now + 10)

    with pytest.raises(Exception, match="CLOSED_RESERVATION_REPLAY_HAS_DIFFERENT_PNL"):
        ledger.record_close("entry-delayed", net_pnl=-8.0, now_ms=now + 20)


def test_same_symbol_opposing_direction_is_rejected(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "opposing-direction.sqlite3"))
    _initialize_test_ledger(ledger, now)
    service = DemoOrderService(client=NetPositionClient(0.01), risk_ledger=ledger)
    _open_entry(service, ledger, "long-a", "client-long-a", 0.01, now)

    with pytest.raises(Exception, match="CONFLICTING_DIRECTION_ACTIVE_FOR_SYMBOL"):
        service.reserve_entry_risk(
            idempotency_key="short-b", client_order_id="client-short-b",
            symbol="BTCUSDT", side="SELL", quantity=0.01,
            entry_price=100000, stop_loss_price=101000, leverage=2,
            equity=20000, fee_rate=0, now_ms=now + 10,
        )


def test_same_symbol_aggregate_notional_cap_is_enforced(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "aggregate-symbol-cap.sqlite3"))
    _initialize_test_ledger(ledger, now)
    service = DemoOrderService(client=NetPositionClient(0.03), risk_ledger=ledger)
    _open_entry(service, ledger, "entry-a", "client-a", 0.02, now)

    with pytest.raises(Exception, match="AGGREGATE_SYMBOL_NOTIONAL_LIMIT_EXCEEDED"):
        service.reserve_entry_risk(
            idempotency_key="entry-b", client_order_id="client-b",
            symbol="BTCUSDT", side="BUY", quantity=0.04,
            entry_price=100000, stop_loss_price=99000, leverage=2,
            equity=20000, fee_rate=0, now_ms=now + 10,
        )


def test_partial_fill_overfill_is_recorded_as_breach_and_halts(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "partial-overfill.sqlite3"))
    _initialize_test_ledger(ledger, now)
    service = DemoOrderService(client=NetPositionClient(0.01), risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="entry-overfill", client_order_id="client-overfill",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=99000, leverage=2,
        equity=20000, fee_rate=0, now_ms=now,
    )
    service.mark_entry_submitted("entry-overfill", "entry-overfill-order", now_ms=now + 1)
    ledger.record_fill(
        "entry-overfill", fill_id="trade-a", quantity=0.006,
        notional=600, order_id="entry-overfill-order", now_ms=now + 2,
    )
    breached = ledger.record_fill(
        "entry-overfill", fill_id="trade-b", quantity=0.005,
        notional=500, order_id="entry-overfill-order", now_ms=now + 3,
    )
    assert "OVERFILL_EXCEEDS_RESERVED_QUANTITY" in breached["risk_breach"]
    assert ledger.kill_switch_status()["active"] is True


class ExternalCloseHistoryClient(NetPositionClient):
    def __init__(self, trades):
        super().__init__(0)
        self.trades = trades

    async def get_open_orders(self, *, symbol=None):
        return []

    async def get_user_trades(self, *, symbol, start_time_ms, end_time_ms, limit):
        assert symbol == "BTCUSDT"
        assert limit == 1000
        return self.trades


@pytest.mark.asyncio
async def test_flat_close_persists_binance_exit_fills_and_allocations_before_record_close(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "external-close-exit-ledger.sqlite3"))
    _initialize_test_ledger(ledger, now)
    entry_order_id = "entry-entry-external-close"
    trades = [
        {
            "id": 501, "orderId": entry_order_id, "buyer": True,
            "qty": "0.01", "price": "100000", "time": now + 2,
            "realizedPnl": "0", "commission": "0.4", "positionSide": "BOTH",
        },
        {
            "id": 502, "orderId": "manual-close-order", "buyer": False,
            "qty": "0.01", "price": "101000", "time": now + 10,
            "realizedPnl": "10", "commission": "0.5", "positionSide": "BOTH",
            "clientOrderId": "manual-close-client",
        },
    ]
    client = ExternalCloseHistoryClient(trades)
    service = DemoOrderService(client=client, risk_ledger=ledger)
    _open_entry(service, ledger, "entry-external-close", "client-external-close", 0.01, now)
    row = ledger.get_reservation("entry-external-close")
    row["exchange_order_id"] = entry_order_id

    result = await service._reconcile_external_flattened_position(row, now_ms=now + 100)

    closed = ledger.get_reservation("entry-external-close")
    assert result["status"] == "CLOSED"
    assert result["exit_trade_count"] == 1
    assert closed["status"] == "CLOSED"
    assert closed["remaining_quantity"] == pytest.approx(0.0)
    assert closed["remaining_notional"] == pytest.approx(0.0)
    assert closed["remaining_risk_cash"] == pytest.approx(0.0)
    allocations = ledger.get_exit_allocations("502")
    assert len(allocations) == 1
    assert allocations[0]["idempotency_key"] == "entry-external-close"
    assert allocations[0]["quantity"] == pytest.approx(0.01)
    assert allocations[0]["realized_pnl"] == pytest.approx(10.0)
    assert allocations[0]["commission"] == pytest.approx(0.5)


@pytest.mark.asyncio
async def test_flat_close_rejects_incomplete_or_mismatched_exit_history_before_closing(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "external-close-invalid-history.sqlite3"))
    _initialize_test_ledger(ledger, now)
    trades = [
        {
            "id": 601, "orderId": "entry-entry-invalid", "buyer": True,
            "qty": "0.01", "price": "100000", "time": now + 2,
            "realizedPnl": "0", "commission": "0", "positionSide": "BOTH",
        },
        {
            "id": 602, "orderId": "exit-invalid", "buyer": False,
            "qty": "0.009", "price": "101000", "time": now + 10,
            "realizedPnl": "9", "commission": "0.1", "positionSide": "BOTH",
        },
    ]
    service = DemoOrderService(client=ExternalCloseHistoryClient(trades), risk_ledger=ledger)
    _open_entry(service, ledger, "entry-invalid", "client-invalid", 0.01, now)
    row = ledger.get_reservation("entry-invalid")
    row["exchange_order_id"] = "entry-invalid"

    with pytest.raises(Exception, match="Closing trade quantity does not exactly offset"):
        await service._reconcile_external_flattened_position(row, now_ms=now + 100)

    assert ledger.get_reservation("entry-invalid")["status"] == "OPEN"
    assert ledger.get_exit_allocations() == []


@pytest.mark.asyncio
async def test_flat_close_allocates_aggregate_exit_fifo_across_multiple_same_symbol_lots(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "external-close-multi-lot.sqlite3"))
    _initialize_test_ledger(ledger, now)
    trades = [
        {"id": 701, "orderId": "entry-lot-a", "buyer": True, "qty": "0.01",
         "price": "100000", "time": now + 2, "realizedPnl": "0",
         "commission": "0.1", "positionSide": "BOTH"},
        {"id": 702, "orderId": "entry-lot-b", "buyer": True, "qty": "0.02",
         "price": "100000", "time": now + 3, "realizedPnl": "0",
         "commission": "0.2", "positionSide": "BOTH"},
        {"id": 703, "orderId": "aggregate-close", "buyer": False, "qty": "0.03",
         "price": "101000", "time": now + 10, "realizedPnl": "30",
         "commission": "0.3", "positionSide": "BOTH"},
    ]
    service = DemoOrderService(client=ExternalCloseHistoryClient(trades), risk_ledger=ledger)
    _open_entry(service, ledger, "lot-a", "client-lot-a", 0.01, now)
    _open_entry(service, ledger, "lot-b", "client-lot-b", 0.02, now + 5)
    row = ledger.get_reservation("lot-a")

    result = await service._reconcile_external_flattened_position(row, now_ms=now + 100)

    assert result["status"] == "CLOSED"
    assert len(result["closed_reservations"]) == 2
    for key in ("lot-a", "lot-b"):
        closed = ledger.get_reservation(key)
        assert closed["status"] == "CLOSED"
        assert closed["remaining_quantity"] == pytest.approx(0.0)
        assert closed["remaining_notional"] == pytest.approx(0.0)
        assert closed["remaining_risk_cash"] == pytest.approx(0.0)
    allocations = ledger.get_exit_allocations("703")
    assert [item["idempotency_key"] for item in allocations] == ["lot-a", "lot-b"]
    assert [item["quantity"] for item in allocations] == pytest.approx([0.01, 0.02])


@pytest.mark.asyncio
async def test_restart_recovers_closed_reservation_with_unallocated_exit_history(tmp_path):
    now = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "closed-residual-recovery.sqlite3"))
    _initialize_test_ledger(ledger, now)
    entry_order_id = "entry-entry-closed-residual"
    trades = [
        {"id": 801, "orderId": entry_order_id, "buyer": True, "qty": "0.01",
         "price": "100000", "time": now + 2, "realizedPnl": "0",
         "commission": "0.1", "positionSide": "BOTH"},
        {"id": 802, "orderId": "external-close-closed-residual", "buyer": False,
         "qty": "0.01", "price": "101000", "time": now + 10, "realizedPnl": "10",
         "commission": "0.2", "positionSide": "BOTH"},
    ]
    service = DemoOrderService(client=ExternalCloseHistoryClient(trades), risk_ledger=ledger)
    _open_entry(service, ledger, "entry-closed-residual", "client-closed-residual", 0.01, now)
    with ledger._connection() as conn:
        conn.execute(
            "UPDATE risk_reservations SET status='CLOSED' WHERE idempotency_key=?",
            ("entry-closed-residual",),
        )
    closed_before = ledger.get_reservation("entry-closed-residual")
    assert closed_before["remaining_quantity"] == pytest.approx(0.01)

    result = await service._reconcile_external_flattened_position(
        closed_before, now_ms=now + 100
    )

    recovered = ledger.get_reservation("entry-closed-residual")
    assert result["status"] == "CLOSED"
    assert recovered["status"] == "CLOSED"
    assert recovered["remaining_quantity"] == pytest.approx(0.0)
    assert recovered["remaining_notional"] == pytest.approx(0.0)
    assert recovered["remaining_risk_cash"] == pytest.approx(0.0)
    assert [item["trade_id"] for item in ledger.get_exit_allocations()] == ["802"]
