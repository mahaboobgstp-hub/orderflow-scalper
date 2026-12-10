import time

import pytest

from app.execution.risk_ledger import ReservationRejected, SQLiteRiskLedger


def _open_lot(ledger, key, side, quantity, now):
    ledger.reserve_entry(
        idempotency_key=key, client_order_id=f"client-{key}", symbol="BTCUSDT",
        side=side, quantity=quantity, entry_price=100.0,
        stop_loss_price=90.0 if side == "BUY" else 110.0,
        leverage=2, equity=10000, fee_rate=0, now_ms=now,
    )
    ledger.mark_submitted(key, f"order-{key}", now_ms=now + 1)
    ledger.record_fill(key, fill_id=f"fill-{key}", quantity=quantity,
                       notional=quantity * 100.0, order_id=f"order-{key}", now_ms=now + 2)


def _exit(ledger, trade_id, *, quantity, pnl=10.0, fee=1.0, history_complete=True,
          closing_side="SELL", position_side="BOTH", trade_time_ms=1000):
    return ledger.record_exit_trade(
        trade_id=trade_id, symbol="BTCUSDT", closing_side=closing_side,
        quantity=quantity, price=105.0, realized_pnl=pnl, commission=fee,
        trade_time_ms=trade_time_ms, history_complete=history_complete,
        position_side=position_side, order_id="exit-order", client_order_id="exit-client",
        now_ms=2000,
    )


def _ledger(path):
    ledger = SQLiteRiskLedger(str(path))
    ledger.set_kill_switch(False, reason="TEST_FIXTURE", now_ms=1)
    return ledger


def test_fifo_partial_exit_allocates_across_lots_and_replay_is_exactly_once(tmp_path):
    ledger = _ledger(tmp_path / "fifo.sqlite3")
    _open_lot(ledger, "lot-a", "BUY", 0.4, 10)
    _open_lot(ledger, "lot-b", "BUY", 0.6, 20)

    first = _exit(ledger, "exit-1", quantity=0.7, pnl=7.0, fee=0.7)
    replay = _exit(ledger, "exit-1", quantity=0.7, pnl=7.0, fee=0.7)

    assert [x["idempotency_key"] for x in first["allocations"]] == ["lot-a", "lot-b"]
    assert [x["quantity"] for x in first["allocations"]] == pytest.approx([0.4, 0.3])
    assert replay["idempotent_replay"] is True
    assert replay["allocations"] == first["allocations"]
    assert sum(x["realized_pnl"] for x in first["allocations"]) == pytest.approx(7.0)
    assert sum(x["commission"] for x in first["allocations"]) == pytest.approx(0.7)


def test_conflicting_trade_id_payload_is_rejected_without_mutating_allocations(tmp_path):
    ledger = _ledger(tmp_path / "conflict.sqlite3")
    _open_lot(ledger, "lot-a", "BUY", 1.0, 10)
    _exit(ledger, "exit-conflict", quantity=0.25)

    with pytest.raises(ReservationRejected, match="EXIT_TRADE_ID_REUSED_WITH_DIFFERENT_PAYLOAD"):
        _exit(ledger, "exit-conflict", quantity=0.3)
    assert sum(x["quantity"] for x in ledger.get_exit_allocations()) == pytest.approx(0.25)


def test_over_exit_and_incomplete_history_fail_closed_without_event_insert(tmp_path):
    ledger = _ledger(tmp_path / "overexit.sqlite3")
    _open_lot(ledger, "lot-a", "BUY", 0.5, 10)

    with pytest.raises(ReservationRejected, match="EXIT_TRADE_HISTORY_INCOMPLETE"):
        _exit(ledger, "exit-incomplete", quantity=0.1, history_complete=False)
    with pytest.raises(ReservationRejected, match="EXIT_EXCEEDS_REMAINING_ENTRY_QUANTITY"):
        _exit(ledger, "exit-over", quantity=0.6)

    with ledger._connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM risk_exit_fill_events").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM risk_exit_allocations").fetchone()[0] == 0


def test_wrong_position_side_is_rejected_and_transaction_rolls_back(tmp_path):
    ledger = _ledger(tmp_path / "rollback.sqlite3")
    _open_lot(ledger, "lot-a", "BUY", 1.0, 10)

    with pytest.raises(ReservationRejected, match="EXIT_SIDE_POSITION_SIDE_MISMATCH"):
        _exit(ledger, "exit-wrong-side", quantity=0.2, closing_side="SELL", position_side="SHORT")

    with ledger._connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM risk_exit_fill_events").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM risk_exit_allocations").fetchone()[0] == 0


def test_delayed_exit_trades_allocate_against_remaining_fifo_lots(tmp_path):
    path = tmp_path / "reordered.sqlite3"
    ledger = _ledger(path)
    _open_lot(ledger, "lot-a", "BUY", 0.4, 10)
    _open_lot(ledger, "lot-b", "BUY", 0.6, 20)

    later = _exit(ledger, "exchange-trade-20", quantity=0.3, trade_time_ms=2000)
    earlier_arriving_late = _exit(ledger, "exchange-trade-10", quantity=0.3, trade_time_ms=1000)
    assert later["allocations"][0]["idempotency_key"] == "lot-a"
    assert earlier_arriving_late["allocations"][0]["idempotency_key"] == "lot-a"
    persisted_later = ledger.get_exit_allocations("exchange-trade-20")
    assert [x["idempotency_key"] for x in persisted_later] == ["lot-a", "lot-b"]
    assert [x["quantity"] for x in persisted_later] == pytest.approx([0.1, 0.2])
    assert sum(x["quantity"] for x in ledger.get_exit_allocations()) == pytest.approx(0.6)

    reopened = SQLiteRiskLedger(str(path))
    assert len(reopened.get_exit_allocations()) == 3
    replay = _exit(reopened, "exchange-trade-20", quantity=0.3, trade_time_ms=2000)
    assert replay["idempotent_replay"] is True


def test_mixed_direction_active_lots_are_rejected(tmp_path):
    ledger = _ledger(tmp_path / "mixed.sqlite3")
    _open_lot(ledger, "long-lot", "BUY", 0.5, 10)
    # Inject an inconsistent opposite-side active lot to exercise the ledger's
    # defensive check (the public reservation API correctly prevents creating it).
    with ledger._connection() as conn:
        conn.execute("UPDATE risk_reservations SET side='SELL' WHERE idempotency_key='long-lot'")

    with pytest.raises(ReservationRejected, match="MIXED_DIRECTION_EXIT_LOTS"):
        _exit(ledger, "exit-mixed", quantity=0.1, closing_side="SELL", position_side="BOTH")


def test_allocation_failure_rolls_back_exit_event_and_allocation_rows(tmp_path):
    import sqlite3

    ledger = _ledger(tmp_path / "atomic-rollback.sqlite3")
    _open_lot(ledger, "lot-a", "BUY", 1.0, 10)
    with ledger._connection() as conn:
        conn.execute("""
            CREATE TRIGGER reject_exit_allocation
            BEFORE INSERT ON risk_exit_allocations
            BEGIN
              SELECT RAISE(ABORT, 'forced allocation failure');
            END
        """)

    with pytest.raises(sqlite3.IntegrityError, match="forced allocation failure"):
        _exit(ledger, "exit-atomic", quantity=0.2)

    with ledger._connection() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM risk_exit_fill_events WHERE trade_id='exit-atomic'"
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM risk_exit_allocations WHERE trade_id='exit-atomic'"
        ).fetchone()[0] == 0
