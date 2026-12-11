import time

import pytest

from app.execution.order_service import DemoOrderService, OrderRejected
from app.execution.risk_ledger import SQLiteRiskLedger


class FlatAfterManualCloseDemoClient:
    api_key = "demo-test-key"
    api_secret = "demo-test-secret"

    async def get_position_risk(self, *, symbol=None):
        # Binance USDⓈ-M Futures V3 omits a symbol after it is flat.
        return []

    async def get_all_open_orders(self):
        return []

    async def get_open_orders(self, *, symbol):
        return []

    async def get_user_trades(self, *, symbol, order_id=None, start_time_ms=None, end_time_ms=None, limit=1000):
        return [
            {
                "id": 1, "orderId": "entry-portal", "qty": "30000", "price": "0.01067",
                "time": int(time.time() * 1000) + 1, "positionSide": "BOTH",
                "buyer": True, "realizedPnl": "0", "commission": "0.05",
            },
            {
                "id": 2, "orderId": "manual-close-portal", "qty": "30000", "price": "0.01117",
                "time": int(time.time() * 1000) + 2, "positionSide": "BOTH",
                "buyer": False, "realizedPnl": "15.00", "commission": "0.05",
            },
        ]


@pytest.mark.asyncio
async def test_reconcile_manually_closed_position_when_binance_v3_omits_flat_symbol(tmp_path):
    now_ms = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "manual-close-flat-v3.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    service = DemoOrderService(
        client=FlatAfterManualCloseDemoClient(),
        risk_ledger=ledger,
    )
    service.reserve_entry_risk(
        idempotency_key="portal-manual-close",
        client_order_id="portal-entry-client",
        symbol="PORTALUSDT",
        side="BUY",
        quantity=30000,
        entry_price=0.01067,
        stop_loss_price=0.0106,
        leverage=5,
        equity=10000,
        fee_rate=0,
        now_ms=now_ms,
    )
    service.mark_entry_submitted("portal-manual-close", "entry-portal", now_ms=now_ms + 1)
    service.record_entry_fill(
        "portal-manual-close",
        fill_id="entry-fill-portal",
        quantity=30000,
        notional=320.1,
        order_id="entry-portal",
        now_ms=now_ms + 2,
    )

    result = await service.reconcile_persisted_state()

    assert result["complete"] is True
    assert result["active_state_complete"] is True
    assert result["reconciled"] == 1
    assert result["failures"] == []
    assert ledger.get_reservation("portal-manual-close")["status"] == "CLOSED"
    assert ledger.status()["active_reservations"] == 0


@pytest.mark.asyncio
async def test_symbol_position_snapshot_rejects_multiple_rows_even_if_one_is_flat(tmp_path):
    class AmbiguousClient:
        async def get_position_risk(self, *, symbol=None):
            return [
                {"symbol": "PORTALUSDT", "positionAmt": "0"},
                {"symbol": "PORTALUSDT", "positionAmt": "0"},
            ]

    service = DemoOrderService(
        client=AmbiguousClient(),
        risk_ledger=SQLiteRiskLedger(str(tmp_path / "ambiguous-v3.sqlite3")),
    )
    with pytest.raises(OrderRejected, match="multiple one-way rows"):
        await service._symbol_position_amount_or_flat("PORTALUSDT")


@pytest.mark.asyncio
async def test_reconcile_fully_allocated_open_lot_after_restart(tmp_path):
    now_ms = int(time.time() * 1000)
    ledger = SQLiteRiskLedger(str(tmp_path / "fully-allocated-open.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    client = FlatAfterManualCloseDemoClient()
    exit_time_ms = now_ms + 4
    async def fixed_trades(**kwargs):
        return [
            {"id": 1, "orderId": "entry-portal", "qty": "30000", "price": "0.01067",
             "time": now_ms + 3, "positionSide": "BOTH", "buyer": True,
             "realizedPnl": "0", "commission": "0.05"},
            {"id": 2, "orderId": "manual-close-portal", "qty": "30000", "price": "0.01117",
             "time": exit_time_ms, "positionSide": "BOTH", "buyer": False,
             "realizedPnl": "15.00", "commission": "0.05"},
        ]
    client.get_user_trades = fixed_trades
    service = DemoOrderService(client=client, risk_ledger=ledger)
    service.reserve_entry_risk(
        idempotency_key="fully-allocated-open",
        client_order_id="portal-entry-client",
        symbol="PORTALUSDT",
        side="BUY",
        quantity=30000,
        entry_price=0.01067,
        stop_loss_price=0.0106,
        leverage=5,
        equity=10000,
        fee_rate=0,
        now_ms=now_ms,
    )
    service.mark_entry_submitted("fully-allocated-open", "entry-portal", now_ms=now_ms + 1)
    service.record_entry_fill(
        "fully-allocated-open",
        fill_id="entry-fill-portal",
        quantity=30000,
        notional=320.1,
        order_id="entry-portal",
        now_ms=now_ms + 2,
    )
    # Simulate a crash after the authoritative exit was durably allocated but
    # before the OPEN reservation received its strict CLOSED transition.
    trade = (await client.get_user_trades(symbol="PORTALUSDT"))[1]
    ledger.record_exit_trade(
        trade_id=str(trade["id"]), symbol="PORTALUSDT", closing_side="SELL",
        quantity=float(trade["qty"]), price=float(trade["price"]),
        realized_pnl=float(trade["realizedPnl"]), commission=float(trade["commission"]),
        trade_time_ms=int(trade["time"]), history_complete=True,
        position_side=trade["positionSide"], order_id=str(trade["orderId"]),
        now_ms=now_ms + 5,
    )
    row = ledger.get_reservation("fully-allocated-open")
    assert row["status"] == "OPEN"
    assert row["remaining_quantity"] == pytest.approx(0)

    result = await service._reconcile_external_flattened_position(row)

    assert result["status"] == "CLOSED"
    refreshed = ledger.get_reservation("fully-allocated-open")
    assert refreshed["status"] == "CLOSED"
    assert refreshed["remaining_quantity"] == pytest.approx(0)
    assert ledger.status()["active_reservations"] == 0
