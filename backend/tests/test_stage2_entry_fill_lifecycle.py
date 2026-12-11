from decimal import Decimal

import pytest

from app.execution.order_service import DemoOrderService


class FakeLedger:
    def __init__(self):
        self.row = {
            "idempotency_key": "stage2-entry-1",
            "client_order_id": "manual-stage2-1",
            "exchange_order_id": "9001",
            "symbol": "BTCUSDT",
            "side": "BUY",
            "execution_mode": "MANUAL_DEMO",
            "quantity": 1.0,
            "status": "SUBMITTED",
            "filled_quantity": 0.0,
            "filled_notional": 0.0,
            "entry_price": 100.0,
        }
        self.fills = {}

    def get_open_positions(self):
        return [dict(self.row)] if self.row["status"] in {"RESERVED", "SUBMITTED", "UNKNOWN", "PARTIAL", "OPEN"} else []

    def get_reservation(self, key):
        return dict(self.row) if key == self.row["idempotency_key"] else None

    def record_fill(self, key, *, fill_id, quantity, notional, order_id=None, now_ms=None):
        if fill_id in self.fills:
            assert self.fills[fill_id] == (quantity, notional)
            return {**self.row, "risk_breach": []}
        self.fills[fill_id] = (quantity, notional)
        self.row["filled_quantity"] += quantity
        self.row["filled_notional"] += notional
        self.row["entry_price"] = self.row["filled_notional"] / self.row["filled_quantity"]
        self.row["status"] = "OPEN" if self.row["filled_quantity"] >= self.row["quantity"] - 1e-9 else "PARTIAL"
        return {**self.row, "risk_breach": []}

    def mark_unknown(self, key, now_ms=None):
        self.row["status"] = "UNKNOWN"
        return dict(self.row)


class FakeBinanceClient:
    def __init__(self):
        self.order = {
            "status": "PARTIALLY_FILLED",
            "executedQty": "0.4",
            "cumQuote": "40",
        }
        self.trades = [
            {"id": 1, "qty": "0.4", "price": "100", "quoteQty": "40"},
        ]

    async def get_order(self, *, symbol, order_id):
        assert symbol == "BTCUSDT"
        assert str(order_id) == "9001"
        return dict(self.order)

    async def get_user_trades(self, *, symbol, order_id, limit=1000):
        assert symbol == "BTCUSDT"
        assert str(order_id) == "9001"
        return list(self.trades)


def event():
    return {"e": "ORDER_TRADE_UPDATE", "o": {
        "s": "BTCUSDT", "i": 9001, "c": "manual-stage2-1",
        "X": "PARTIALLY_FILLED", "x": "TRADE",
    }}


@pytest.mark.asyncio
async def test_partial_entry_fill_is_persisted_with_actual_average_price():
    ledger = FakeLedger()
    client = FakeBinanceClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)

    result = await service.process_entry_fill_event(event())

    assert result["status"] == "PARTIAL"
    assert ledger.row["filled_quantity"] == pytest.approx(0.4)
    assert ledger.row["filled_notional"] == pytest.approx(40.0)
    assert ledger.row["entry_price"] == pytest.approx(100.0)
    assert len(ledger.fills) == 1


@pytest.mark.asyncio
async def test_repeated_event_and_repeated_trade_history_are_idempotent():
    ledger = FakeLedger()
    client = FakeBinanceClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)

    await service.process_entry_fill_event(event())
    await service.process_entry_fill_event(event())

    assert ledger.row["filled_quantity"] == pytest.approx(0.4)
    assert ledger.row["filled_notional"] == pytest.approx(40.0)
    assert len(ledger.fills) == 1


@pytest.mark.asyncio
async def test_multiple_partial_fills_reconcile_cumulative_quantity_and_weighted_average():
    ledger = FakeLedger()
    client = FakeBinanceClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)

    await service.process_entry_fill_event(event())
    client.trades = [
        {"id": 1, "qty": "0.4", "price": "100", "quoteQty": "40"},
        {"id": 2, "qty": "0.6", "price": "110", "quoteQty": "66"},
    ]
    client.order = {
        "status": "FILLED",
        "executedQty": "1.0",
        "cumQuote": "106",
    }

    result = await service.process_entry_fill_event(event())

    assert result["status"] == "OPEN"
    assert ledger.row["filled_quantity"] == pytest.approx(1.0)
    assert ledger.row["filled_notional"] == pytest.approx(106.0)
    assert ledger.row["entry_price"] == pytest.approx(106.0)
    assert len(ledger.fills) == 2


@pytest.mark.asyncio
async def test_event_for_non_manual_reservation_is_ignored():
    ledger = FakeLedger()
    ledger.row["execution_mode"] = "AUTONOMOUS_DEMO"
    client = FakeBinanceClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)

    result = await service.process_entry_fill_event(event())

    assert result == {"status": "IGNORED", "reason": "NO_MATCHING_MANUAL_DEMO_ENTRY"}
    assert ledger.row["filled_quantity"] == 0
