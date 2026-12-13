import pytest

from app.execution.order_service import DemoOrderService


class FakeLedger:
    def __init__(self, rows):
        self.rows = rows

    def get_open_positions(self):
        return [dict(row) for row in self.rows if row.get("status") != "CLOSED"]

    def get_exit_recovery_positions(self):
        return [dict(row) for row in self.rows if row.get("status") == "CLOSED"]


@pytest.mark.asyncio
async def test_periodic_recovery_only_targets_autonomous_open_filled_symbols():
    ledger = FakeLedger([
        {"symbol": "BTCUSDT", "status": "OPEN", "execution_mode": "AUTONOMOUS_DEMO", "filled_quantity": 1},
        {"symbol": "ETHUSDT", "status": "OPEN", "execution_mode": "MANUAL_DEMO", "filled_quantity": 2},
        {"symbol": "XRPUSDT", "status": "SUBMITTED", "execution_mode": "AUTONOMOUS_DEMO", "filled_quantity": 0},
    ])
    service = DemoOrderService(client=object(), risk_ledger=ledger)
    calls = []

    async def reconcile(event):
        calls.append(event["o"]["s"])
        return {"status": "NO_EXIT_TRADES", "symbol": event["o"]["s"]}

    service.process_exit_trade_event = reconcile
    result = await service.reconcile_autonomous_open_reservations()

    assert calls == ["BTCUSDT"]
    assert result["status"] == "COMPLETE"
    assert result["scanned_symbols"] == 1
    assert result["reconciled_symbols"] == 1


@pytest.mark.asyncio
async def test_periodic_recovery_skips_symbol_with_manual_autonomous_overlap():
    ledger = FakeLedger([
        {"symbol": "BTCUSDT", "status": "OPEN", "execution_mode": "AUTONOMOUS_DEMO", "filled_quantity": 1},
        {"symbol": "BTCUSDT", "status": "OPEN", "execution_mode": "MANUAL_DEMO", "filled_quantity": 0.5},
        {"symbol": "BTCUSDT", "status": "CLOSED", "execution_mode": "MANUAL_DEMO", "filled_quantity": 3, "remaining_quantity": 0.25},
    ])
    service = DemoOrderService(client=object(), risk_ledger=ledger)
    calls = []

    async def reconcile(event):
        calls.append(event)
        return {"status": "CLOSED"}

    service.process_exit_trade_event = reconcile
    result = await service.reconcile_autonomous_open_reservations()

    assert calls == []
    assert result["status"] == "COMPLETE"
    assert result["skipped_symbols"] == 1
    assert result["results"] == [{
        "symbol": "BTCUSDT",
        "status": "SKIPPED",
        "reason": "MANUAL_AUTONOMOUS_SYMBOL_OVERLAP",
    }]


@pytest.mark.asyncio
async def test_periodic_recovery_records_errors_as_unresolved_and_continues():
    ledger = FakeLedger([
        {"symbol": "BTCUSDT", "status": "OPEN", "execution_mode": "AUTONOMOUS_DEMO", "filled_quantity": 1},
        {"symbol": "ETHUSDT", "status": "OPEN", "execution_mode": "AUTONOMOUS_DEMO", "filled_quantity": 1},
    ])
    service = DemoOrderService(client=object(), risk_ledger=ledger)
    calls = []

    async def reconcile(event):
        symbol = event["o"]["s"]
        calls.append(symbol)
        if symbol == "BTCUSDT":
            raise RuntimeError("exchange unavailable")
        return {"status": "NO_EXIT_TRADES"}

    service.process_exit_trade_event = reconcile
    result = await service.reconcile_autonomous_open_reservations()

    assert calls == ["BTCUSDT", "ETHUSDT"]
    assert result["status"] == "PARTIAL"
    assert result["unresolved_symbols"] == 1
