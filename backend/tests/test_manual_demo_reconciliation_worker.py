import asyncio

import pytest

from app.execution.manual_demo_reconciliation_worker import ManualDemoReconciliationWorker


class FakeOrderService:
    def __init__(self):
        self.calls = 0
        self.called = asyncio.Event()

    async def reconcile_all_manual_demo_reservations(self):
        self.calls += 1
        self.called.set()
        return {"attempted": True, "complete": True, "scanned": 0, "reconciled": 0, "failures": []}


@pytest.mark.asyncio
async def test_manual_demo_reconciliation_worker_starts_and_stops_cleanly():
    service = FakeOrderService()
    worker = ManualDemoReconciliationWorker(order_service=service, interval_seconds=5)
    await worker.start()
    await asyncio.wait_for(service.called.wait(), timeout=1)
    await worker.stop()
    assert service.calls == 1
    assert worker.status()["mode"] == "MANUAL_DEMO_ONLY"
    assert worker.status()["running"] is False


def test_manual_demo_reconciliation_worker_uses_bounded_retry_schedule():
    assert ManualDemoReconciliationWorker.RETRY_DELAYS == (5, 10, 20, 30)

@pytest.mark.asyncio
async def test_service_reconciles_only_active_manual_demo_reservations():
    from app.execution.order_service import DemoOrderService

    class Ledger:
        def get_open_positions(self):
            return [
                {"idempotency_key": "manual-1", "execution_mode": "MANUAL_DEMO", "status": "UNKNOWN", "symbol": "BTCUSDT"},
                {"idempotency_key": "auto-1", "execution_mode": "AUTONOMOUS_DEMO", "status": "UNKNOWN", "symbol": "ETHUSDT"},
                {"idempotency_key": "manual-closed", "execution_mode": "MANUAL_DEMO", "status": "CLOSED", "symbol": "SOLUSDT"},
            ]

    service = DemoOrderService.__new__(DemoOrderService)
    service.risk_ledger = Ledger()
    calls = []

    async def reconcile_one(key):
        calls.append(key)
        return {"idempotency_key": key, "status": "RELEASED"}

    service.reconcile_manual_demo_reservation = reconcile_one
    result = await service.reconcile_all_manual_demo_reservations()

    assert calls == ["manual-1"]
    assert result["complete"] is True
    assert result["scanned"] == 1
    assert result["reconciled"] == 1
