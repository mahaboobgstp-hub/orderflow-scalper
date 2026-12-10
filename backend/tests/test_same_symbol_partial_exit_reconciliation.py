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
        equity=10000,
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
