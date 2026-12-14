import pytest

from app.execution.order_service import DemoOrderService


class FakeLedger:
    def __init__(self, protection_status="UNKNOWN"):
        self.rows = [{
            "idempotency_key": "demo-key",
            "symbol": "GOATUSDT",
            "side": "SELL",
            "status": "OPEN",
            "filled_quantity": 100000,
            "remaining_quantity": 100000,
        }]
        self.order = {
            "protection_id": "demo-key:TAKE_PROFIT",
            "role": "TAKE_PROFIT",
            "status": protection_status,
            "side": "BUY",
            "trigger_price": 0.01036,
            "client_order_id": "p6_demo_TAKE",
            "exchange_order_id": "1000000326277718",
        }
        self.reconciled = []

    def get_open_positions(self):
        return self.rows

    def protection_status(self, key):
        return {"orders": [dict(self.order)], "protected": self.order["status"] == "CONFIRMED"}

    def reconcile_protection(self, protection_id, **kwargs):
        self.reconciled.append((protection_id, kwargs))
        self.order["status"] = "CONFIRMED"
        self.order["exchange_status"] = kwargs["exchange_status"]
        return {"status": "CONFIRMED"}


class FakeClient:
    def __init__(self, result=None, error=None, position_amount=-100000):
        self.result = result or {"status": "NEW"}
        self.error = error
        self.position_amount = position_amount
        self.place_calls = 0
        self.cancel_calls = 0
        self.verify_calls = []

    async def get_position_risk(self, *, symbol):
        return [{"symbol": symbol, "positionAmt": str(self.position_amount)}]

    async def verify_protective_algo_order(self, **kwargs):
        self.verify_calls.append(kwargs)
        if self.error:
            raise self.error
        return {
            "status": self.result["status"],
            "verified_values": {"trigger_price": kwargs["expected_trigger"]},
        }


@pytest.mark.asyncio
async def test_unknown_existing_algo_is_verified_and_reconciled_without_mutating_exchange():
    ledger = FakeLedger()
    client = FakeClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)

    result = await service.reconcile_unknown_protections()

    assert result["status"] == "COMPLETE"
    assert result["checked"] == 1
    assert result["confirmed"] == 1
    assert result["orders_placed"] == 0
    assert result["orders_cancelled"] == 0
    assert result["kill_switch_cleared"] is False
    assert ledger.reconciled[0][0] == "demo-key:TAKE_PROFIT"
    assert client.verify_calls[0]["algo_id"] == "1000000326277718"
    assert client.verify_calls[0]["expected_type"] == "TAKE_PROFIT_MARKET"


@pytest.mark.asyncio
async def test_failed_exchange_verification_keeps_unknown_protection_unresolved():
    ledger = FakeLedger()
    client = FakeClient(error=RuntimeError("exchange lookup unavailable"))
    service = DemoOrderService(client=client, risk_ledger=ledger)

    result = await service.reconcile_unknown_protections()

    assert result["status"] == "INCOMPLETE"
    assert result["confirmed"] == 0
    assert result["unresolved"][0]["reason"] == "BINANCE_PROTECTION_VERIFICATION_FAILED:RuntimeError"
    assert ledger.reconciled == []
    assert ledger.order["status"] == "UNKNOWN"


@pytest.mark.asyncio
async def test_confirmed_protection_is_not_reprocessed():
    ledger = FakeLedger(protection_status="CONFIRMED")
    client = FakeClient()
    service = DemoOrderService(client=client, risk_ledger=ledger)

    result = await service.reconcile_unknown_protections()

    assert result["status"] == "COMPLETE"
    assert result["checked"] == 0
    assert result["confirmed"] == 0
    assert client.verify_calls == []


@pytest.mark.asyncio
async def test_flat_position_uses_exit_reconciliation_instead_of_marking_tp_active():
    ledger = FakeLedger()
    ledger.rows[0]["remaining_quantity"] = 0
    client = FakeClient(position_amount=0)
    service = DemoOrderService(client=client, risk_ledger=ledger)
    calls = []

    async def reconcile_exit(event):
        calls.append(event)
        return {"status": "CLOSED"}

    service.process_exit_trade_event = reconcile_exit

    result = await service.reconcile_unknown_protections()

    assert result["status"] == "COMPLETE"
    assert result["flat_reconciled_reservations"] == 1
    assert result["confirmed"] == 0
    assert client.verify_calls == []
    assert calls[0]["o"]["s"] == "GOATUSDT"
