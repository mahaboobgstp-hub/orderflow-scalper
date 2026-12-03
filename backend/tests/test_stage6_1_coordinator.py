import pytest

from app.execution.order_service import DemoOrderService, OrderRejected
from app.execution.risk_ledger import SQLiteRiskLedger


class FakeDemoClient:
    def __init__(self, mode="FILLED"):
        self.mode = mode
        self.cancelled = False

    async def get_exchange_info(self):
        return {"symbols": [{
            "symbol": "BTCUSDT",
            "status": "TRADING",
            "orderTypes": ["MARKET"],
            "filters": [{
                "filterType": "MARKET_LOT_SIZE",
                "minQty": "0.001",
                "maxQty": "1000",
                "stepSize": "0.001",
            }],
        }]}

    async def place_market_order(self, **kwargs):
        if self.mode == "TIMEOUT":
            raise TimeoutError("ambiguous submission")
        if self.mode == "PARTIAL":
            return {
                "orderId": 101, "status": "PARTIALLY_FILLED",
                "executedQty": "0.005", "cumQuote": "500",
            }
        return {
            "orderId": 101, "status": "FILLED",
            "executedQty": "0.01", "cumQuote": "1000",
        }

    async def cancel_order(self, **kwargs):
        self.cancelled = True
        return {"status": "CANCELED"}

    async def get_order(self, **kwargs):
        return {
            "orderId": 101, "status": "CANCELED",
            "executedQty": "0.005", "cumQuote": "500",
        }

    async def place_stop_loss(self, **kwargs):
        return {"orderId": 201, "status": "NEW"}

    async def place_take_profit(self, **kwargs):
        return {"orderId": 202, "status": "NEW"}


def _service(tmp_path, mode="FILLED"):
    ledger = SQLiteRiskLedger(str(tmp_path / "coordinator.sqlite3"))
    ledger.set_kill_switch(False, "TEST_SETUP")
    client = FakeDemoClient(mode)
    return DemoOrderService(client=client, risk_ledger=ledger), ledger, client


@pytest.mark.asyncio
async def test_guarded_demo_coordinator_reserves_fills_and_confirms_both_protections(tmp_path):
    service, ledger, _ = _service(tmp_path)
    result = await service.execute_protected_demo_order(
        idempotency_key="coordinator-success",
        client_order_id="entry_coordinator_success",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
    )
    assert result["status"] == "PROTECTED"
    assert result["protection"]["protected"] is True
    assert ledger.get_reservation("coordinator-success")["status"] == "OPEN"
    assert ledger.kill_switch_status()["active"] is False


@pytest.mark.asyncio
async def test_guarded_demo_coordinator_keeps_unknown_submission_reserved_and_halted(tmp_path):
    service, ledger, _ = _service(tmp_path, "TIMEOUT")
    with pytest.raises(OrderRejected, match="outcome is unknown"):
        await service.execute_protected_demo_order(
            idempotency_key="coordinator-timeout",
            client_order_id="entry_coordinator_timeout",
            symbol="BTCUSDT", side="BUY", quantity=0.01,
            entry_price=100000, stop_loss_price=95000,
            take_profit_price=105000, leverage=1, equity=12000,
        )
    assert ledger.get_reservation("coordinator-timeout")["status"] == "UNKNOWN"
    assert ledger.kill_switch_status()["active"] is True


@pytest.mark.asyncio
async def test_guarded_demo_coordinator_cancels_remainder_and_protects_partial_fill(tmp_path):
    service, ledger, client = _service(tmp_path, "PARTIAL")
    result = await service.execute_protected_demo_order(
        idempotency_key="coordinator-partial",
        client_order_id="entry_coordinator_partial",
        symbol="BTCUSDT", side="BUY", quantity=0.01,
        entry_price=100000, stop_loss_price=95000,
        take_profit_price=105000, leverage=1, equity=12000,
    )
    assert client.cancelled is True
    assert result["status"] == "PROTECTED"
    reservation = ledger.get_reservation("coordinator-partial")
    assert reservation["status"] == "OPEN"
    assert reservation["filled_quantity"] == pytest.approx(0.005)
    assert result["protection"]["protected"] is True
