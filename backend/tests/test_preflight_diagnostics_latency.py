import asyncio

import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.order_service import DemoOrderService, OrderRejected


@pytest.mark.asyncio
async def test_standard_and_algo_open_order_reads_start_concurrently():
    client = BinanceDemoClient()
    started = set()
    both_started = asyncio.Event()

    async def signed_request(method, path, params):
        started.add(path)
        if len(started) == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=0.5)
        return []

    client._signed_request = signed_request
    result = await client.get_open_orders(symbol="CHRUSDT")

    assert result == []
    assert started == {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders"}


@pytest.mark.asyncio
async def test_preflight_reports_exact_open_order_stage_and_exception_before_reservation():
    class Client:
        async def get_exchange_info(self):
            return {"symbols": [{
                "symbol": "CHRUSDT",
                "status": "TRADING",
                "orderTypes": ["MARKET"],
                "filters": [
                    {"filterType": "MARKET_LOT_SIZE", "minQty": "1", "maxQty": "100000", "stepSize": "1"},
                    {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                ],
            }]}

        async def get_position_mode(self):
            return {"dualSidePosition": False}

        async def get_position_risk(self, **kwargs):
            return []

        async def get_open_orders(self, **kwargs):
            raise BinanceDemoError("conditional Algo response was not a list")

        async def get_book_ticker(self, symbol):
            return {"symbol": symbol, "bidPrice": "0.1", "askPrice": "0.1001"}

    class Ledger:
        def __init__(self):
            self.reserve_calls = 0

        def reserve_entry(self, **kwargs):
            self.reserve_calls += 1
            return {"status": "RESERVED"}

    ledger = Ledger()
    service = DemoOrderService(client=Client(), risk_ledger=ledger)

    with pytest.raises(
        OrderRejected,
        match=r"OPEN_ORDERS_STANDARD_AND_ALGO: BinanceDemoError: conditional Algo response",
    ):
        await service.execute_protected_demo_order(
            idempotency_key="chr-preflight-diagnostic",
            client_order_id="chr_preflight_diagnostic",
            symbol="CHRUSDT",
            side="SELL",
            quantity=10,
            entry_price=0.1,
            stop_loss_price=0.101,
            take_profit_price=0.0985,
            leverage=1,
            equity=1000,
            preflight_timeout_seconds=1,
        )

    assert ledger.reserve_calls == 0
