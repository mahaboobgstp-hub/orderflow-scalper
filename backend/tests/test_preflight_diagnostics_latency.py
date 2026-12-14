import asyncio

import pytest

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.execution.order_service import DemoOrderService, OrderRejected


@pytest.mark.asyncio
async def test_standard_and_algo_open_order_reads_start_concurrently():
    client = BinanceDemoClient()
    started = set()
    both_started = asyncio.Event()

    async def signed_request(method, path, params, **kwargs):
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


@pytest.mark.asyncio
async def test_all_independent_demo_preflight_reads_start_as_one_parallel_batch(tmp_path):
    started = set()
    all_started = asyncio.Event()
    release = asyncio.Event()

    class Client:
        async def _wait(self, name):
            started.add(name)
            if {"position_mode", "position_risk", "open_orders", "book_ticker"}.issubset(started):
                all_started.set()
            await release.wait()

        async def get_exchange_info(self):
            await self._wait("exchange_info")
            return {"symbols": [{
                "symbol": "PARALLELUSDT", "status": "TRADING",
                "orderTypes": ["MARKET"],
                "filters": [
                    {"filterType": "MARKET_LOT_SIZE", "minQty": "1", "maxQty": "100000", "stepSize": "1"},
                    {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                ],
            }]}

        async def get_position_mode(self):
            await self._wait("position_mode")
            return {"dualSidePosition": False}

        async def get_position_risk(self, **kwargs):
            await self._wait("position_risk")
            return []

        async def get_open_orders(self, **kwargs):
            await self._wait("open_orders")
            return []

        async def get_book_ticker(self, symbol):
            await self._wait("book_ticker")
            return {"symbol": symbol, "bidPrice": "0.1", "askPrice": "0.1001"}

    class Ledger:
        def reserve_entry(self, **kwargs):
            raise AssertionError("Reservation must not be reached in this preflight concurrency test")

    service = DemoOrderService(
        client=Client(),
        risk_ledger=Ledger(),
    )
    execution = asyncio.create_task(service.execute_protected_demo_order(
        idempotency_key="parallel-preflight",
        client_order_id="parallel_preflight",
        symbol="PARALLELUSDT",
        side="BUY",
        quantity=10,
        entry_price=0.1,
        stop_loss_price=0.099,
        take_profit_price=0.101,
        leverage=1,
        equity=1000,
        preflight_timeout_seconds=2,
    ))

    try:
        await asyncio.wait_for(all_started.wait(), timeout=0.5)
        assert {"position_mode", "position_risk", "open_orders", "book_ticker"}.issubset(started)
    finally:
        release.set()

    # The fake exchange intentionally cannot proceed beyond preflight in this test.
    try:
        await execution
    except Exception:
        pass


@pytest.mark.asyncio
async def test_preflight_signed_reads_are_single_attempt_and_bounded():
    client = BinanceDemoClient()
    calls = []

    async def signed_request(method, path, params, **kwargs):
        calls.append((path, kwargs))
        if path == "/fapi/v1/positionSide/dual":
            return {"dualSidePosition": False}
        if path == "/fapi/v3/positionRisk":
            return []
        return []

    client._signed_request = signed_request
    await client.get_position_mode()
    await client.get_position_risk(symbol="BTCUSDT")
    await client.get_open_orders(symbol="BTCUSDT")

    assert len(calls) == 4
    assert all(kwargs == {"request_timeout_seconds": 1.5, "retry_read_errors": False} for _, kwargs in calls)


@pytest.mark.asyncio
async def test_preflight_account_read_is_single_attempt_and_bounded():
    client = BinanceDemoClient()
    captured = {}

    async def signed_request(method, path, params, **kwargs):
        captured.update(kwargs)
        return {"totalWalletBalance": "100", "totalMarginBalance": "100"}

    client._signed_request = signed_request
    result = await client.get_account(preflight=True)

    assert result["totalWalletBalance"] == "100"
    assert captured == {"request_timeout_seconds": 1.5, "retry_read_errors": False}
