import time

import pytest

from app.execution.order_service import DemoOrderService
from app.execution.binance_demo_client import BinanceDemoClient


def _entry_row(now_ms):
    return {
        "idempotency_key": "entry-a",
        "client_order_id": "entry-client-a",
        "exchange_order_id": "100",
        "symbol": "BTCUSDT",
        "side": "BUY",
        "status": "OPEN",
        "execution_mode": "AUTONOMOUS_DEMO",
        "created_ms": now_ms - 10_000,
        "filled_quantity": 1.0,
        "remaining_quantity": 1.0,
    }


class FlatExitLedger:
    def __init__(self, row):
        self.row = row
        self.exit_events = []
        self.reconciled_protections = []

    def get_open_positions(self):
        return [self.row]

    def get_exit_recovery_positions(self):
        return [self.row]

    def protection_status(self, key):
        assert key == "entry-a"
        return {"orders": [
            {"protection_id": "entry-a:STOP_LOSS", "role": "STOP_LOSS",
             "client_order_id": "entry_STOP", "exchange_order_id": "501", "status": "CONFIRMED"},
            {"protection_id": "entry-a:TAKE_PROFIT", "role": "TAKE_PROFIT",
             "client_order_id": "entry_TAKE", "exchange_order_id": "502", "status": "CONFIRMED"},
        ]}

    def record_exit_trade(self, **kwargs):
        self.exit_events.append(kwargs)
        return {"trade_id": kwargs["trade_id"], "status": "ALLOCATED"}

    def get_exit_allocations(self, trade_id):
        if str(trade_id) == "2":
            return [{"idempotency_key": "entry-a", "quantity": 1.0,
                     "realized_pnl": 2.5, "commission": 0.1}]
        return []


class FlatExitClient:
    def __init__(self, now_ms):
        self.now_ms = now_ms
        self.cancelled = []
        self.order_status = {"entry_STOP": "NEW", "entry_TAKE": "FILLED"}
        self.trades = [
            {"id": 1, "orderId": 100, "buyer": True, "positionSide": "BOTH",
             "qty": "1", "price": "100", "time": now_ms - 9000,
             "realizedPnl": "0", "commission": "0.1"},
            {"id": 2, "orderId": 200, "buyer": False, "positionSide": "BOTH",
             "qty": "1", "price": "102", "time": now_ms - 1000,
             "realizedPnl": "2.5", "commission": "0.1"},
        ]

    async def get_position_risk(self, **kwargs):
        return [{"symbol": "BTCUSDT", "positionAmt": "0"}]

    async def get_open_orders(self, **kwargs):
        return [
            {"symbol": "BTCUSDT", "clientOrderId": "entry_STOP"},
            {"symbol": "BTCUSDT", "clientOrderId": "entry_TAKE"},
        ]

    async def get_user_trades(self, **kwargs):
        return self.trades

    async def get_order(self, *, symbol, client_order_id):
        return {
            "symbol": symbol,
            "orderId": "501" if client_order_id == "entry_STOP" else "502",
            "status": self.order_status[client_order_id],
        }

    async def cancel_algo_order(self, *, symbol, client_algo_id=None, algo_id=None):
        self.cancelled.append(client_algo_id or str(algo_id))
        if client_algo_id:
            self.order_status[client_algo_id] = "CANCELED"
        return {"algoId": algo_id or "501", "algoStatus": "CANCELED"}


@pytest.mark.asyncio
async def test_flat_private_exit_event_runs_immediate_close_reconciliation():
    now_ms = int(time.time() * 1000)
    ledger = FlatExitLedger(_entry_row(now_ms))
    client = FlatExitClient(now_ms)
    service = DemoOrderService(client=client, risk_ledger=ledger)
    called = []

    async def close_fast_path(row, *, now_ms=None):
        called.append((row["idempotency_key"], now_ms))
        return {"status": "CLOSED", "closed_reservations": ["entry-a"]}

    service._reconcile_external_flattened_position = close_fast_path

    result = await service.process_exit_trade_event({
        "e": "ORDER_TRADE_UPDATE",
        "o": {"s": "BTCUSDT", "i": 200, "c": "tp-client"},
    })

    assert result["status"] == "CLOSED"
    assert result["source"] == "BINANCE_DEMO_PRIVATE_EXIT_EVENT"
    assert len(called) == 1
    assert called[0][0] == "entry-a"
    assert called[0][1] is not None


@pytest.mark.asyncio
async def test_flat_exit_closes_reservation_and_cancels_open_sibling_protection():
    now_ms = int(time.time() * 1000)
    ledger = FlatExitLedger(_entry_row(now_ms))
    client = FlatExitClient(now_ms)
    service = DemoOrderService(client=client, risk_ledger=ledger)
    closed = []

    def reconcile_protection(*args, **kwargs):
        closed.append((args, kwargs))
        return {"status": "RECONCILED"}

    def close_confirmed(key, *, net_pnl, now_ms=None, require_exit_allocations=False):
        assert key == "entry-a"
        assert require_exit_allocations is True
        assert net_pnl == pytest.approx(2.3)
        return {"idempotency_key": key, "status": "CLOSED"}

    service.reconcile_protection = reconcile_protection
    service.close_position_confirmed = close_confirmed

    result = await service._reconcile_external_flattened_position(
        _entry_row(now_ms), now_ms=now_ms
    )

    assert result["status"] == "CLOSED"
    assert result["exchange_position_flat"] is True
    assert result["exit_trade_count"] == 1
    assert ledger.exit_events[0]["trade_id"] == "2"
    assert client.cancelled == ["entry_STOP"]
    assert len(closed) == 2
    assert result["closed_reservations"][0]["status"] == "CLOSED"


@pytest.mark.asyncio
async def test_protection_submit_reuses_preverified_one_way_mode_without_extra_rest_read():
    client = BinanceDemoClient()
    mode_reads = []

    async def unexpected_mode_read():
        mode_reads.append(True)
        raise AssertionError("position mode was already verified by execution preflight")

    async def signed_request(method, path, params):
        assert method == "POST"
        assert path == "/fapi/v1/algoOrder"
        assert params["type"] == "TAKE_PROFIT_MARKET"
        return {
            "algoId": 7001,
            "algoStatus": "NEW",
            "orderType": "TAKE_PROFIT_MARKET",
            "triggerPrice": "105",
            "symbol": "BTCUSDT",
            "side": "SELL",
        }

    client.get_position_mode = unexpected_mode_read
    client._signed_request = signed_request
    try:
        result = await client.place_take_profit(
            symbol="BTCUSDT", side="SELL", position_side="LONG",
            entry_price=100, stop_price=105, client_order_id="entry_TAKE",
            position_mode_verified=True,
        )
    finally:
        await client.close()

    assert result["orderId"] == 7001
    assert result["status"] == "NEW"
    assert mode_reads == []
