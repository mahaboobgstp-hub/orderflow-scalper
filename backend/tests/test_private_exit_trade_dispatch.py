import time

import pytest

from app.execution.order_service import DemoOrderService, OrderRejected


class FakeLedger:
    def __init__(self, rows):
        self.rows = rows
        self.exits = []

    def get_open_positions(self):
        return self.rows

    def record_exit_trade(self, **kwargs):
        self.exits.append(kwargs)
        return {"trade_id": kwargs["trade_id"], "idempotent_replay": False}


class FakeBinanceClient:
    def __init__(self, trades):
        self.trades = trades
        self.calls = []

    async def get_user_trades(self, **kwargs):
        self.calls.append(kwargs)
        return self.trades

    async def get_position_risk(self, **kwargs):
        return [{"symbol": "BTCUSDT", "positionAmt": "0.75"}]


def _row(now_ms):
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


def _trade(trade_id, order_id, buyer, qty, now_ms):
    return {
        "id": trade_id,
        "orderId": order_id,
        "buyer": buyer,
        "positionSide": "BOTH",
        "qty": str(qty),
        "price": "100",
        "time": now_ms,
        "realizedPnl": "2.5",
        "commission": "0.1",
    }


@pytest.mark.asyncio
async def test_private_exit_event_uses_authoritative_history_and_allocates_by_trade_id():
    now_ms = int(time.time() * 1000)
    ledger = FakeLedger([_row(now_ms)])
    client = FakeBinanceClient([
        _trade(1, 100, True, 1.0, now_ms - 5000),
        _trade(2, 200, False, 0.25, now_ms - 1000),
    ])
    service = DemoOrderService(client=client, risk_ledger=ledger)

    result = await service.process_exit_trade_event({
        "e": "ORDER_TRADE_UPDATE",
        "o": {"s": "BTCUSDT", "i": 200, "c": "exit-client"},
    })

    assert result["status"] == "RECONCILED"
    assert result["exit_trade_count"] == 1
    assert ledger.exits[0]["trade_id"] == "2"
    assert ledger.exits[0]["quantity"] == pytest.approx(0.25)
    assert ledger.exits[0]["history_complete"] is True
    assert client.calls[0]["limit"] == 1000


@pytest.mark.asyncio
async def test_private_exit_event_fails_closed_on_truncated_trade_history():
    now_ms = int(time.time() * 1000)
    ledger = FakeLedger([_row(now_ms)])
    client = FakeBinanceClient([{}] * 1000)
    service = DemoOrderService(client=client, risk_ledger=ledger)

    with pytest.raises(OrderRejected, match="missing, malformed, or truncated"):
        await service.process_exit_trade_event({
            "e": "ORDER_TRADE_UPDATE",
            "o": {"s": "BTCUSDT", "i": 200, "c": "exit-client"},
        })

    assert ledger.exits == []


@pytest.mark.asyncio
async def test_private_order_dispatch_routes_unmatched_entry_event_to_exit_reconciliation():
    now_ms = int(time.time() * 1000)
    ledger = FakeLedger([_row(now_ms)])
    client = FakeBinanceClient([
        _trade(1, 100, True, 1.0, now_ms - 5000),
        _trade(2, 200, False, 0.5, now_ms - 1000),
    ])
    service = DemoOrderService(client=client, risk_ledger=ledger)

    result = await service.process_private_order_event({
        "e": "ORDER_TRADE_UPDATE",
        "o": {"s": "BTCUSDT", "i": 200, "c": "exit-client"},
    })

    assert result["entry"]["status"] == "IGNORED"
    assert result["exit"]["status"] == "RECONCILED"
    assert ledger.exits[0]["trade_id"] == "2"



@pytest.mark.asyncio
async def test_repeated_partial_exit_event_replays_full_history_against_original_filled_quantity():
    now_ms = int(time.time() * 1000)
    row = _row(now_ms)
    row["remaining_quantity"] = 0.75
    ledger = FakeLedger([row])

    class PartiallyReducedClient(FakeBinanceClient):
        async def get_position_risk(self, **kwargs):
            return [{"symbol": "BTCUSDT", "positionAmt": "0.5"}]

    client = PartiallyReducedClient([
        _trade(1, 100, True, 1.0, now_ms - 9000),
        _trade(2, 200, False, 0.25, now_ms - 5000),
        _trade(3, 201, False, 0.25, now_ms - 1000),
    ])
    service = DemoOrderService(client=client, risk_ledger=ledger)

    result = await service.process_exit_trade_event({
        "e": "ORDER_TRADE_UPDATE",
        "o": {"s": "BTCUSDT", "i": 201, "c": "exit-client-2"},
    })

    assert result["status"] == "RECONCILED"
    assert result["exit_trade_count"] == 2
    assert [item["trade_id"] for item in ledger.exits] == ["2", "3"]
