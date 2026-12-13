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
async def test_flat_private_exit_event_immediately_runs_symbol_scoped_reservation_close():
    now_ms = int(time.time() * 1000)
    row = _row(now_ms)
    row["remaining_quantity"] = 0.0
    ledger = FakeLedger([row])

    class FlatClient(FakeBinanceClient):
        async def get_position_risk(self, *, symbol=None):
            return []

    service = DemoOrderService(client=FlatClient([]), risk_ledger=ledger)
    calls = []

    async def close_symbol_reservations(reservation):
        calls.append(reservation["symbol"])
        return {
            "status": "CLOSED",
            "symbol": reservation["symbol"],
            "closed_reservations": [{"idempotency_key": reservation["idempotency_key"], "status": "CLOSED"}],
        }

    service._reconcile_external_flattened_position = close_symbol_reservations

    result = await service.process_private_order_event({
        "e": "ORDER_TRADE_UPDATE",
        "o": {"s": "BTCUSDT", "i": 200, "c": "exit-client"},
    })

    assert result["entry"]["status"] == "IGNORED"
    assert result["exit"]["status"] == "CLOSED"
    assert result["exit"]["trigger"] == "BINANCE_PRIVATE_ORDER_TRADE_UPDATE"
    assert result["exit"]["latency_target"] == "SECONDS"
    assert calls == ["BTCUSDT"]
