import pytest

from app.market_data.order_flow_monitor import OrderFlowMonitor


@pytest.mark.asyncio
async def test_entry_observation_uses_feed_status_after_book_snapshot():
    class Stream:
        def __init__(self):
            self.status_calls = 0

        async def get_order_book(self, depth=10):
            return {
                "last_update_id": 123,
                "bids": [[99.9, 10.0]],
                "asks": [[100.1, 12.0]],
            }

        async def get_status(self):
            self.status_calls += 1
            # Model a depth update arriving between the old status-first read
            # and the book read. The status after the book is healthy.
            return {
                "last_update_id": 123,
                "stale": False,
                "healthy": True,
                "connected": True,
                "synchronized": True,
            }

    monitor = OrderFlowMonitor()
    stream = Stream()
    monitor._streams["demo"] = stream
    monitor._symbols["demo"] = "BTCUSDT"
    monitor._trades["demo"] = []

    async def already_selected(_environment, _symbol):
        return {}
    monitor.select = already_selected

    observation = await monitor.entry_observation("demo", "BTCUSDT")

    assert observation["book_ready"] is True
    assert observation["feed"]["stale"] is False
    assert stream.status_calls == 1


@pytest.mark.asyncio
async def test_snapshot_returns_all_trades_in_the_15_second_window_and_reads_status_after_book():
    class Stream:
        def __init__(self):
            self.calls = []

        async def get_order_book(self, depth=1000):
            self.calls.append("book")
            return {
                "bids": [[99.9, 10.0]],
                "asks": [[100.1, 12.0]],
                "last_update_id": 123,
            }

        async def get_status(self):
            self.calls.append("status")
            return {"stale": False, "healthy": True, "connected": True}

    monitor = OrderFlowMonitor()
    stream = Stream()
    monitor._streams["demo"] = stream
    monitor._symbols["demo"] = "BTCUSDT"
    now = __import__("time").time_ns() // 1_000_000
    monitor._trades["demo"] = [
        {"price": 100.0, "quantity": 1.0, "quote_quantity": 100.0,
         "aggressor": "BUY", "timestamp_ms": now - 1000 - i, "trade_id": i}
        for i in range(60)
    ]

    async def already_selected(_environment, _symbol):
        return {}

    monitor.select = already_selected
    result = await monitor.snapshot("demo", "BTCUSDT")

    assert len(result["recent_trades"]) == 60
    assert stream.calls == ["book", "status"]
