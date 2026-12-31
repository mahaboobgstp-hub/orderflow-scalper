import pytest

from app.market_data.order_flow_monitor import ENVIRONMENTS, OrderFlowMonitor


def test_demo_and_live_use_separate_binance_futures_endpoints():
    assert ENVIRONMENTS["demo"]["rest"] == "https://demo-fapi.binance.com"
    assert ENVIRONMENTS["demo"]["ws"] == "wss://demo-fstream.binance.com"
    assert ENVIRONMENTS["live"]["rest"] == "https://fapi.binance.com"
    assert ENVIRONMENTS["live"]["ws"] == "wss://fstream.binance.com"
    assert ENVIRONMENTS["demo"]["rest"] != ENVIRONMENTS["live"]["rest"]


def test_depth_metrics_uses_requested_number_of_levels_and_notional():
    book = {
        "bids": [[100.0, 2.0], [99.0, 3.0], [98.0, 4.0]],
        "asks": [[101.0, 1.0], [102.0, 2.0], [103.0, 3.0]],
    }
    top_two = OrderFlowMonitor._depth_metrics(book, 2)
    assert top_two["bid_levels"] == 2
    assert top_two["ask_levels"] == 2
    assert top_two["bid_quantity"] == 5.0
    assert top_two["ask_quantity"] == 3.0
    assert top_two["bid_notional_usdt"] == 497.0
    assert top_two["ask_notional_usdt"] == 305.0
    assert top_two["imbalance_pct"] == pytest.approx(25.0)


def test_depth_metrics_does_not_invent_missing_levels():
    book = {"bids": [[10.0, 1.0]], "asks": [[11.0, 1.0]]}
    metrics = OrderFlowMonitor._depth_metrics(book, 1000)
    assert metrics["levels_requested"] == 1000
    assert metrics["bid_levels"] == 1
    assert metrics["ask_levels"] == 1
    assert metrics["imbalance_pct"] == 0.0



@pytest.mark.asyncio
async def test_monitor_builds_bounded_250ms_ohlc_and_aggressor_flow_samples(monkeypatch):
    from app.market_data import order_flow_monitor as module

    captured = {}

    class FakeStream:
        def __init__(self, **kwargs):
            captured["on_trade"] = kwargs["on_trade"]

        async def start(self):
            return None

        async def get_status(self):
            return {"healthy": True}

        async def stop(self):
            return None

    monkeypatch.setattr(module, "BinanceOrderBookStream", FakeStream)
    monitor = OrderFlowMonitor()
    await monitor.select("demo", "BTCUSDT")

    on_trade = captured["on_trade"]
    on_trade({"p": "100.0", "q": "1.0", "T": 1000, "m": False})
    on_trade({"p": "100.1", "q": "2.0", "T": 1100, "m": True})
    on_trade({"p": "100.2", "q": "1.0", "T": 1250, "m": False})

    rows = list(monitor._price_samples["demo"])
    assert len(rows) == 2
    assert rows[0]["timestamp_ms"] == 1000
    assert rows[0]["open"] == 100.0
    assert rows[0]["high"] == 100.1
    assert rows[0]["low"] == 100.0
    assert rows[0]["close"] == 100.1
    assert rows[0]["buy_quote_usdt"] == 100.0
    assert rows[0]["sell_quote_usdt"] == pytest.approx(200.2)
    assert rows[0]["trade_count"] == 2
    assert rows[1]["timestamp_ms"] == 1250
    assert rows[1]["close"] == 100.2
