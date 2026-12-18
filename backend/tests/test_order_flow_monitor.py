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
