import pytest

from app.market_data.backend_stream import BinanceOrderBookStream
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
from app.services.coin_scanner import CoinMarketScanner


def test_coin_scanner_defaults_to_demo_and_accepts_live_public_host():
    demo = CoinMarketScanner()
    live = CoinMarketScanner(base_url="https://fapi.binance.com")
    assert demo.base_url == "https://demo-fapi.binance.com"
    assert live.base_url == "https://fapi.binance.com"


@pytest.mark.parametrize(
    "base_url",
    [
        "http://fapi.binance.com",
        "https://demo-fapi.binance.com.attacker.example",
        "https://attacker.example",
        "https://fapi.binance.com:444",
        "https://demo-fapi.binance.com/path",
    ],
)
def test_coin_scanner_rejects_unsafe_or_unknown_market_hosts(base_url):
    with pytest.raises(ValueError, match="Unsupported Binance USD-M Futures"):
        CoinMarketScanner(base_url=base_url)


def test_order_book_stream_accepts_live_host_pair_only():
    live = BinanceOrderBookStream(
        symbol="BTCUSDT",
        rest_base_url="https://fapi.binance.com",
        websocket_base_url="wss://fstream.binance.com",
    )
    assert live.rest_base_url == "https://fapi.binance.com"
    assert live.websocket_base_url == "wss://fstream.binance.com"

    with pytest.raises(ValueError, match="Unsupported Binance Futures market-data"):
        BinanceOrderBookStream(
            symbol="BTCUSDT",
            rest_base_url="https://fapi.binance.com",
            websocket_base_url="wss://demo-fstream.binance.com",
        )


@pytest.mark.asyncio
async def test_feeder_environment_switch_keeps_demo_default_and_reuses_same_instance():
    feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
    assert feeder.environment == "DEMO"
    assert feeder.rest_base_url == "https://demo-fapi.binance.com"

    switched = await feeder.set_environment("LIVE")
    assert switched["environment"] == "LIVE"
    assert switched["restarted"] is True
    assert feeder.rest_base_url == "https://fapi.binance.com"
    assert feeder.websocket_base_url == "wss://fstream.binance.com"

    unchanged = await feeder.set_environment("LIVE")
    assert unchanged["restarted"] is False

    reverted = await feeder.set_environment("DEMO")
    assert reverted["environment"] == "DEMO"
    assert feeder.rest_base_url == "https://demo-fapi.binance.com"


@pytest.mark.asyncio
async def test_feeder_rejects_unknown_environment():
    feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
    with pytest.raises(ValueError, match="Unsupported Binance Futures feeder"):
        await feeder.set_environment("STAGING")



@pytest.mark.asyncio
async def test_environment_switch_clears_cached_binance_books_before_new_feed():
    from app.market_data.unified_engine import UnifiedMarketDataEngine

    engine = UnifiedMarketDataEngine()
    engine.process("binance", {
        "topic": "orderbook.BTCUSDT",
        "type": "snapshot",
        "data": {"s": "BTCUSDT", "b": [["100", "1"]], "a": [["101", "1"]], "u": 1},
    })
    assert engine.get_book("binance", "BTCUSDT") is not None

    feeder = MultiSymbolOrderBookFeeder(
        on_book=lambda book: None,
        on_environment_change=lambda selected: engine.clear_exchange("binance"),
    )
    await feeder.set_environment("LIVE")

    assert engine.get_book("binance", "BTCUSDT") is None
