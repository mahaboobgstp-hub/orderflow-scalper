from types import SimpleNamespace
from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder


def test_demo_remains_default_and_uses_only_demo_endpoints(monkeypatch):
    monkeypatch.setattr("app.execution.binance_demo_client.settings", SimpleNamespace(binance_api_key="demo-key", binance_api_secret="demo-secret", binance_base_url="https://demo-fapi.binance.com", binance_live_api_key="", binance_live_api_secret="", binance_live_base_url="https://fapi.binance.com"))
    client = BinanceDemoClient()
    assert client.environment == "demo"
    assert client.base_url == "https://demo-fapi.binance.com"
    assert client.websocket_base_url == "wss://demo-fstream.binance.com"
    assert client.api_key == "demo-key"
    assert client.api_secret == "demo-secret"


def test_live_client_uses_live_credentials_and_canonical_endpoints(monkeypatch):
    monkeypatch.setattr("app.execution.binance_demo_client.settings", SimpleNamespace(binance_api_key="", binance_api_secret="", binance_base_url="https://demo-fapi.binance.com", binance_live_api_key="live-key", binance_live_api_secret="live-secret", binance_live_base_url="https://fapi.binance.com"))
    client = BinanceDemoClient(environment="live")
    assert client.environment == "live"
    assert client.base_url == "https://fapi.binance.com"
    assert client.websocket_base_url == "wss://fstream.binance.com"
    assert client.api_key == "live-key"
    assert client.api_secret == "live-secret"


def test_live_client_rejects_demo_or_untrusted_rest_host():
    for url in (
        "https://demo-fapi.binance.com",
        "https://evil.example",
        "http://fapi.binance.com",
        "https://fapi.binance.com:443",
    ):
        try:
            BinanceDemoClient(base_url=url, environment="live")
        except BinanceDemoError:
            pass
        else:
            raise AssertionError(f"Untrusted Live REST URL was accepted: {url}")


def test_user_stream_url_is_environment_specific():
    demo = BinanceDemoClient()
    live = BinanceDemoClient(environment="live")
    listen_key = "a" * 32
    assert demo.get_user_data_stream_url(listen_key) == (
        "wss://demo-fstream.binance.com/ws/" + listen_key
    )
    assert live.get_user_data_stream_url(listen_key) == (
        "wss://fstream.binance.com/ws/" + listen_key
    )


def test_multi_symbol_feeder_defaults_to_demo_and_can_target_live():
    async def noop(_):
        return None
    demo = MultiSymbolOrderBookFeeder(on_book=noop)
    live = MultiSymbolOrderBookFeeder(on_book=noop, environment="live")
    assert demo.rest_base_url == "https://demo-fapi.binance.com"
    assert demo.websocket_base_url == "wss://demo-fstream.binance.com"
    assert live.rest_base_url == "https://fapi.binance.com"
    assert live.websocket_base_url == "wss://fstream.binance.com"
