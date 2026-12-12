import pytest

from app.execution.binance_environment import BinanceEnvironmentConfig, BinanceExecutionEnvironment
from app.execution.binance_live_client import BinanceLiveClient, BinanceLiveError
from app.execution.binance_user_data_monitor import BinanceLiveUserDataMonitor
from app.market_data.backend_stream import BinanceOrderBookStream
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
from app.services.coin_scanner import CoinMarketScanner
from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


class FakeLiveClient:
    def __init__(self):
        self.base_url = "https://demo-fapi.binance.com"
        self.api_key = "demo"
        self.api_secret = "demo"

    async def get_account(self):
        return {"canTrade": True}

    async def place_market_order(self, **kwargs):
        return {"orderId": 123}

    async def close_position_market_order(self, **kwargs):
        return {"orderId": 456, "reduceOnly": True}

    async def place_stop_loss(self, **kwargs):
        return {"algoId": 789, "closePosition": True}


def config(enabled=False):
    return BinanceEnvironmentConfig(
        environment=BinanceExecutionEnvironment.LIVE,
        base_url="https://fapi.binance.com",
        api_key="live-key",
        api_secret="live-secret",
        execution_enabled=enabled,
        server_execution_requested=enabled,
        router_certified=enabled,
        schema_isolation_certified=enabled,
    )


@pytest.mark.asyncio
async def test_live_read_only_account_preflight_is_allowed_when_execution_disabled():
    client = BinanceLiveClient(config=config(False), client_factory=FakeLiveClient)
    assert await client.get_account() == {"canTrade": True}


@pytest.mark.asyncio
async def test_live_order_mutation_is_blocked_at_adapter_when_server_flag_off():
    client = BinanceLiveClient(config=config(False), client_factory=FakeLiveClient)
    with pytest.raises(BinanceLiveError, match="disabled by the server"):
        await client.place_market_order(symbol="BTCUSDT", side="BUY", quantity="0.001")


@pytest.mark.asyncio
async def test_live_order_mutation_requires_server_flag_even_with_live_credentials():
    client = BinanceLiveClient(config=config(True), client_factory=FakeLiveClient)
    assert await client.place_market_order(symbol="BTCUSDT", side="BUY", quantity="0.001") == {"orderId": 123}


def test_live_private_stream_is_bound_to_official_host_and_valid_listen_key():
    monitor = BinanceLiveUserDataMonitor(
        client=object(), on_event=None, on_disconnect=None
    )
    assert monitor._live_stream_url_builder("A" * 24) == "wss://fstream.binance.com/ws/" + "A" * 24
    with pytest.raises(RuntimeError, match="Invalid Binance Live listenKey"):
        monitor._live_stream_url_builder("bad/key")


def test_market_data_stream_accepts_only_matching_official_endpoint_pairs():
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
async def test_feeder_switches_endpoints_without_changing_its_identity():
    feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
    identity = id(feeder)
    assert feeder.environment == "DEMO"
    await feeder.set_environment("LIVE")
    assert id(feeder) == identity
    assert feeder.environment == "LIVE"
    assert feeder.rest_base_url == "https://fapi.binance.com"
    assert feeder.websocket_base_url == "wss://fstream.binance.com"
    await feeder.set_environment("DEMO")
    assert feeder.environment == "DEMO"


def test_scanner_uses_demo_by_default_and_validates_live_host():
    assert CoinMarketScanner().base_url == "https://demo-fapi.binance.com"
    assert CoinMarketScanner(base_url="https://fapi.binance.com").base_url == "https://fapi.binance.com"
    with pytest.raises(ValueError, match="Unsupported Binance USD-M Futures"):
        CoinMarketScanner(base_url="https://attacker.example")



def test_autonomous_live_router_is_uncertified_and_fail_closed_by_default():
    runtime = AutonomousPaperRuntime(
        scanner=object(),
        paper_engine=object(),
        config={
            "execution_environment": "BINANCE_FUTURES_LIVE",
            "entry_mode": "AUTONOMOUS_LIVE",
            "live_auto_execution_enabled": True,
            "exchange_enabled": {"binance": True},
        },
        watchlist=[],
        live_execution_callback=lambda candidate, config: None,
        live_account_provider=lambda: None,
        live_risk_engine=object(),
    )
    runtime.live_execution_server_enabled = True
    runtime.live_risk_storage_ready = True
    runtime.live_risk_ledger = type("Ledger", (), {"kill_switch_status": lambda self: {"active": False}})()
    runtime.live_risk_reconciliation = {"complete": True}
    runtime.live_user_stream_monitor = type("Monitor", (), {"connected": True})()
    readiness = runtime._automatic_live_execution_readiness()
    assert runtime.live_execution_router_ready is False
    assert readiness["enabled"] is False
    assert "LIVE_EXECUTION_ROUTER_NOT_CERTIFIED" in readiness["blockers"]



def test_live_adapter_does_not_expose_private_signing_primitive():
    client = BinanceLiveClient(config=config(False), client_factory=FakeLiveClient)
    with pytest.raises(AttributeError):
        getattr(client, "_signed_request")
    with pytest.raises(AttributeError):
        getattr(client, "_client")
    assert client.api_key == "CONFIGURED"
    assert client.api_secret == "CONFIGURED"



@pytest.mark.asyncio
async def test_live_protective_and_reduce_only_exit_actions_remain_available_when_entries_disabled():
    client = BinanceLiveClient(config=config(False), client_factory=FakeLiveClient)
    assert await client.place_stop_loss(symbol="BTCUSDT", side="SELL", position_side="LONG", entry_price=100, stop_price=99, client_order_id="sl_test") == {"algoId": 789, "closePosition": True}
    assert await client.close_position_market_order(symbol="BTCUSDT", position_side="LONG", side="SELL", quantity=0.001, client_order_id="close_test") == {"orderId": 456, "reduceOnly": True}



@pytest.mark.asyncio
async def test_live_private_stream_dispatches_order_events_then_reconciles():
    events = []
    reconciliations = []

    async def on_event(event):
        events.append(event["e"])

    async def on_reconcile(reason):
        reconciliations.append(reason)

    monitor = BinanceLiveUserDataMonitor(
        client=object(), on_event=on_event, on_reconcile=on_reconcile
    )
    await monitor._handle_event({"e": "ORDER_TRADE_UPDATE", "E": 123})
    await monitor._handle_event({"e": "ACCOUNT_UPDATE", "E": 124})
    await monitor._handle_event({"e": "ALGO_UPDATE", "E": 125})
    await monitor._handle_event({"e": "ACCOUNT_CONFIG_UPDATE", "E": 126})

    assert events == ["ORDER_TRADE_UPDATE"]
    assert reconciliations == [
        "LIVE_PRIVATE_ORDER_TRADE_UPDATE",
        "LIVE_PRIVATE_ACCOUNT_UPDATE",
        "LIVE_PRIVATE_ALGO_UPDATE",
        "LIVE_PRIVATE_ACCOUNT_CONFIG_UPDATE",
    ]



def test_shared_order_service_reports_live_environment_for_live_adapter():
    from app.execution.order_service import DemoOrderService

    client = BinanceLiveClient(config=config(False), client_factory=FakeLiveClient)
    service = DemoOrderService(client=client, risk_ledger=object())
    assert service.mode_label == "BINANCE_FUTURES_LIVE"


def test_direct_live_config_cannot_bypass_schema_isolation_flag():
    live_config = BinanceEnvironmentConfig(
        environment=BinanceExecutionEnvironment.LIVE,
        base_url="https://fapi.binance.com",
        api_key="live-key",
        api_secret="live-secret",
        execution_enabled=True,
        server_execution_requested=True,
        router_certified=True,
        schema_isolation_certified=False,
    )
    assert live_config.execution_enabled is False
