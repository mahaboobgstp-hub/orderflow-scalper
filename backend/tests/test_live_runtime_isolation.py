from app.execution.risk_ledger import SQLiteRiskLedger


def test_live_and_demo_risk_ledgers_have_independent_kill_switches(tmp_path):
    demo = SQLiteRiskLedger(str(tmp_path / "demo-risk.sqlite3"))
    live = SQLiteRiskLedger(str(tmp_path / "live-risk.sqlite3"))
    assert demo.kill_switch_status()["active"] is True
    assert live.kill_switch_status()["active"] is True
    live.set_kill_switch(False, "LIVE_TEST_ONLY")
    assert live.kill_switch_status()["active"] is False
    assert demo.kill_switch_status()["active"] is True


def test_live_risk_ledger_path_is_not_the_demo_default(tmp_path):
    from app.execution.binance_demo_client import BinanceDemoClient
    from app.execution.order_service import DemoOrderService

    demo_ledger = SQLiteRiskLedger(str(tmp_path / "demo-risk.sqlite3"))
    live_ledger = SQLiteRiskLedger(str(tmp_path / "live-risk.sqlite3"))
    demo = DemoOrderService(client=BinanceDemoClient(), risk_ledger=demo_ledger)
    live = DemoOrderService(client=BinanceDemoClient(environment="live"), risk_ledger=live_ledger)
    assert demo.client.environment == "demo"
    assert live.client.environment == "live"
    assert demo.risk_ledger is not live.risk_ledger
    assert live.risk_ledger.db_path != demo.risk_ledger.db_path
    assert live.client.base_url == "https://fapi.binance.com"
    assert demo.client.base_url == "https://demo-fapi.binance.com"


def test_momentum_private_stream_url_follows_live_client_environment():
    from app.execution.binance_demo_client import BinanceDemoClient
    from app.momentum_survival_executor import _private_stream_url

    listen_key = "a" * 32
    demo = BinanceDemoClient()
    live = BinanceDemoClient(environment="live")
    assert _private_stream_url(demo, listen_key) == (
        "wss://demo-fstream.binance.com/ws/" + listen_key
    )
    assert _private_stream_url(live, listen_key) == (
        "wss://fstream.binance.com/ws/" + listen_key
    )


def test_momentum_private_stream_rejects_cross_environment_host():
    from app.momentum_survival_executor import _private_stream_url

    class LiveClient:
        environment = "live"
        websocket_base_url = "wss://fstream.binance.com"

        @staticmethod
        def get_user_data_stream_url(_listen_key):
            return "wss://demo-fstream.binance.com/ws/" + "a" * 32

    try:
        _private_stream_url(LiveClient(), "a" * 32)
    except RuntimeError as exc:
        assert "Unsafe Binance private user-stream host" in str(exc)
    else:
        raise AssertionError("Live Momentum Survival accepted a Demo private stream host")
