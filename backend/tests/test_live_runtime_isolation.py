from app.execution.risk_ledger import SQLiteRiskLedger


def test_live_and_demo_risk_ledgers_have_independent_kill_switches(tmp_path):
    demo = SQLiteRiskLedger(str(tmp_path / "demo-risk.sqlite3"))
    live = SQLiteRiskLedger(str(tmp_path / "live-risk.sqlite3"))
    try:
        assert demo.kill_switch_status()["active"] is True
        assert live.kill_switch_status()["active"] is True
        live.set_kill_switch(False, "LIVE_TEST_ONLY")
        assert live.kill_switch_status()["active"] is False
        assert demo.kill_switch_status()["active"] is True
    finally:
        pass


def test_live_risk_ledger_path_is_not_the_demo_default(tmp_path, monkeypatch):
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
