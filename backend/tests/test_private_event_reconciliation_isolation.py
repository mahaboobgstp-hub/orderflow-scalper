from pathlib import Path


def test_private_order_event_callback_does_not_run_account_wide_reconciliation():
    source = (Path(__file__).parents[1] / "app" / "main.py").read_text(encoding="utf-8")
    start = source.index("    async def process_private_order_event(event: dict):")
    end = source.index("\n\n    app.state.binance_user_data_monitor", start)
    callback = source[start:end]

    assert "process_private_order_event(event)" in callback
    assert "reconcile_account_snapshot" not in callback
    assert "account_snapshot=SKIPPED" in callback
    assert "flow_reconciliation=BINANCE_SYMBOL_SCOPED" in callback
