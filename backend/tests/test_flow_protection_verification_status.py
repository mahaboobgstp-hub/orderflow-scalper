from pathlib import Path


def test_flow_monitor_reports_protection_verification_not_reconciliation():
    source = (
        Path(__file__).resolve().parents[1]
        / "app/execution/independent_flow_engine.py"
    ).read_text()
    start = source.index("async def _manage_open_position")
    end = source.index("async def _sync_exchange_trailing_stop", start)
    monitor = source[start:end]

    assert "PROTECTION_VERIFICATION_FAILED_NO_RETRY" in monitor
    assert "PROTECTION_RECONCILIATION_REQUIRED" not in monitor
    assert "PAIR_RECONCILIATION_REQUIRED" not in monitor
    assert "_verify_exchange_paired_protection(exit_state)" not in monitor
    assert "_ensure_exchange_paired_protection" not in monitor
    assert "Flow will not retry or modify either order" in monitor
