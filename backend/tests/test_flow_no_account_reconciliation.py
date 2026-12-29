from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_runtime_has_no_account_wide_reconciliation_worker_or_startup_protection_gate():
    source = (ROOT / "app" / "main.py").read_text(encoding="utf-8")

    assert "reconcile_account_snapshot" not in source
    assert "run_unknown_protection_recovery" not in source
    assert "reconcile_unknown_protections" not in source
    assert "STARTUP_UNPROTECTED_RESERVATION" not in source
    assert "demo_account_reconciliation" not in source


def test_demo_order_service_has_no_account_wide_or_flow_protection_reconciliation_api():
    source = (ROOT / "app" / "execution" / "order_service.py").read_text(encoding="utf-8")

    assert "async def reconcile_account_snapshot" not in source
    assert "EXCHANGE_POSITION_NOT_IN_STAGE6_RESERVATIONS" not in source
    assert "DEMO_ACCOUNT_RECONCILIATION" not in source
