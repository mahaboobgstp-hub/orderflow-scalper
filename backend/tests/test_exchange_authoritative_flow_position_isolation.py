from app.execution.order_service import DemoOrderService


def test_account_and_protective_reconciliation_apis_are_retired():
    assert not hasattr(DemoOrderService, "reconcile_account_snapshot")
    assert not hasattr(DemoOrderService, "reconcile_unknown_protections")
    assert not hasattr(DemoOrderService, "_classify_exchange_reservation_presence")
