from decimal import Decimal

from app.execution.order_service import DemoOrderService


def test_exchange_only_flow_position_is_not_called_a_ledger_quantity_mismatch():
    classify = DemoOrderService._classify_exchange_reservation_presence

    assert classify(Decimal("-140934"), Decimal("0")) == "EXCHANGE_ONLY"


def test_stage6_reservation_without_exchange_position_remains_visible():
    classify = DemoOrderService._classify_exchange_reservation_presence

    assert classify(Decimal("0"), Decimal("140934")) == "RESERVATION_ONLY"


def test_stage6_matching_and_mismatched_reservations_are_distinguished():
    classify = DemoOrderService._classify_exchange_reservation_presence

    assert classify(Decimal("100"), Decimal("100")) == "MATCHED"
    assert classify(Decimal("-100"), Decimal("100")) == "QUANTITY_MISMATCH"
    assert classify(Decimal("0"), Decimal("0")) == "BOTH_FLAT"
