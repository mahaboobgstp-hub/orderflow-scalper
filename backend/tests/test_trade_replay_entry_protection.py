from app.api.trade_replay import _entry_protection_ids, _select_entry_protective_orders


def test_replay_protection_is_scoped_to_exact_entry_and_has_at_most_two_lines():
    selected_ids = _entry_protection_ids("entry-1001", "MAGMAUSDT", "LONG")
    unrelated_ids = _entry_protection_ids("entry-2002", "MAGMAUSDT", "LONG")
    rows = [
        {"clientAlgoId": next(x for x in selected_ids if x.startswith("pxsl")),
         "orderType": "STOP_MARKET", "triggerPrice": "1.373110",
         "algoStatus": "TRIGGERED", "algoId": 11, "createTime": 100},
        {"clientAlgoId": next(x for x in selected_ids if x.startswith("pxtp")),
         "orderType": "TAKE_PROFIT_MARKET", "triggerPrice": "1.391720",
         "algoStatus": "CANCELED", "algoId": 12, "createTime": 101},
        {"clientAlgoId": next(x for x in unrelated_ids if x.startswith("pxsl")),
         "orderType": "STOP_MARKET", "triggerPrice": "1.366530",
         "algoStatus": "TRIGGERED", "algoId": 21, "createTime": 102},
        {"clientAlgoId": next(x for x in unrelated_ids if x.startswith("pxtp")),
         "orderType": "TAKE_PROFIT_MARKET", "triggerPrice": "1.414340",
         "algoStatus": "CANCELED", "algoId": 22, "createTime": 103},
    ]

    selected = _select_entry_protective_orders(
        rows, entry_order_id="entry-1001", symbol="MAGMAUSDT",
        side="LONG", exit_time=200,
    )

    assert len(selected) == 2
    assert {item["price"] for item in selected} == {1.373110, 1.391720}
    assert {item["entry_order_id"] for item in selected} == {"entry-1001"}


def test_replay_protection_hides_orders_created_after_selected_exit():
    ids = _entry_protection_ids("entry-1001", "MAGMAUSDT", "LONG")
    rows = [{
        "clientAlgoId": next(x for x in ids if x.startswith("pxsl")),
        "orderType": "STOP_MARKET", "triggerPrice": "1.37",
        "algoStatus": "NEW", "algoId": 11, "createTime": 300,
    }]
    assert _select_entry_protective_orders(
        rows, entry_order_id="entry-1001", symbol="MAGMAUSDT",
        side="LONG", exit_time=200,
    ) == []


def test_replay_protection_does_not_cross_contaminate_opposite_side():
    ids = _entry_protection_ids("entry-1001", "MAGMAUSDT", "LONG")
    rows = [{
        "clientAlgoId": next(x for x in ids if x.startswith("pxsl")),
        "orderType": "STOP_MARKET", "triggerPrice": "1.37",
        "algoStatus": "TRIGGERED", "algoId": 11, "createTime": 100,
    }]
    assert _select_entry_protective_orders(
        rows, entry_order_id="entry-1001", symbol="MAGMAUSDT",
        side="SHORT", exit_time=200,
    ) == []
