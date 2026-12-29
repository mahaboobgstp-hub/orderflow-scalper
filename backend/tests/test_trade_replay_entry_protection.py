from app.api.trade_replay import _entry_protection_ids, _filter_replay_samples, _select_entry_protective_orders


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



def test_replay_samples_exclude_pre_entry_and_post_exit_prices():
    points = [
        {"time": 90, "price": 9.0},
        {"time": 100, "price": 10.0},
        {"time": 110, "price": 9.5},
        {"time": 120, "price": 10.5},
        {"time": 130, "price": 99.0},
    ]
    selected = _filter_replay_samples(points, entry_time=100, exit_time=120)
    assert [point["time"] for point in selected] == [100, 110, 120]
    assert max(point["price"] for point in selected) == 10.5


def test_replay_samples_are_sorted_by_exchange_timestamp():
    points = [{"time": 120, "price": 12.0}, {"time": 100, "price": 10.0}]
    selected = _filter_replay_samples(points, entry_time=100, exit_time=120)
    assert [point["time"] for point in selected] == [100, 120]


def test_protective_order_replay_exposes_trigger_metadata():
    ids = _entry_protection_ids("entry-1001", "MAGMAUSDT", "LONG")
    stop_id = next(x for x in ids if x.startswith("pxsl"))
    rows = [{
        "clientAlgoId": stop_id, "orderType": "STOP_MARKET",
        "triggerPrice": "1.551170", "algoStatus": "FINISHED",
        "algoId": 123, "createTime": 100, "triggerTime": 125,
        "workingType": "MARK_PRICE",
    }]
    selected = _select_entry_protective_orders(
        rows, entry_order_id="entry-1001", symbol="MAGMAUSDT",
        side="LONG", exit_time=200,
    )
    assert selected[0]["trigger_time"] == 125
    assert selected[0]["working_type"] == "MARK_PRICE"
