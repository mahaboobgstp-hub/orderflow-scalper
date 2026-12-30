from app.api.trade_replay import _classify_exit_reason, _entry_protection_ids, _filter_replay_samples, _select_entry_protective_orders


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


def test_exit_reason_links_triggered_binance_algo_to_actual_market_fill():
    tp = _classify_exit_reason(
        {"type": "MARKET", "clientOrderId": "algo-triggered-market"},
        {"orderType": "TAKE_PROFIT_MARKET", "clientAlgoId": "pxtp123", "actualOrderId": "9001"},
    )
    sl = _classify_exit_reason(
        {"type": "MARKET", "clientOrderId": "algo-triggered-market"},
        {"orderType": "STOP_MARKET", "clientAlgoId": "pxsl123", "actualOrderId": "9002"},
    )
    assert tp["exit_reason"] == "TAKE_PROFIT"
    assert sl["exit_reason"] == "STOP_LOSS"
    assert tp["exit_reason_verified"] is True
    assert sl["exit_reason_verified"] is True


def test_exit_reason_distinguishes_momentum_and_protection_fallback():
    momentum = _classify_exit_reason({"type": "MARKET", "clientOrderId": "msv" + "a" * 24})
    fallback = _classify_exit_reason({"type": "MARKET", "clientOrderId": "pstfail_" + "b" * 20})
    emergency = _classify_exit_reason({"type": "MARKET", "clientOrderId": "emg" + "c" * 24})
    assert momentum["exit_reason"] == "MOMENTUM_SURVIVAL_MARKET_EXIT"
    assert fallback["exit_reason"] == "PROTECTION_FAILURE_FALLBACK"
    assert emergency["exit_reason"] == "PROTECTION_FAILURE_FALLBACK"

def test_exit_reason_does_not_guess_unidentified_market_close():
    result = _classify_exit_reason({"type": "MARKET", "clientOrderId": "manual_close_123"})
    assert result["exit_reason"] == "UNVERIFIED"
    assert result["exit_reason_verified"] is False


def test_momentum_exit_reason_exposes_trigger_subtype_and_profit_protection():
    from app.api.trade_replay import _classify_exit_reason
    critical = _classify_exit_reason(
        {"type": "MARKET", "clientOrderId": "msvMC" + "a" * 24},
        side="LONG", entry_price=100.0, exit_price=101.0,
    )
    persistent = _classify_exit_reason(
        {"type": "MARKET", "clientOrderId": "msvMP" + "b" * 24},
        side="SHORT", entry_price=100.0, exit_price=99.0,
    )
    assert critical["exit_reason"] == "MOMENTUM_SURVIVAL_MARKET_EXIT"
    assert "Critical adverse momentum probability" in critical["exit_reason_detail"]
    assert critical["exit_reason_motive"] == "PROTECT_FAVOURABLE_PNL"
    assert persistent["exit_reason_motive"] == "PROTECT_FAVOURABLE_PNL"


def test_emergency_close_is_never_classified_as_momentum_survival():
    from app.api.trade_replay import _classify_exit_reason
    result = _classify_exit_reason(
        {"type": "MARKET", "clientOrderId": "emg" + "c" * 24},
        side="LONG", entry_price=100.0, exit_price=99.0,
    )
    assert result["exit_reason"] == "PROTECTION_FAILURE_FALLBACK"
    assert result["exit_reason_verified"] is True
