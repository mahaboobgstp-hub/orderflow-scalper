import pytest

from app.services.position_manager import PositionManager


def entry(side="BUY"):
    return {
        "simulation_id": "sim-63-position",
        "symbol": "BTCUSDT",
        "side": side,
        "status": "SIMULATED_FILL",
        "mode": "PAPER_ONLY",
        "quantity_filled": 2.0,
        "fill_price": 100.0,
        "fee": 0.08,
        "exchange_order_submission": False,
        "paper_order_submission": False,
    }


def protection(side="BUY"):
    return {
        "protection_id": "protect-64",
        "symbol": "BTCUSDT",
        "position_side": "LONG" if side == "BUY" else "SHORT",
        "quantity": 2.0,
        "entry_price": 100.0,
        "stop_loss_price": 99.0 if side == "BUY" else 101.0,
        "take_profit_price": 101.5 if side == "BUY" else 98.5,
        "status": "PLANNED",
        "mode": "PAPER_ONLY",
        "exchange_order_submission": False,
        "paper_order_submission": False,
    }


def quote(bid, ask, event=1000):
    return {"bid_price":bid,"ask_price":ask,"event_time_ms":event,
            "synchronized":True,"stale":False,"integrity_error":False}


def open_long(manager=None):
    manager = manager or PositionManager()
    result = manager.open_position(entry(), protection(), now_ms=1000)
    assert result["status"] == "OPENED_SIMULATED"
    return manager, result["position"]


def test_open_position_requires_stage63_fill_and_stage64_protection():
    manager = PositionManager()
    result = manager.open_position(entry(), protection(), now_ms=1000)
    assert result["position"]["remaining_quantity"] == 2
    assert result["position"]["status"] == "OPEN_SIMULATED"
    assert result["position"]["mode"] == "PAPER_ONLY"
    assert result["position"]["stop_loss_price"] == 99


def test_open_position_rejects_missing_or_mismatched_protection():
    manager = PositionManager()
    with pytest.raises(ValueError, match="complete Stage 6.4"):
        manager.open_position(entry(), {}, now_ms=1000)
    wrong = protection()
    wrong["quantity"] = 1
    with pytest.raises(ValueError, match="exactly match"):
        manager.open_position(entry(), wrong, now_ms=1000)


def test_long_break_even_and_trailing_stop_only_tighten():
    manager, opened = open_long()
    first = manager.mark("BTCUSDT", quote(101.19,101.21), now_ms=1000)
    p1 = first["position"]
    assert p1["break_even_active"] is True
    assert p1["trailing_active"] is True
    assert p1["stop_loss_price"] > 100.05
    tightened = p1["stop_loss_price"]

    second = manager.mark("BTCUSDT", quote(100.29,100.31), now_ms=1100)
    assert second["position"]["stop_loss_price"] >= tightened
    assert second["position"]["retracement_alert"] is True


def test_short_break_even_and_trailing_stop_only_tighten():
    manager = PositionManager()
    manager.open_position(entry("SELL"), protection("SELL"), now_ms=1000)
    first = manager.mark("BTCUSDT", quote(98.79,98.81), now_ms=1000)
    p1 = first["position"]
    assert p1["break_even_active"] is True
    assert p1["trailing_active"] is True
    assert p1["stop_loss_price"] < 99.95
    tightened = p1["stop_loss_price"]
    second = manager.mark("BTCUSDT", quote(99.69,99.71), now_ms=1100)
    assert second["position"]["stop_loss_price"] <= tightened
    assert second["position"]["retracement_alert"] is True


@pytest.mark.parametrize("q,expected", [
    ({"synchronized":False}, "synchronized"),
    ({"stale":True}, "synchronized"),
    ({"event_time_ms":-1000}, "stale or future"),
    ({"bid_price":102,"ask_price":101}, "bid/ask"),
])
def test_invalid_market_data_cannot_update_position(q,expected):
    manager,_ = open_long()
    data = quote(100,100.1)
    data.update(q)
    with pytest.raises(ValueError, match=expected):
        manager.mark("BTCUSDT",data,now_ms=1000)


def test_partial_exit_allocates_fees_and_updates_remaining_quantity():
    manager,_ = open_long()
    result = manager.apply_partial_exit("BTCUSDT",exit_id="partial-1",quantity=1,exit_price=101,now_ms=1100)
    assert result["status"] == "PARTIALLY_CLOSED"
    assert result["exit"]["gross_pnl"] == pytest.approx(1.0)
    assert result["exit"]["entry_fee_allocated"] == pytest.approx(0.04)
    assert result["exit"]["exit_fee"] == pytest.approx(0.0404)
    assert result["exit"]["net_pnl"] == pytest.approx(0.9196)
    assert result["position"]["remaining_quantity"] == 1
    assert result["position"]["closed_quantity"] == 1


def test_partial_exit_is_idempotent_and_conflicting_reuse_rejected():
    manager,_ = open_long()
    first = manager.apply_partial_exit("BTCUSDT",exit_id="same-exit",quantity=1,exit_price=101,now_ms=1100)
    second = manager.apply_partial_exit("BTCUSDT",exit_id="same-exit",quantity=1,exit_price=101,now_ms=1200)
    assert second["status"] == "UNCHANGED"
    assert second["position"]["remaining_quantity"] == first["position"]["remaining_quantity"]
    with pytest.raises(ValueError,match="conflicting data"):
        manager.apply_partial_exit("BTCUSDT",exit_id="same-exit",quantity=1,exit_price=102,now_ms=1300)


def test_overclose_is_rejected_and_full_exit_closes_position():
    manager,_ = open_long()
    with pytest.raises(ValueError,match="exceeds remaining"):
        manager.apply_partial_exit("BTCUSDT",exit_id="too-much",quantity=2.1,exit_price=101)
    manager.apply_partial_exit("BTCUSDT",exit_id="part-1",quantity=1,exit_price=101)
    final = manager.apply_partial_exit("BTCUSDT",exit_id="part-2",quantity=1,exit_price=102)
    assert final["status"] == "CLOSED_SIMULATED"
    assert final["position"]["remaining_quantity"] == 0
    assert final["position"]["closed_quantity"] == 2
    assert final["position"]["status"] == "CLOSED_SIMULATED"


def test_position_snapshot_restores_open_and_closed_state():
    manager,_ = open_long()
    manager.mark("BTCUSDT",quote(101.2,101.3),now_ms=1100)
    manager.apply_partial_exit("BTCUSDT",exit_id="snap-exit",quantity=0.5,exit_price=101.1,now_ms=1200)
    snapshot = manager.snapshot()
    restored = PositionManager()
    assert restored.restore(snapshot) is True
    assert restored.positions == manager.positions
    assert restored.status()["open_positions"] == 1
    assert restored.restore({"version":99,"mode":"PAPER_ONLY","positions":{}}) is False


def test_position_manager_status_has_no_execution_capability():
    status = PositionManager().status()
    assert status["stage"] == "6.5"
    assert status["exchange_order_submission"] is False
    assert status["paper_order_submission"] is False
    assert status["live_execution_enabled"] is False


class FakePositionStore:
    def __init__(self):
        self.rows = {}
        self.fail_save = False

    def load_simulated_positions(self):
        return list(self.rows.values())

    def save_simulated_position(self, position, *, expected_updated_ms=None):
        if self.fail_save:
            raise RuntimeError("postgres unavailable")
        current = self.rows.get(position["position_id"])
        if expected_updated_ms is not None and (
            current is None or current["updated_at_ms"] != expected_updated_ms
        ):
            raise RuntimeError("concurrent write")
        import copy
        self.rows[position["position_id"]] = copy.deepcopy(position)
        return True


def test_durable_store_restores_position_after_manager_restart():
    store = FakePositionStore()
    manager = PositionManager(store=store)
    manager.open_position(entry(),protection(),now_ms=1000)
    manager.mark("BTCUSDT",quote(101.2,101.3),now_ms=1100)

    restarted = PositionManager(store=store)
    assert restarted.positions["BTCUSDT"]["status"] == "OPEN_SIMULATED"
    assert restarted.positions["BTCUSDT"]["trailing_active"] is True
    assert restarted.positions["BTCUSDT"]["stop_loss_price"] == manager.positions["BTCUSDT"]["stop_loss_price"]
    assert restarted.status()["durable_storage_ready"] is True


def test_durable_persistence_failure_rolls_back_position_mutation():
    store = FakePositionStore()
    manager = PositionManager(store=store)
    manager.open_position(entry(),protection(),now_ms=1000)
    before = manager.positions["BTCUSDT"].copy()
    store.fail_save = True
    with pytest.raises(ValueError,match="persistence failed"):
        manager.mark("BTCUSDT",quote(101.2,101.3),now_ms=1100)
    assert manager.positions["BTCUSDT"] == before


def test_duplicate_position_open_is_idempotent_but_second_open_is_blocked():
    manager = PositionManager()
    first = manager.open_position(entry(),protection(),now_ms=1000)
    duplicate = manager.open_position(entry(),protection(),now_ms=1100)
    assert duplicate["status"] == "UNCHANGED"
    assert duplicate["position"]["position_id"] == first["position"]["position_id"]

    second_entry = entry()
    second_entry["simulation_id"] = "different-simulation"
    second_plan = protection()
    second_plan["protection_id"] = "different-protection"
    with pytest.raises(ValueError,match="already exists"):
        manager.open_position(second_entry,second_plan,now_ms=1200)


def test_two_manager_instances_refresh_shared_postgres_state_before_mutation():
    store = FakePositionStore()
    first = PositionManager(store=store)
    first.open_position(entry(),protection(),now_ms=1000)
    second = PositionManager(store=store)

    first.mark("BTCUSDT",quote(101.2,101.3),now_ms=1100)
    updated = second.mark("BTCUSDT",quote(101.4,101.5),now_ms=1200)
    assert updated["position"]["best_price"] == pytest.approx(101.45)
    assert updated["position"]["updated_at_ms"] > 1100
    assert store.rows[updated["position"]["position_id"]]["updated_at_ms"] == updated["position"]["updated_at_ms"]


def test_new_position_version_advances_past_prior_closed_snapshot_timestamp():
    store = FakePositionStore()
    old = {
        "position_id":"old-closed",
        "symbol":"BTCUSDT",
        "side":"LONG",
        "entry_price":100.0,
        "quantity":1.0,
        "remaining_quantity":0.0,
        "closed_quantity":1.0,
        "stop_loss_price":99.0,
        "take_profit_price":101.5,
        "entry_fee_total":0.04,
        "entry_fee_remaining":0.0,
        "realized_net_pnl":1.0,
        "best_price":101.0,
        "worst_price":99.0,
        "break_even_active":False,
        "trailing_active":False,
        "retracement_pct":0.0,
        "retracement_alert":False,
        "opened_at_ms":1000,
        "updated_at_ms":5000,
        "exit_events":[],
        "status":"CLOSED_SIMULATED",
        "mode":"PAPER_ONLY",
    }
    store.save_simulated_position(old)
    manager = PositionManager(store=store)
    opened = manager.open_position(entry(),protection(),now_ms=2000)
    assert opened["status"] == "OPENED_SIMULATED"
    assert opened["position"]["updated_at_ms"] == 5001
    marked = manager.mark("BTCUSDT",quote(101.2,101.3,event=5002),now_ms=5002)
    assert marked["status"] == "MARKED"
    assert marked["position"]["trailing_active"] is True
