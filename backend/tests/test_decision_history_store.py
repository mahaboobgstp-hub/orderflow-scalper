import time
import app.services.decision_history_store as store


def test_decision_snapshot_round_trip_and_filter(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "DB_PATH", str(tmp_path / "decision-test.sqlite3"))
    monkeypatch.setattr(store, "_initialized", False)
    now = int(time.time() * 1000)
    store.record_decision({
        "decision_id": "decision-1",
        "evaluated_at_ms": now,
        "symbol": "BTCUSDT",
        "decision": "BUY",
        "side": "LONG",
        "score": 88,
        "layers": {"order_book_imbalance": {"status": "PASS", "score": 90}},
        "reasons": ["test evidence"],
        "demo_execution": {"status": "PENDING"},
    })
    # Pending entries remain stored internally but are hidden from the user-facing history.
    assert store.list_decisions(start_ms=now-1000, end_ms=now+1000, symbol="BTCUSDT") == []
    store.update_decision_execution("decision-1", {"status": "FILLED", "entry_order_id": "12345"})
    rows = store.list_decisions(start_ms=now-1000, end_ms=now+1000, symbol="BTCUSDT")
    assert len(rows) == 1
    assert rows[0]["decision_id"] == "decision-1"
    snapshot = store.get_decision("decision-1")
    assert snapshot["layers"]["order_book_imbalance"]["score"] == 90


def test_decision_history_status_reports_ephemeral_retention(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "DB_PATH", str(tmp_path / "decision-status.sqlite3"))
    monkeypatch.setattr(store, "_initialized", False)
    status = store.store_status()
    assert status["retention_hours"] == 72
    assert status["persistent_disk"] is False
    assert status["durability"] == "BEST_EFFORT_UNTIL_RENDER_RESTART_OR_REDEPLOY"


def test_exact_entry_order_links_to_decision_and_rejects_symbol_only_match(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "DB_PATH", str(tmp_path / "decision-link.sqlite3"))
    monkeypatch.setattr(store, "_initialized", False)
    now = int(time.time() * 1000)
    store.record_decision({
        "decision_id": "decision-linked",
        "evaluated_at_ms": now,
        "symbol": "ETHUSDT",
        "decision": "BUY",
        "side": "BUY",
        "score": 91,
        "demo_execution": {"status": "FILLED"},
    })
    store.update_decision_execution("decision-linked", {
        "status": "PROTECTED_DEMO_POSITION",
        "execution": {"entry_order_id": "987654321"},
    })
    match = store.find_decision_by_entry_order("987654321", symbol="ETHUSDT", side="LONG")
    assert match is not None
    assert match["decision_id"] == "decision-linked"
    assert store.find_decision_by_entry_order("111111111", symbol="ETHUSDT", side="LONG") is None
    assert store.find_decision_by_entry_order("987654321", symbol="BTCUSDT", side="LONG") is None
