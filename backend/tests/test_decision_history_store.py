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
    })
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
