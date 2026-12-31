import time
import app.services.flow_entry_audit_store as store


def test_flow_entry_audit_round_trip_and_symbol_filter(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "DB_PATH", str(tmp_path / "flow-audit.sqlite3"))
    monkeypatch.setattr(store, "_ready", False)
    monkeypatch.setattr(store, "_last_write", {})
    now = int(time.time() * 1000)
    payload = {
        "evaluated_at_ms": now,
        "symbol": "BTCUSDT",
        "stage": "BASELINE_REJECTED",
        "rejection_reasons": ["BASELINE_SPREAD_ABOVE_12_BPS"],
        "baseline": {"spread_bps": 15.0, "maximum_spread_bps": 12.0},
    }
    assert store.record_flow_entry_audit(payload)
    rows = store.list_flow_entry_audits(
        start_ms=now - 1000, end_ms=now + 1000,
        symbol="BTCUSDT", limit=10)
    assert len(rows) == 1
    assert rows[0]["stage"] == "BASELINE_REJECTED"
    assert rows[0]["rejection_reasons"] == ["BASELINE_SPREAD_ABOVE_12_BPS"]
    assert store.list_flow_entry_audits(
        start_ms=now - 1000, end_ms=now + 1000,
        symbol="ETHUSDT", limit=10) == []


def test_flow_entry_audit_throttles_per_symbol(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "DB_PATH", str(tmp_path / "flow-audit.sqlite3"))
    monkeypatch.setattr(store, "_ready", False)
    monkeypatch.setattr(store, "_last_write", {})
    now = int(time.time() * 1000)
    payload = {"evaluated_at_ms": now, "symbol": "ETHUSDT",
               "stage": "BASELINE_REJECTED", "rejection_reasons": ["NO_SIGNAL"]}
    assert store.record_flow_entry_audit(payload)
    assert not store.record_flow_entry_audit({**payload, "evaluated_at_ms": now + 500})
