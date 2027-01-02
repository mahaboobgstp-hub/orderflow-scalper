from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import protection_audit


def test_bulk_protection_audit_routes_require_control_token(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "audit-test-token")
    app = FastAPI()
    app.include_router(protection_audit.router)
    client = TestClient(app)
    assert client.post("/api/protection-audit/start").status_code == 401
    assert client.get("/api/protection-audit/status").status_code == 401
    assert client.get("/api/protection-audit/report").status_code == 401


def test_bulk_protection_audit_runs_and_exposes_report(monkeypatch, tmp_path):
    monkeypatch.setenv("CONTROL_API_TOKEN", "audit-test-token")
    monkeypatch.setenv("PROTECTION_AUDIT_OUTPUT", str(tmp_path / "audit.json"))

    async def fake_run_audit(resume_report=None, progress_callback=None):
        report = {
            "universe_count": 1,
            "symbols": [{"symbol": "BTCUSDT", "status": "PASS"}],
            "summary": {"completed": 1, "passed": 1, "failed_or_untestable": 0},
            "completed_at_utc": "2027-01-01T00:00:00Z",
        }
        if progress_callback:
            await progress_callback(report)
        return report

    monkeypatch.setattr(protection_audit, "run_audit", fake_run_audit)
    protection_audit._task = None
    protection_audit._state.update(status="IDLE", report=None, summary=None, error=None)
    app = FastAPI()
    app.include_router(protection_audit.router)
    client = TestClient(app)
    headers = {"x-control-token": "audit-test-token"}
    response = client.post("/api/protection-audit/start", headers=headers)
    assert response.status_code == 200
    assert response.json()["status"] == "STARTED"
    for _ in range(50):
        status = client.get("/api/protection-audit/status", headers=headers).json()
        if status["status"] in {"COMPLETED", "FAILED"}:
            break
        import time
        time.sleep(0.01)
    assert status["status"] == "COMPLETED"
    assert status["market_entries_submitted"] == 0
    assert status["symbols_processed"] == 1
    assert status["remaining"] == 0
    report = client.get("/api/protection-audit/report", headers=headers)
    assert report.status_code == 200
    assert report.json()["symbols"][0]["status"] == "PASS"

def test_single_symbol_protection_check_is_authenticated_and_filtered(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "audit-test-token")
    calls = []

    async def fake_run_audit(resume_report=None, progress_callback=None, symbol_filter=None):
        calls.append(symbol_filter)
        return {
            "universe_count": 1,
            "symbols": [{"symbol": symbol_filter, "status": "PASS"}],
            "summary": {"completed": 1, "passed": 1, "failed_or_untestable": 0},
            "completed_at_utc": "2027-01-02T00:00:00Z",
        }

    monkeypatch.setattr(protection_audit, "run_audit", fake_run_audit)
    protection_audit._task = None
    protection_audit._state.update(status="IDLE", report=None, summary=None, error=None)
    app = FastAPI()
    app.include_router(protection_audit.router)
    client = TestClient(app)
    assert client.post("/api/protection-audit/check?symbol=BTCUSDT").status_code == 401
    response = client.post("/api/protection-audit/check?symbol=btcusdt", headers={"x-control-token": "audit-test-token"})
    assert response.status_code == 200
    import time
    for _ in range(50):
        status = client.get("/api/protection-audit/status", headers={"x-control-token": "audit-test-token"}).json()
        if status["status"] in {"COMPLETED", "FAILED"}:
            break
        time.sleep(0.01)
    assert calls == ["BTCUSDT"]
    assert status["status"] == "COMPLETED"
    assert status["symbols"][0]["symbol"] == "BTCUSDT"


def test_single_symbol_protection_check_rejects_non_usdt_pair(monkeypatch):
    monkeypatch.setenv("CONTROL_API_TOKEN", "audit-test-token")
    app = FastAPI()
    app.include_router(protection_audit.router)
    client = TestClient(app)
    response = client.post("/api/protection-audit/check?symbol=BTCUSD", headers={"x-control-token": "audit-test-token"})
    assert response.status_code == 422
