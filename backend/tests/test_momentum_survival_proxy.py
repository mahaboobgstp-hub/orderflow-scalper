import asyncio

from fastapi import HTTPException

from app import main
from app import momentum_survival_worker as worker


def test_trading_api_reports_worker_not_configured_without_starting_inline_research(monkeypatch):
    monkeypatch.setattr(main.app.state, "momentum_survival_worker_url", "", raising=False)
    monkeypatch.setattr(main.app.state, "momentum_survival_worker_token", "", raising=False)
    result = asyncio.run(main._momentum_worker_request("GET", "/api/momentum-survival/status"))
    assert result["status"] == "WORKER_NOT_CONFIGURED"
    assert result["execution_authorized"] is False


def test_trading_api_worker_timeout_fails_soft_without_raising(monkeypatch):
    monkeypatch.setattr(main.app.state, "momentum_survival_worker_url", "http://127.0.0.1:1", raising=False)
    monkeypatch.setattr(main.app.state, "momentum_survival_worker_token", "test-token", raising=False)
    result = asyncio.run(main._momentum_worker_request("GET", "/api/momentum-survival/status"))
    assert result["status"] == "WORKER_UNAVAILABLE"
    assert result["execution_authorized"] is False


def test_private_worker_authentication_fails_closed(monkeypatch):
    monkeypatch.setattr(worker, "WORKER_TOKEN", "expected-token")
    try:
        worker._authenticate("wrong-token")
    except HTTPException as exc:
        assert exc.status_code == 401
    else:
        raise AssertionError("worker authentication unexpectedly accepted an invalid token")


def test_private_worker_authentication_accepts_configured_token(monkeypatch):
    monkeypatch.setattr(worker, "WORKER_TOKEN", "expected-token")
    assert worker._authenticate("expected-token") is None
