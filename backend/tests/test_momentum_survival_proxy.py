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



def test_shared_assessment_proxy_forwards_manual_and_automatic_barrier_inputs(monkeypatch):
    captured = {}

    async def fake_request(method, path, payload=None):
        captured.update({"method": method, "path": path, "payload": payload})
        return {"engine": "momentum_survival", "status": "WARMING_UP"}

    monkeypatch.setattr(main, "control_auth", lambda token: None)
    monkeypatch.setattr(main, "_momentum_worker_request", fake_request)
    result = asyncio.run(main.momentum_survival_assess({
        "symbol": "BTCUSDT", "side": "BUY",
        "take_profit_pct": 0.5, "stop_loss_pct": 0.25,
        "fee_round_trip_pct": 0.04,
        "slippage_round_trip_pct": 0.02,
        "funding_cost_pct": 0.0,
    }, "valid-control-token"))
    assert result["status"] == "WARMING_UP"
    assert captured["method"] == "POST"
    assert captured["payload"] == {
        "symbol": "BTCUSDT", "side": "BUY",
        "take_profit_pct": 0.5, "stop_loss_pct": 0.25,
        "fee_round_trip_pct": 0.04,
        "slippage_round_trip_pct": 0.02,
        "funding_cost_pct": 0.0,
    }
