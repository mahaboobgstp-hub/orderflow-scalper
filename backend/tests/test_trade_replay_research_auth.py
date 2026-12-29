import pytest
from fastapi import HTTPException

from app.api.trade_replay import _authorize_replay


def test_research_token_authorizes_read_only_replay(monkeypatch):
    monkeypatch.setenv("ORDERFLOW_RESEARCH_TOKEN", "research-test-secret")
    _authorize_replay("research-test-secret", None)


def test_research_token_rejects_invalid_token(monkeypatch):
    monkeypatch.setenv("ORDERFLOW_RESEARCH_TOKEN", "research-test-secret")
    with pytest.raises(HTTPException) as exc:
        _authorize_replay("wrong-token", None)
    assert exc.value.status_code == 401


def test_research_token_fails_closed_when_not_configured(monkeypatch):
    monkeypatch.delenv("ORDERFLOW_RESEARCH_TOKEN", raising=False)
    with pytest.raises(HTTPException) as exc:
        _authorize_replay("any-token", None)
    assert exc.value.status_code == 401


def test_existing_control_auth_path_is_preserved(monkeypatch):
    monkeypatch.delenv("ORDERFLOW_RESEARCH_TOKEN", raising=False)
    calls = []
    monkeypatch.setattr("app.api.trade_replay.control_auth", lambda token: calls.append(token))
    _authorize_replay(None, "existing-control-token")
    assert calls == ["existing-control-token"]
