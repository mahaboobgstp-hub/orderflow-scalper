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


def test_short_lived_signed_url_authorizes_read_only_replay(monkeypatch):
    import hashlib
    import hmac
    from types import SimpleNamespace
    from urllib.parse import urlencode

    monkeypatch.setenv("CHATGPT_RESEARCH_SIGNING_SECRET", "long-test-signing-secret")
    monkeypatch.setattr("app.api.trade_replay.time.time", lambda: 1_800_000_000)
    params = [("start_ms", "100"), ("end_ms", "200"), ("exp", "1800000200")]
    query = urlencode(sorted(params))
    request = SimpleNamespace(
        url=SimpleNamespace(path="/api/trade-replay/trades"),
        query_params=SimpleNamespace(multi_items=lambda: list(params) + [("sig", "placeholder")]),
    )
    message = f"{request.url.path}?{query}".encode()
    signature = hmac.new(b"long-test-signing-secret", message, hashlib.sha256).hexdigest()
    _authorize_replay(None, None, request, 1_800_000_200, signature)


def test_short_lived_signed_url_rejects_bad_signature(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setenv("CHATGPT_RESEARCH_SIGNING_SECRET", "long-test-signing-secret")
    monkeypatch.setattr("app.api.trade_replay.time.time", lambda: 1_800_000_000)
    request = SimpleNamespace(
        url=SimpleNamespace(path="/api/trade-replay/trades"),
        query_params=SimpleNamespace(multi_items=lambda: [("exp", "1800000200"), ("sig", "wrong")]),
    )
    with pytest.raises(HTTPException) as exc:
        _authorize_replay(None, None, request, 1_800_000_200, "wrong")
    assert exc.value.status_code == 401


def test_short_lived_signed_url_rejects_expired_signature(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setenv("CHATGPT_RESEARCH_SIGNING_SECRET", "long-test-signing-secret")
    monkeypatch.setattr("app.api.trade_replay.time.time", lambda: 1_800_000_000)
    request = SimpleNamespace(
        url=SimpleNamespace(path="/api/trade-replay/trades"),
        query_params=SimpleNamespace(multi_items=lambda: [("exp", "1799999999"), ("sig", "anything")]),
    )
    with pytest.raises(HTTPException) as exc:
        _authorize_replay(None, None, request, 1_799_999_999, "anything")
    assert exc.value.status_code == 401
