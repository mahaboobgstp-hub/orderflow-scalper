import asyncio
import httpx
import pytest

from app.services.coin_scanner import CoinMarketScanner


class FakeClient:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0

    async def get(self, url, params=None):
        self.calls += 1
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def response(status, payload=None, headers=None):
    return httpx.Response(status, json=payload or {}, headers=headers or {},
                         request=httpx.Request("GET", "https://example.test"))


@pytest.mark.asyncio
async def test_429_retry_after_is_honored_and_returns_success(monkeypatch):
    waits = []
    async def fake_sleep(delay):
        waits.append(delay)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = FakeClient([response(429, headers={"Retry-After": "1.5"}), response(200, {"ok": True})])
    result = await CoinMarketScanner()._get(client, "/test")
    assert result == {"ok": True}
    assert client.calls == 2
    assert waits == [1.5]


@pytest.mark.asyncio
async def test_retry_after_is_capped_at_30_seconds(monkeypatch):
    waits = []
    async def fake_sleep(delay):
        waits.append(delay)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = FakeClient([response(429, headers={"Retry-After": "999"}), response(200, {"ok": 1})])
    await CoinMarketScanner()._get(client, "/test")
    assert waits == [30.0]


@pytest.mark.asyncio
async def test_invalid_retry_after_falls_back_to_backoff(monkeypatch):
    waits = []
    async def fake_sleep(delay):
        waits.append(delay)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = FakeClient([response(429, headers={"Retry-After": "n/a"}), response(200, {})])
    await CoinMarketScanner()._get(client, "/test")
    assert waits == [0.1]


@pytest.mark.asyncio
async def test_server_error_retries_with_bounded_exponential_backoff(monkeypatch):
    waits = []
    async def fake_sleep(delay):
        waits.append(delay)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = FakeClient([response(503), response(502), response(200, {"ok": True})])
    assert await CoinMarketScanner()._get(client, "/test") == {"ok": True}
    assert client.calls == 3
    assert waits == [0.1, 0.2]


@pytest.mark.asyncio
async def test_network_error_recovers_on_second_attempt(monkeypatch):
    waits = []
    async def fake_sleep(delay):
        waits.append(delay)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    network_error = httpx.ConnectError("temporary connection failure", request=httpx.Request("GET", "https://example.test"))
    client = FakeClient([network_error, response(200, {"recovered": True})])
    assert await CoinMarketScanner()._get(client, "/test") == {"recovered": True}
    assert client.calls == 2
    assert waits == [0.1]


@pytest.mark.asyncio
async def test_permanent_400_is_not_retried(monkeypatch):
    async def fail_sleep(delay):
        pytest.fail("sleep/retry should not occur for permanent client error")
    monkeypatch.setattr(asyncio, "sleep", fail_sleep)
    client = FakeClient([response(400)])
    with pytest.raises(httpx.HTTPStatusError):
        await CoinMarketScanner()._get(client, "/test")
    assert client.calls == 1


@pytest.mark.asyncio
async def test_transient_failure_exhaustion_stops_after_three_attempts(monkeypatch):
    waits = []
    async def fake_sleep(delay):
        waits.append(delay)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = FakeClient([response(502), response(503), response(500)])
    with pytest.raises(httpx.HTTPStatusError):
        await CoinMarketScanner()._get(client, "/test")
    assert client.calls == 3
    assert waits == [0.1, 0.2]


def test_nonfinite_numeric_values_are_rejected():
    scanner = CoinMarketScanner()
    for value in ("nan", float("nan"), "inf", float("inf"), "-inf", float("-inf")):
        assert scanner._number(value) == 0.0
    assert scanner._number("12.5") == 12.5


@pytest.mark.asyncio
async def test_malformed_json_response_retries_and_recovers(monkeypatch):
    waits = []
    async def fake_sleep(delay):
        waits.append(delay)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    malformed = httpx.Response(200, content=b"not-json", request=httpx.Request("GET", "https://example.test"))
    client = FakeClient([malformed, response(200, {"recovered": True})])
    assert await CoinMarketScanner()._get(client, "/test") == {"recovered": True}
    assert client.calls == 2
    assert waits == [0.1]


@pytest.mark.asyncio
async def test_malformed_json_retry_exhaustion_is_bounded(monkeypatch):
    waits = []
    async def fake_sleep(delay):
        waits.append(delay)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    malformed = httpx.Response(200, content=b"bad-json", request=httpx.Request("GET", "https://example.test"))
    client = FakeClient([malformed, malformed, malformed])
    with pytest.raises(ValueError):
        await CoinMarketScanner()._get(client, "/test")
    assert client.calls == 3
    assert waits == [0.1, 0.2]
