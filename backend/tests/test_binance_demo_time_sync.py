from urllib.parse import parse_qs, urlparse

import httpx
import pytest

import app.execution.binance_demo_client as client_module
from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


class _Response:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code
        self.is_error = status_code >= 400
        self.text = str(payload)

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.is_error:
            raise httpx.HTTPStatusError("bad status", request=None, response=None)


class _AsyncClient:
    def __init__(self, *, get_response=None, request_responses=None, **kwargs):
        self.get_response = get_response
        self.request_responses = list(request_responses or [])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def get(self, url):
        return self.get_response

    async def request(self, method, url, headers=None):
        return self.request_responses.pop(0)


@pytest.mark.asyncio
async def test_server_time_sync_uses_request_midpoint(monkeypatch):
    client = BinanceDemoClient()
    ticks = iter([1000.0, 1000.2])
    monkeypatch.setattr(client_module.time, "time", lambda: next(ticks))
    monkeypatch.setattr(client_module.time, "monotonic", lambda: 10.2)
    monkeypatch.setattr(
        client_module.httpx,
        "AsyncClient",
        lambda **kwargs: _AsyncClient(get_response=_Response({"serverTime": 1_001_100})),
    )

    offset = await client._sync_server_time()

    assert offset == 1000
    assert client._server_time_offset_ms == 1000
    assert client._server_time_synced_at == 10.2


@pytest.mark.asyncio
async def test_signed_get_resynchronizes_and_retries_once_after_minus_1021(monkeypatch):
    client = BinanceDemoClient()
    client.api_key = "demo-key"
    client.api_secret = "demo-secret"
    sync_calls = []

    async def sync(*, force=False, timeout_seconds=3.0):
        sync_calls.append(force)
        client._server_time_offset_ms = 2500
        client._server_time_synced_at = 100.0
        return 2500

    monkeypatch.setattr(client, "_sync_server_time", sync)
    monkeypatch.setattr(client_module.time, "time", lambda: 2_000.0)
    responses = [
        _Response({"code": -1021, "msg": "Timestamp outside recvWindow"}, 400),
        _Response({"ok": True}),
    ]
    urls = []

    class RecordingClient(_AsyncClient):
        async def request(self, method, url, headers=None):
            urls.append(url)
            return responses.pop(0)

    monkeypatch.setattr(client_module.httpx, "AsyncClient", lambda **kwargs: RecordingClient())
    result = await client._signed_request("GET", "/fapi/v3/account", {})

    assert result == {"ok": True}
    assert len(urls) == 2
    assert sync_calls == [False, True]
    assert int(parse_qs(urlparse(urls[0]).query)["timestamp"][0]) == 2_002_500
    assert int(parse_qs(urlparse(urls[1]).query)["timestamp"][0]) == 2_002_500


@pytest.mark.asyncio
async def test_signed_post_is_not_retried_after_timestamp_rejection(monkeypatch):
    client = BinanceDemoClient()
    client.api_key = "demo-key"
    client.api_secret = "demo-secret"
    sync_calls = []

    async def sync(*, force=False, timeout_seconds=3.0):
        sync_calls.append(force)
        return 0

    monkeypatch.setattr(client, "_sync_server_time", sync)
    responses = [_Response({"code": -1021, "msg": "Timestamp outside recvWindow"}, 400)]
    request_count = []

    class RecordingClient(_AsyncClient):
        async def request(self, method, url, headers=None):
            request_count.append(method)
            return responses.pop(0)

    monkeypatch.setattr(client_module.httpx, "AsyncClient", lambda **kwargs: RecordingClient())

    with pytest.raises(BinanceDemoError, match="-1021"):
        await client._signed_request("POST", "/fapi/v1/order", {"symbol": "BTCUSDT"})

    assert request_count == ["POST"]
    assert sync_calls == [False, True]


@pytest.mark.asyncio
async def test_server_time_sync_failure_fails_closed(monkeypatch):
    client = BinanceDemoClient()

    class BrokenClient(_AsyncClient):
        async def get(self, url):
            raise httpx.ConnectError("offline")

    monkeypatch.setattr(client_module.httpx, "AsyncClient", lambda **kwargs: BrokenClient())

    with pytest.raises(BinanceDemoError, match="server-time synchronization failed"):
        await client._sync_server_time(force=True)


@pytest.mark.asyncio
async def test_binance_demo_client_reuses_one_http_pool_for_signed_and_public_requests(monkeypatch):
    client = BinanceDemoClient()
    client.api_key = "demo-key"
    client.api_secret = "demo-secret"
    created = []

    class PooledClient:
        is_closed = False

        def __init__(self, **kwargs):
            self.options = kwargs
            self.closed = False
            self.calls = []

        async def request(self, method, url, headers=None):
            self.calls.append(("signed", method, url))
            return _Response({"account": "demo"})

        async def get(self, url, params=None):
            self.calls.append(("public", url, params))
            return _Response({"price": "100"})

        async def aclose(self):
            self.closed = True

    def build_client(**kwargs):
        instance = PooledClient(**kwargs)
        created.append(instance)
        return instance

    monkeypatch.setattr(client_module.httpx, "AsyncClient", build_client)

    async def synced(*, force=False, timeout_seconds=3.0):
        return 0

    monkeypatch.setattr(client, "_sync_server_time", synced)
    signed = await client._signed_request("GET", "/fapi/v3/account", {})
    public = await client._public_get("/fapi/v1/ticker/price", {"symbol": "BTCUSDT"})

    assert signed == {"account": "demo"}
    assert public == {"price": "100"}
    assert len(created) == 1
    assert len(created[0].calls) == 2
    assert created[0].options["limits"].max_keepalive_connections == 12
    await client.aclose()
    assert created[0].closed is True


@pytest.mark.asyncio
async def test_exchange_symbol_info_uses_cached_symbol_index(monkeypatch):
    client = BinanceDemoClient()
    calls = []

    async def public_get(path, params=None, **kwargs):
        calls.append(path)
        return {"symbols": [
            {"symbol": "BTCUSDT", "status": "TRADING"},
            {"symbol": "ETHUSDT", "status": "TRADING"},
        ]}

    monkeypatch.setattr(client, "_public_get", public_get)
    btc = await client.get_exchange_symbol_info("BTCUSDT")
    eth = await client.get_exchange_symbol_info("ETHUSDT")

    assert btc["symbol"] == "BTCUSDT"
    assert eth["symbol"] == "ETHUSDT"
    assert calls == ["/fapi/v1/exchangeInfo"]
    await client.aclose()
