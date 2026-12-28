import pytest

from app.services.binance_connectivity_diagnostics import (
    _normalize_api_key_permissions,
    _signed_api_key_permissions_probe,
)


def test_api_key_permissions_reflect_read_only_key():
    result = _normalize_api_key_permissions({
        "enableReading": True,
        "enableWithdrawals": False,
        "enableInternalTransfer": False,
        "enableMargin": False,
        "enableFutures": False,
        "permitsUniversalTransfer": False,
        "enableVanillaOptions": False,
        "enableFixApiTrade": False,
        "enableFixReadOnly": False,
        "enableSpotAndMarginTrading": False,
        "enablePortfolioMarginTrading": False,
        "ipRestrict": False,
    })
    assert result["scope"] == "api_key"
    assert result["read_only"] is True
    assert result["permissions"]["enableFutures"] is False
    assert result["permissions"]["enableWithdrawals"] is False


def test_api_key_permissions_do_not_infer_from_futures_account_flags():
    # Futures account canTrade/canWithdraw are deliberately not accepted by this normalizer.
    result = _normalize_api_key_permissions({
        "canTrade": True,
        "canWithdraw": True,
        "enableReading": True,
        "enableWithdrawals": False,
        "enableInternalTransfer": False,
        "enableMargin": False,
        "enableFutures": False,
        "permitsUniversalTransfer": False,
        "enableVanillaOptions": False,
        "enableFixApiTrade": False,
        "enableSpotAndMarginTrading": False,
        "enablePortfolioMarginTrading": False,
    })
    assert result["read_only"] is True


def test_api_key_permissions_flag_write_access():
    data = {
        "enableReading": True,
        "enableWithdrawals": False,
        "enableInternalTransfer": False,
        "enableMargin": False,
        "enableFutures": True,
        "permitsUniversalTransfer": False,
        "enableVanillaOptions": False,
        "enableFixApiTrade": False,
        "enableSpotAndMarginTrading": False,
        "enablePortfolioMarginTrading": False,
    }
    assert _normalize_api_key_permissions(data)["read_only"] is False


def test_api_key_permissions_unknown_when_response_is_incomplete():
    assert _normalize_api_key_permissions({"enableReading": True})["read_only"] is None


@pytest.mark.asyncio
async def test_api_key_permission_probe_uses_sapi_get_only(monkeypatch):
    calls = []

    class Response:
        def __init__(self, payload):
            self.payload = payload
            self.is_error = False
        def raise_for_status(self):
            return None
        def json(self):
            return self.payload

    class FakeClient:
        async def __aenter__(self):
            return self
        async def __aexit__(self, *args):
            return False
        async def get(self, url, **kwargs):
            calls.append((url, kwargs))
            if url.endswith("/api/v3/time"):
                return Response({"serverTime": 1700000000000})
            return Response({
                "enableReading": True,
                "enableWithdrawals": False,
                "enableInternalTransfer": False,
                "enableMargin": False,
                "enableFutures": False,
                "permitsUniversalTransfer": False,
                "enableVanillaOptions": False,
                "enableFixApiTrade": False,
                "enableFixReadOnly": False,
                "enableSpotAndMarginTrading": False,
                "enablePortfolioMarginTrading": False,
                "ipRestrict": False,
            })

    monkeypatch.setattr("app.services.binance_connectivity_diagnostics.httpx.AsyncClient", lambda **kwargs: FakeClient())
    monkeypatch.setattr("app.services.binance_connectivity_diagnostics._sign_payload", lambda *args, **kwargs: "test-signature")
    result = await _signed_api_key_permissions_probe(
        "https://api.binance.com", "test-api-key", "ed25519",
        private_key_path="/unused-in-test",
    )
    assert result["read_only"] is True
    assert calls[1][0].startswith("https://api.binance.com/sapi/v1/account/apiRestrictions?")
    assert "X-MBX-APIKEY" in calls[1][1]["headers"]
    assert len(calls) == 2
