"""Read-only Binance connectivity diagnostics. Never places or modifies orders."""
import asyncio
import base64
import hashlib
import hmac
import os
import time
from pathlib import Path
from urllib.parse import urlencode, quote

import httpx
import websockets


def _approved_base(base: str, expected: str, label: str):
    if base.rstrip("/") != expected:
        raise ValueError(f"Live diagnostics rejected an unapproved Binance {label} URL.")


async def _public_probe(base: str, path: str, params=None):
    async with httpx.AsyncClient(timeout=8) as client:
        response = await client.get(base + path, params=params or {})
        response.raise_for_status()
        return response.json()


async def _websocket_probe(url: str):
    try:
        async with websockets.connect(url, open_timeout=6, close_timeout=3, ping_interval=20, ping_timeout=20) as ws:
            message = await asyncio.wait_for(ws.recv(), timeout=6)
            return {"status": "connected", "first_message_received": bool(message)}
    except Exception as exc:
        return {"status": "failed", "error": f"{type(exc).__name__}: {str(exc)[:200]}"}


def _binance_error(response: httpx.Response):
    """Extract safe Binance error details without including request URLs or credentials."""
    try:
        body = response.json()
        if isinstance(body, dict):
            return {
                "http_status": response.status_code,
                "binance_code": body.get("code"),
                "message": body.get("msg", "Unknown Binance error"),
            }
        return {"http_status": response.status_code, "message": str(body)[:200]}
    except Exception:
        return {"http_status": response.status_code, "message": response.text[:200]}


def _load_private_key(private_key_pem: str = "", private_key_path: str = ""):
    """Load a PEM key from a Render Secret File path, or an explicitly supplied PEM value."""
    if private_key_path.strip():
        key_path = Path(private_key_path.strip())
        if not key_path.is_file():
            raise ValueError("Configured private-key Secret File does not exist.")
        return key_path.read_bytes()
    if private_key_pem.strip():
        return private_key_pem.replace("\\n", "\n").encode()
    raise ValueError("Private key is not configured.")


def _sign_payload(payload: str, auth_type: str, secret: str = "", private_key_pem: str = "", private_key_path: str = ""):
    auth_type = auth_type.strip().lower()
    if auth_type == "hmac":
        if not secret:
            raise ValueError("HMAC secret is not configured.")
        return hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()
    if auth_type in {"rsa", "ed25519"}:
        try:
            from cryptography.hazmat.primitives import serialization
            key_bytes = _load_private_key(private_key_pem, private_key_path)
            private_key = serialization.load_pem_private_key(key_bytes, password=None)
            if auth_type == "rsa":
                from cryptography.hazmat.primitives import hashes
                from cryptography.hazmat.primitives.asymmetric import padding
                signature = private_key.sign(payload.encode("ascii"), padding.PKCS1v15(), hashes.SHA256())
            else:
                from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
                if not isinstance(private_key, Ed25519PrivateKey):
                    raise ValueError("Configured key is not an Ed25519 private key.")
                signature = private_key.sign(payload.encode("ascii"))
            return base64.b64encode(signature).decode("ascii")
        except ImportError as exc:
            raise RuntimeError("RSA/Ed25519 signing requires the cryptography package.") from exc
        except Exception as exc:
            if isinstance(exc, (ValueError, RuntimeError)):
                raise
            raise RuntimeError(f"{auth_type.upper()} signing failed: {type(exc).__name__}") from exc
    raise ValueError("Unsupported auth type. Configure HMAC, RSA, or Ed25519.")


def _signed_query(auth_type, secret, private_key_pem, private_key_path, server_time):
    query = urlencode({"timestamp": server_time, "recvWindow": 10000})
    signature = _sign_payload(query, auth_type, secret, private_key_pem, private_key_path)
    return f"{query}&signature={quote(signature, safe='')}"


async def _signed_account_probe(base: str, key: str, auth_type: str, secret: str = "", private_key_pem: str = "", private_key_path: str = ""):
    """Probe Futures account access; returned flags describe the Futures account, not API-key restrictions."""
    _approved_base(base, "https://fapi.binance.com", "USD-M Futures")
    async with httpx.AsyncClient(timeout=8) as client:
        t0 = int(time.time() * 1000)
        server = await client.get(base + "/fapi/v1/time")
        server.raise_for_status()
        server_time = int(server.json()["serverTime"])
        t1 = int(time.time() * 1000)
        offset_ms = server_time - ((t0 + t1) // 2)
        signed_query = _signed_query(auth_type, secret, private_key_pem, private_key_path, int(time.time() * 1000) + offset_ms)
        response = await client.get(
            f"{base}/fapi/v2/account?{signed_query}",
            headers={"X-MBX-APIKEY": key},
        )
        if response.is_error:
            raise RuntimeError(str(_binance_error(response)))
        data = response.json()
    return {
        "status": "connected",
        "auth_type": auth_type,
        "server_time_sync_used": True,
        "local_server_clock_offset_ms": -offset_ms,
        "futures_account_can_trade": data.get("canTrade"),
        "futures_account_can_withdraw": data.get("canWithdraw"),
        "futures_account_can_deposit": data.get("canDeposit"),
        "asset_count": len(data.get("assets", [])),
        "position_count": len(data.get("positions", [])),
        "total_wallet_balance": data.get("totalWalletBalance"),
        "available_balance": data.get("availableBalance"),
        "total_unrealized_profit": data.get("totalUnrealizedProfit"),
        "scope": "futures_account",
    }


def _normalize_api_key_permissions(data):
    """Normalize Binance SAPI API-key restriction response without inferring from account flags."""
    fields = (
        "enableReading",
        "enableWithdrawals",
        "enableInternalTransfer",
        "enableMargin",
        "enableFutures",
        "permitsUniversalTransfer",
        "enableVanillaOptions",
        "enableFixApiTrade",
        "enableFixReadOnly",
        "enableSpotAndMarginTrading",
        "enablePortfolioMarginTrading",
        "ipRestrict",
    )
    permissions = {field: data.get(field) for field in fields}
    write_capable_fields = (
        "enableWithdrawals",
        "enableInternalTransfer",
        "enableMargin",
        "enableFutures",
        "permitsUniversalTransfer",
        "enableVanillaOptions",
        "enableFixApiTrade",
        "enableSpotAndMarginTrading",
        "enablePortfolioMarginTrading",
    )
    if permissions["enableReading"] is True and all(permissions[field] is False for field in write_capable_fields):
        read_only = True
    elif any(permissions[field] is True for field in write_capable_fields):
        read_only = False
    else:
        read_only = None
    return {
        "status": "connected",
        "scope": "api_key",
        "permissions": permissions,
        "read_only": read_only,
    }


async def _signed_api_key_permissions_probe(api_base: str, key: str, auth_type: str, secret: str = "", private_key_pem: str = "", private_key_path: str = ""):
    """Read the exact API key restrictions from Binance SAPI; this is a signed GET only."""
    _approved_base(api_base, "https://api.binance.com", "SAPI")
    async with httpx.AsyncClient(timeout=8) as client:
        t0 = int(time.time() * 1000)
        server = await client.get(api_base + "/api/v3/time")
        server.raise_for_status()
        server_time = int(server.json()["serverTime"])
        t1 = int(time.time() * 1000)
        offset_ms = server_time - ((t0 + t1) // 2)
        signed_query = _signed_query(auth_type, secret, private_key_pem, private_key_path, int(time.time() * 1000) + offset_ms)
        response = await client.get(
            f"{api_base}/sapi/v1/account/apiRestrictions?{signed_query}",
            headers={"X-MBX-APIKEY": key},
        )
        if response.is_error:
            raise RuntimeError(str(_binance_error(response)))
        data = response.json()
    result = _normalize_api_key_permissions(data)
    result["server_time_sync_used"] = True
    result["local_server_clock_offset_ms"] = -offset_ms
    return result


async def _auth_probe_for_env(base: str, key_env: str, secret_env: str, auth_type_env: str, private_key_env: str):
    key = os.getenv(key_env, "").strip()
    auth_type = os.getenv(auth_type_env, "hmac").strip().lower()
    secret = os.getenv(secret_env, "").strip()
    private_key = os.getenv(private_key_env, "")
    private_key_path = os.getenv("BINANCE_LIVE_PRIVATE_KEY_PATH", "") if key_env == "BINANCE_LIVE_API_KEY" else ""
    if not key:
        return {"status": "not_configured", "required_env": [key_env]}
    if auth_type in {"rsa", "ed25519"} and not (private_key.strip() or private_key_path.strip()):
        return {"status": "not_configured", "auth_type": auth_type, "required_env": [private_key_env, "BINANCE_LIVE_PRIVATE_KEY_PATH"]}
    if auth_type == "hmac" and not secret:
        return {"status": "not_configured", "auth_type": "hmac", "required_env": [secret_env]}
    try:
        return await _signed_account_probe(base, key, auth_type, secret, private_key, private_key_path)
    except Exception as exc:
        return {"status": "failed", "auth_type": auth_type, "error": str(exc)[:240]}


async def run_binance_diagnostics():
    demo_base = os.getenv("BINANCE_DEMO_BASE_URL", "https://demo-fapi.binance.com").rstrip("/")
    live_base = os.getenv("BINANCE_LIVE_BASE_URL", "https://fapi.binance.com").rstrip("/")
    live_enabled = os.getenv("BINANCE_LIVE_DIAGNOSTICS_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}
    result = {
        "test_scope": "binance_demo_and_optional_live_read_only_connectivity",
        "order_placement_attempted": False,
        "live_trading_attempted": False,
        "demo": {},
        "live_public": {"status": "not_tested"},
        "live_authenticated": {"status": "disabled_by_configuration", "read_only": True},
    }

    try:
        info = await _public_probe(demo_base, "/fapi/v1/exchangeInfo")
        ticker = await _public_probe(demo_base, "/fapi/v1/ticker/price", {"symbol": "BTCUSDT"})
        result["demo"]["public_rest"] = {
            "status": "connected", "btc_price_received": bool(ticker.get("price")),
            "btc_price": ticker.get("price"), "exchange_symbols_count": len(info.get("symbols", [])),
        }
    except Exception as exc:
        result["demo"]["public_rest"] = {"status": "failed", "error": f"{type(exc).__name__}: {str(exc)[:240]}"}

    result["demo"]["market_data_websocket"] = await _websocket_probe("wss://demo-fstream.binance.com/ws/btcusdt@depth@100ms")
    result["demo"]["authenticated_read"] = await _auth_probe_for_env(
        demo_base, "BINANCE_DEMO_API_KEY", "BINANCE_DEMO_API_SECRET",
        "BINANCE_DEMO_AUTH_TYPE", "BINANCE_DEMO_PRIVATE_KEY",
    )

    try:
        info = await _public_probe(live_base, "/fapi/v1/exchangeInfo")
        ticker = await _public_probe(live_base, "/fapi/v1/ticker/price", {"symbol": "BTCUSDT"})
        result["live_public"] = {
            "status": "connected", "btc_price_received": bool(ticker.get("price")),
            "exchange_symbols_count": len(info.get("symbols", [])),
        }
    except Exception as exc:
        result["live_public"] = {"status": "failed", "error": f"{type(exc).__name__}: {str(exc)[:240]}"}

    if live_enabled:
        live_auth = await _auth_probe_for_env(
            live_base, "BINANCE_LIVE_API_KEY", "BINANCE_LIVE_API_SECRET",
            "BINANCE_LIVE_AUTH_TYPE", "BINANCE_LIVE_PRIVATE_KEY",
        )
        result["live_authenticated"] = live_auth
        if live_auth.get("status") == "connected":
            try:
                result["live_authenticated"]["api_key_permissions"] = await _signed_api_key_permissions_probe(
                    "https://api.binance.com",
                    os.getenv("BINANCE_LIVE_API_KEY", "").strip(),
                    os.getenv("BINANCE_LIVE_AUTH_TYPE", "hmac").strip().lower(),
                    os.getenv("BINANCE_LIVE_API_SECRET", "").strip(),
                    os.getenv("BINANCE_LIVE_PRIVATE_KEY", ""),
                    os.getenv("BINANCE_LIVE_PRIVATE_KEY_PATH", ""),
                )
                result["live_authenticated"]["read_only"] = result["live_authenticated"]["api_key_permissions"]["read_only"]
            except Exception as exc:
                result["live_authenticated"]["api_key_permissions"] = {
                    "status": "failed",
                    "scope": "api_key",
                    "error": str(exc)[:240],
                    "read_only": None,
                }
                result["live_authenticated"]["read_only"] = None
        else:
            result["live_authenticated"]["api_key_permissions"] = {
                "status": "not_checked",
                "scope": "api_key",
                "read_only": None,
            }
            result["live_authenticated"]["read_only"] = None
    return result
