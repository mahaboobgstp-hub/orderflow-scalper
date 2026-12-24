import base64
from urllib.parse import unquote

import pytest
from types import SimpleNamespace
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.primitives.asymmetric.rsa import generate_private_key

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError


def _write_private_key(path, key):
    path.write_bytes(key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ))
    return path


def _configure_live(monkeypatch, path, auth_type):
    monkeypatch.setattr(
        "app.execution.binance_demo_client.settings",
        SimpleNamespace(
            binance_api_key="", binance_api_secret="",
            binance_base_url="https://demo-fapi.binance.com",
            binance_live_api_key="test-api-key", binance_live_api_secret="",
            binance_live_base_url="https://fapi.binance.com",
            binance_live_auth_type=auth_type,
            binance_live_private_key_path=str(path),
        ),
    )


def test_live_ed25519_signature_round_trips_through_public_key(tmp_path, monkeypatch):
    private_key = Ed25519PrivateKey.generate()
    path = _write_private_key(tmp_path / "ed25519.pem", private_key)
    _configure_live(monkeypatch, path, "ed25519")
    client = BinanceDemoClient(environment="live")
    payload = "symbol=BTCUSDT&timestamp=1700000000000"
    encoded_signature = client._make_signature(payload)
    signature = base64.b64decode(unquote(encoded_signature))
    private_key.public_key().verify(signature, payload.encode())


def test_live_rsa_signature_round_trips_through_public_key(tmp_path, monkeypatch):
    private_key = generate_private_key(public_exponent=65537, key_size=2048)
    path = _write_private_key(tmp_path / "rsa.pem", private_key)
    _configure_live(monkeypatch, path, "rsa")
    client = BinanceDemoClient(environment="live")
    payload = "symbol=BTCUSDT&timestamp=1700000000000"
    encoded_signature = client._make_signature(payload)
    signature = base64.b64decode(unquote(encoded_signature))
    private_key.public_key().verify(signature, payload.encode(), padding.PKCS1v15(), hashes.SHA256())


def test_live_asymmetric_auth_requires_secret_file(tmp_path, monkeypatch):
    _configure_live(monkeypatch, tmp_path / "missing.pem", "ed25519")
    client = BinanceDemoClient(environment="live")
    with pytest.raises(BinanceDemoError, match="could not be loaded"):
        client._make_signature("timestamp=1700000000000")


def test_demo_client_remains_hmac_even_when_live_uses_ed25519(monkeypatch):
    monkeypatch.setattr(
        "app.execution.binance_demo_client.settings",
        SimpleNamespace(
            binance_api_key="demo-key", binance_api_secret="demo-secret",
            binance_base_url="https://demo-fapi.binance.com",
            binance_live_api_key="test-api-key", binance_live_api_secret="",
            binance_live_base_url="https://fapi.binance.com",
            binance_live_auth_type="ed25519",
            binance_live_private_key_path="/not/used/by/demo.pem",
        ),
    )
    client = BinanceDemoClient(environment="demo")
    assert client.auth_type == "hmac"
