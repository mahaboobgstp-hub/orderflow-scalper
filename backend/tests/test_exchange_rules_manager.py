import asyncio
from datetime import datetime, timezone, timedelta

import pytest

from app.services.exchange_rules_manager import ExchangeRulesManager


class FakeClient:
    def __init__(self):
        self._exchange_info_cache = None
        self._exchange_info_cached_at = 0.0
        self._exchange_info_cache_ttl_seconds = 86400.0
        self._exchange_symbols_by_name = {}
        self.fetches = 0
        self.callback = None

    def set_exchange_rules_refresh_callback(self, callback):
        self.callback = callback

    def install_exchange_info_snapshot(self, payload, *, fetched_at_monotonic=None):
        self._exchange_info_cache = payload
        self._exchange_symbols_by_name = {row["symbol"]: row for row in payload["symbols"]}
        self._exchange_info_cached_at = fetched_at_monotonic or asyncio.get_running_loop().time()

    async def _public_get(self, path, timeout_seconds=8.0):
        self.fetches += 1
        return {"symbols": [{"symbol": "BTCUSDT", "status": "TRADING", "filters": []}]}


class FakePersistence:
    def __init__(self, saved=None, save_ok=True):
        self.saved = saved
        self.save_ok = save_ok
        self.writes = 0

    async def load_exchange_rule_snapshot(self):
        return self.saved

    async def save_exchange_rule_snapshot(self, **kwargs):
        self.writes += 1
        self.saved = {"payload": kwargs["payload"], "snapshot_version": kwargs["snapshot_version"],
                      "fetched_at": kwargs["fetched_at"]}
        return self.save_ok


@pytest.mark.asyncio
async def test_first_start_fetches_and_persists_rules():
    client, persistence = FakeClient(), FakePersistence()
    manager = ExchangeRulesManager(client=client, persistence=persistence, refresh_interval_seconds=86400)
    status = await manager.start()
    assert status["status"] == "READY"
    assert status["symbol_count"] == 1
    assert client.fetches == 1 and persistence.writes == 1
    assert client._exchange_symbols_by_name["BTCUSDT"]["status"] == "TRADING"
    await manager.stop()


@pytest.mark.asyncio
async def test_restart_restores_fresh_snapshot_without_binance_fetch():
    payload = {"symbols": [{"symbol": "ETHUSDT", "status": "TRADING", "filters": []}]}
    saved = {"payload": payload, "snapshot_version": "version", "fetched_at": datetime.now(timezone.utc).isoformat()}
    client, persistence = FakeClient(), FakePersistence(saved=saved)
    manager = ExchangeRulesManager(client=client, persistence=persistence, refresh_interval_seconds=86400)
    status = await manager.start()
    assert status["source"] == "SUPABASE_RESTORED"
    assert client.fetches == 0
    assert client._exchange_symbols_by_name["ETHUSDT"]["status"] == "TRADING"
    await manager.stop()


@pytest.mark.asyncio
async def test_failed_persistence_does_not_replace_cache():
    client, persistence = FakeClient(), FakePersistence(save_ok=False)
    manager = ExchangeRulesManager(client=client, persistence=persistence)
    status = await manager.refresh(force=True)
    assert status["status"] == "READY"
    assert status["source"] == "BINANCE_REFRESHED_MEMORY_ONLY"
    assert client._exchange_info_cache is not None
    assert client._exchange_symbols_by_name["BTCUSDT"]["status"] == "TRADING"
    assert "Persistence returned no saved snapshot" in status["last_error"]
