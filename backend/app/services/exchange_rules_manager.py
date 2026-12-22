"""Persistent shared Binance USD-M exchange-rule snapshot manager.

Database I/O is restricted to startup and the background refresh task. Order
validation reads the atomically installed in-memory symbol index.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)


class ExchangeRulesManager:
    def __init__(self, *, client: Any, persistence: Any, refresh_interval_seconds: int = 86400):
        self.client = client
        self.persistence = persistence
        self.refresh_interval_seconds = max(3600, int(refresh_interval_seconds))
        self._task: asyncio.Task | None = None
        self._refresh_lock = asyncio.Lock()
        self.last_success_at: str | None = None
        self.last_error: str | None = None
        self.snapshot_version: str | None = None
        self.source = "UNINITIALIZED"
        self.client.set_exchange_rules_refresh_callback(self.refresh_after_rejection)

    @staticmethod
    def _version(payload: dict) -> str:
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    async def start(self) -> dict:
        """Restore durable rules first; fetch from Binance only when none exist."""
        try:
            saved = await self.persistence.load_exchange_rule_snapshot()
        except Exception as exc:
            saved = None
            self.last_error = f"{type(exc).__name__}: {str(exc)[:180]}"
            logger.warning(
                "EXCHANGE_RULES_PERSISTENCE_UNAVAILABLE using Binance live snapshot fallback error=%s",
                type(exc).__name__,
            )
        if saved and isinstance(saved.get("payload"), dict):
            payload = saved["payload"]
            self.snapshot_version = str(saved.get("snapshot_version") or self._version(payload))
            self.last_success_at = str(saved.get("fetched_at") or "")
            self.source = "PERSISTED_SNAPSHOT_RESTORED"
            try:
                fetched = datetime.fromisoformat(self.last_success_at.replace("Z", "+00:00"))
                age = max(0.0, (datetime.now(timezone.utc) - fetched).total_seconds())
            except (ValueError, TypeError):
                age = self.refresh_interval_seconds + 1
            self.client.install_exchange_info_snapshot(payload, fetched_at_monotonic=asyncio.get_running_loop().time() - age)
            logger.info("EXCHANGE_RULES_RESTORED version=%s symbols=%s age_seconds=%.0f", self.snapshot_version[:12], len(payload.get("symbols", [])), age)
            if age >= self.refresh_interval_seconds:
                await self.refresh(force=True)
        else:
            await self.refresh(force=True)
        if self._task is None:
            self._task = asyncio.create_task(self._refresh_loop(), name="exchange-rules-daily-refresh")
        return self.status()

    async def refresh(self, *, force: bool = False) -> dict:
        async with self._refresh_lock:
            payload = await self.client._public_get("/fapi/v1/exchangeInfo", timeout_seconds=8.0)
            if not isinstance(payload, dict) or not isinstance(payload.get("symbols"), list) or not payload["symbols"]:
                raise RuntimeError("Binance exchangeInfo returned an empty or invalid rules snapshot.")
            version = self._version(payload)
            fetched_at = datetime.now(timezone.utc).isoformat()
            # Binance exchangeInfo is the authoritative source. Install the
            # validated snapshot in memory first; persistence is a durability
            # enhancement, never a startup prerequisite for market-data or
            # Five-Equation operation while Supabase is unavailable.
            self.client.install_exchange_info_snapshot(payload)
            self.snapshot_version = version
            self.last_success_at = fetched_at
            self.last_error = None
            self.source = "BINANCE_REFRESHED_MEMORY_ONLY"
            try:
                saved = await self.persistence.save_exchange_rule_snapshot(
                    exchange="BINANCE", market_type="USD_M_FUTURES",
                    snapshot_version=version, fetched_at=fetched_at, payload=payload,
                    symbol_count=len(payload["symbols"]),
                )
                if saved:
                    self.source = "BINANCE_REFRESHED_AND_PERSISTED"
                else:
                    self.last_error = "Persistence returned no saved snapshot"
            except Exception as exc:
                self.last_error = f"{type(exc).__name__}: {str(exc)[:180]}"
                logger.warning(
                    "EXCHANGE_RULES_MEMORY_ONLY version=%s symbols=%d persistence_error=%s",
                    version[:12], len(payload["symbols"]), type(exc).__name__,
                )
            logger.info("EXCHANGE_RULES_REFRESHED version=%s symbols=%d source=%s", version[:12], len(payload["symbols"]), self.source)
            return self.status()

    async def refresh_after_rejection(self) -> dict:
        """Refresh asynchronously after Binance reports a filter/precision rejection."""
        logger.warning("EXCHANGE_RULES_EMERGENCY_REFRESH_STARTED reason=BINANCE_FILTER_REJECTION")
        return await self.refresh(force=True)

    async def _refresh_loop(self) -> None:
        while True:
            await asyncio.sleep(self.refresh_interval_seconds)
            try:
                await self.refresh(force=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = f"{type(exc).__name__}: {str(exc)[:180]}"
                logger.exception("Scheduled exchange rules refresh failed; retaining last-known-good cache")

    def status(self) -> dict:
        payload = self.client._exchange_info_cache
        return {
            "status": "READY" if isinstance(payload, dict) and bool(payload.get("symbols")) else "UNAVAILABLE",
            "source": self.source, "snapshot_version": self.snapshot_version,
            "last_success_at": self.last_success_at, "last_error": self.last_error,
            "symbol_count": len(payload.get("symbols", [])) if isinstance(payload, dict) else 0,
            "refresh_interval_seconds": self.refresh_interval_seconds,
            "execution_lookup": "IN_MEMORY_INDEX_ONLY",
        }

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
