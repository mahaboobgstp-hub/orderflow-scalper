"""
Binance USDⓈ-M Futures demo order-book stream.

Market data only:
- No API key required
- No order placement
- BTCUSDT by default
"""

import asyncio
import json
import logging
import time
from collections import deque
from typing import Any, Callable

import httpx
import websockets


logger = logging.getLogger(__name__)


def _discard_depth_events_covered_by_snapshot(event_queue: asyncio.Queue, snapshot_id: int):
    """Discard only buffered depth events already represented by a REST snapshot.

    Keep newer events in arrival order so they can bridge the replacement
    snapshot. Clearing the entire queue can discard a valid bridge and force
    repeated REST refreshes.
    """
    discarded = 0
    retained = []
    while True:
        try:
            event = event_queue.get_nowait()
        except asyncio.QueueEmpty:
            break
        try:
            final_update_id = int(event["u"])
        except (KeyError, TypeError, ValueError):
            retained.append(event)
            continue
        if final_update_id <= snapshot_id:
            discarded += 1
        else:
            retained.append(event)
    for event in retained:
        event_queue.put_nowait(event)
    return discarded, len(retained)

REST_BASE_URL = "https://demo-fapi.binance.com"
WEBSOCKET_BASE_URL = "wss://demo-fstream.binance.com"


class BinanceOrderBookStream:
    def __init__(
        self,
        symbol: str = "BTCUSDT",
        snapshot_limit: int = 1000,
        stale_after_seconds: float = 3.0,
        on_book: Callable[[dict[str, Any]], None] | None = None,
        on_trade: Callable[[dict[str, Any]], None] | None = None,
        connection_semaphore: asyncio.Semaphore | None = None,
        rest_base_url: str = REST_BASE_URL,
        websocket_base_url: str = WEBSOCKET_BASE_URL,
    ):
        if (rest_base_url, websocket_base_url) not in {
            ("https://demo-fapi.binance.com", "wss://demo-fstream.binance.com"),
            ("https://fapi.binance.com", "wss://fstream.binance.com"),
        }:
            raise ValueError("Unsupported Binance Futures market-data environment endpoints.")
        self.rest_base_url = rest_base_url.rstrip("/")
        self.websocket_base_url = websocket_base_url.rstrip("/")
        self.symbol = symbol.upper()
        self.stream_symbol = symbol.lower()
        self.snapshot_limit = snapshot_limit
        self.max_book_levels = 200
        self.stale_after_seconds = max(0.1, float(stale_after_seconds))
        self.on_book = on_book
        self.on_trade = on_trade
        self.connection_semaphore = connection_semaphore

        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}

        self.last_update_id: int | None = None
        self.connected = False
        self.synchronized = False
        self.last_error: str | None = None
        self.connected_at: float | None = None
        self.last_event_at: float | None = None
        # Timestamp only when a depth update advances the book sequence.
        self.last_book_update_at: float | None = None
        self.last_sync_at: float | None = None
        self.last_disconnect_at: float | None = None
        self.messages_received = 0
        self.depth_events_received = 0
        self.last_depth_event_at: float | None = None
        self.last_depth_first_update_id: int | None = None
        self.last_depth_final_update_id: int | None = None
        self.last_depth_previous_final_id: int | None = None
        self.snapshot_count = 0
        self.sequence_gap_count = 0
        self.connection_attempt_count = 0
        self.successful_connection_count = 0
        self.reconnect_count = 0
        self.recovery_count = 0
        self.last_reconnect_at: float | None = None
        self.last_recovery_at: float | None = None
        self.synchronized_since: float | None = None
        self.last_disconnect_reason: str | None = None

        self._task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        # Explicit readiness signal for staged multiplexed-stream bootstrap.
        # It is set only after the REST snapshot has been bridged by a valid
        # Binance depth event, and cleared on every disconnect/reconnect.
        self._synchronized_event = asyncio.Event()
        self._lock = asyncio.Lock()

    # --------------------------------------------------
    # Lifecycle
    # --------------------------------------------------

    async def start(self):
        """Start the background market-data connection."""

        if self._task and not self._task.done():
            return

        self._stop_event.clear()

        self._task = asyncio.create_task(
            self._run_forever()
        )

    async def stop(self):
        """Stop the background connection gracefully."""

        self._stop_event.set()

        if self._task:
            self._task.cancel()

            try:
                await self._task
            except asyncio.CancelledError:
                pass

            self._task = None

        self._record_disconnect("stop_requested")

    def _record_connection_attempt(self):
        self.connection_attempt_count += 1

    def _record_connection_success(self, now: float | None = None):
        now = time.time() if now is None else now
        self.connected = True
        self.connected_at = now
        self.successful_connection_count += 1
        if self.successful_connection_count > 1:
            self.reconnect_count += 1
            self.last_reconnect_at = now
        self.synchronized = False
        self._synchronized_event.clear()
        self.synchronized_since = None
        self.last_event_at = None
        self.last_book_update_at = None
        self.last_error = None

    def _record_subscription_success(self, now: float | None = None):
        """Mark a symbol active after Binance acknowledges its subscription.

        This is a per-symbol subscription event on an already-open shared
        WebSocket, not a new socket connection. Keep connection/reconnect
        counters owned by _record_connection_success().
        """
        now = time.time() if now is None else now
        self.connected = True
        self.connected_at = now
        # A new acknowledged subscription is not ready until its own snapshot
        # has been bridged; never reuse a previous connection's readiness.
        self.synchronized = False
        self._synchronized_event.clear()
        self.synchronized_since = None
        self.last_event_at = None
        self.last_depth_event_at = None
        self.last_depth_first_update_id = None
        self.last_depth_final_update_id = None
        self.last_depth_previous_final_id = None
        self.last_book_update_at = None
        self.last_error = None

    def _record_disconnect(self, reason: str):
        now = time.time()
        self.connected = False
        self.synchronized = False
        self._synchronized_event.clear()
        self.synchronized_since = None
        self.last_disconnect_at = now
        self.last_disconnect_reason = reason

    def _record_synchronized(self, now: float | None = None):
        now = time.time() if now is None else now
        self.synchronized = True
        self._synchronized_event.set()
        self.last_sync_at = now
        self.synchronized_since = now
        if self.successful_connection_count > 1:
            self.recovery_count += 1
            self.last_recovery_at = now

    async def wait_until_synchronized(self, timeout: float = 30.0) -> None:
        """Wait for a verified REST/WebSocket sequence bridge or fail closed."""
        await asyncio.wait_for(self._synchronized_event.wait(), timeout=max(0.1, float(timeout)))
        if not self.connected or not self.synchronized or self.last_update_id is None:
            raise RuntimeError(f"{self.symbol} lost synchronization during bootstrap")

    def _apply_snapshot_bridge(self, event: dict[str, Any]) -> bool:
        """Apply the first event bridging the REST snapshot before marking the book synced."""
        if not self._event_bridges_snapshot(event):
            return False
        # The first buffered event is validated by U/u snapshot overlap, not pu.
        if not self._apply_event(event, validate_previous_sequence=False):
            return False
        self._record_synchronized()
        # Publish the initial synchronized snapshot immediately. Previously the
        # normalized engine only received a book after a subsequent live depth
        # event, leaving the downstream book empty during quiet intervals and
        # after a successful REST/WebSocket bridge.
        self._emit_book_snapshot()
        logger.info(
            "Snapshot bridge synchronized: %s snapshot_id=%s bridge_U=%s bridge_u=%s bridge_pu=%s",
            self.symbol,
            self.last_update_id,
            event.get("U"),
            event.get("u"),
            event.get("pu"),
        )
        return True

    # --------------------------------------------------
    # Connection and synchronization
    # --------------------------------------------------

    async def _run_forever(self):
        while not self._stop_event.is_set():
            try:
                await self._connect_and_sync()

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                self.last_error = str(exc)
                self._record_disconnect(self.last_error)
                logger.exception("Binance order-book connection failed")

            else:
                if not self._stop_event.is_set():
                    self._record_disconnect(self.last_error or "WebSocket session ended")

            if not self._stop_event.is_set():
                await asyncio.sleep(3)

    async def consume_external_events(self, event_queue: asyncio.Queue, snapshot_semaphore: asyncio.Semaphore | None = None):
        """Synchronize this symbol from a shared multiplexed WebSocket event queue."""
        async def fetch_snapshot():
            if snapshot_semaphore is None:
                return await self._fetch_snapshot()
            async with snapshot_semaphore:
                return await self._fetch_snapshot()

        snapshot = await fetch_snapshot()
        if not isinstance(snapshot, dict) or not snapshot:
            raise RuntimeError("Binance Demo REST depth snapshot unavailable")
        async with self._lock:
            self._load_snapshot(snapshot)
        if self.last_update_id is None:
            raise RuntimeError("Binance Demo REST depth snapshot did not provide an update ID")
        # The REST snapshot already represents every queued delta with u <= its
        # update ID. Drop those before bridge search so slow snapshot responses do
        # not force consumers to drain an obsolete backlog one event at a time.
        discarded, retained = _discard_depth_events_covered_by_snapshot(event_queue, self.last_update_id)
        if discarded:
            logger.debug(
                "Discarded buffered depth events covered by initial snapshot: %s discarded=%s retained=%s",
                self.symbol, discarded, retained,
            )

        pending_event = None
        while not self.synchronized and not self._stop_event.is_set():
            event = pending_event if pending_event is not None else await event_queue.get()
            pending_event = None
            if self._event_bridges_snapshot(event):
                async with self._lock:
                    if not self._apply_snapshot_bridge(event):
                        self.sequence_gap_count += 1
                        raise RuntimeError("Snapshot bridge continuity validation failed")
            else:
                snapshot_id = self.last_update_id
                final_update_id = int(event.get("u", 0))
                first_update_id = int(event.get("U", 0))
                if snapshot_id is not None and final_update_id > snapshot_id and first_update_id > snapshot_id:
                    pending_event = event
                    _discard_depth_events_covered_by_snapshot(event_queue, snapshot_id)
                    snapshot = await fetch_snapshot()
                    if not isinstance(snapshot, dict) or not snapshot:
                        raise RuntimeError("Binance Demo REST depth resnapshot unavailable")
                    async with self._lock:
                        self._load_snapshot(snapshot)
                    if self.last_update_id is None:
                        raise RuntimeError("Binance Demo REST resnapshot did not provide an update ID")
                    _discard_depth_events_covered_by_snapshot(event_queue, self.last_update_id)

        if not self.synchronized:
            return

        while not self._stop_event.is_set():
            event = await event_queue.get()
            async with self._lock:
                if not self._apply_event(event):
                    self.sequence_gap_count += 1
                    self.synchronized = False
                    self.synchronized_since = None
                    self.last_error = "Order-book sequence gap; shared stream group requires resynchronization"
                    raise RuntimeError(self.last_error)
                self._emit_book_snapshot()

    async def _connect_and_sync(self):
        """
        Connect to the depth stream, buffer updates,
        load REST snapshot, and synchronize the book.
        """

        stream_url = (
            f"{self.websocket_base_url}/stream?streams="
            f"{self.stream_symbol}@depth@100ms/{self.stream_symbol}@aggTrade"
        )

        self._record_connection_attempt()
        # Bound simultaneous TLS/WebSocket handshakes across the full symbol set.
        # Release the semaphore after connection establishment; all qualified symbols
        # remain eligible and no top-N symbol cap is introduced.
        if self.connection_semaphore is not None:
            async with self.connection_semaphore:
                websocket_connection = await websockets.connect(
                    stream_url, ping_interval=20, ping_timeout=20,
                    close_timeout=5, max_size=2**20,
                )
        else:
            websocket_connection = await websockets.connect(
                stream_url, ping_interval=20, ping_timeout=20,
                close_timeout=5, max_size=2**20,
            )
        async with websocket_connection as websocket:

            self._record_connection_success()

            logger.info(
                "Connected to Binance stream: %s",
                self.symbol,
            )

            # Buffer events while the REST snapshot loads.
            event_queue: asyncio.Queue = asyncio.Queue()
            first_depth_event_logged = False

            async def collect_events():
                async for message in websocket:
                    payload = json.loads(message)
                    self.messages_received += 1
                    self.last_event_at = time.time()
                    event = payload.get("data", payload) if isinstance(payload, dict) else payload
                    stream_name = payload.get("stream", "") if isinstance(payload, dict) else ""
                    if stream_name.endswith("@aggTrade") or (isinstance(event, dict) and event.get("e") == "aggTrade"):
                        if self.on_trade:
                            try:
                                self.on_trade(event)
                            except Exception as exc:
                                logger.warning("Trade callback failed for %s: %s", self.symbol, exc)
                        continue
                    nonlocal first_depth_event_logged
                    if not first_depth_event_logged and isinstance(event, dict) and ("U" in event or "u" in event):
                        first_depth_event_logged = True
                        logger.info(
                            "First depth event received: %s snapshot_pending=%s U=%s u=%s",
                            self.symbol,
                            self.last_update_id,
                            event.get("U"),
                            event.get("u"),
                        )
                    await event_queue.put(event)

            collector_task = asyncio.create_task(
                collect_events()
            )

            try:
                snapshot = await self._fetch_snapshot()

                async with self._lock:
                    self._load_snapshot(snapshot)

                logger.info(
                    "REST depth snapshot loaded: %s snapshot_id=%s bid_levels=%s ask_levels=%s",
                    self.symbol,
                    self.last_update_id,
                    len(self.bids),
                    len(self.asks),
                )

                # Apply buffered events until the book is synchronized.
                # A stale trigger is held separately so its original order is
                # preserved while a replacement REST snapshot is fetched.
                pending_event = None
                while not self.synchronized:
                    if pending_event is not None:
                        event = pending_event
                        pending_event = None
                    else:
                        event = await event_queue.get()

                    if self._event_bridges_snapshot(event):
                        async with self._lock:
                            if not self._apply_snapshot_bridge(event):
                                self.sequence_gap_count += 1
                                self.last_error = (
                                    "Snapshot bridge event failed continuity validation; "
                                    "reconnecting for a fresh snapshot"
                                )
                                logger.warning(
                                    "Snapshot bridge validation failed: %s snapshot_id=%s U=%s u=%s",
                                    self.symbol,
                                    self.last_update_id,
                                    event.get("U"),
                                    event.get("u"),
                                )
                                return
                    else:
                        # Events already covered by the snapshot can be discarded.
                        # If the stream has advanced beyond the snapshot, the REST
                        # snapshot is stale relative to this stream: restart the
                        # connection and fetch a fresh snapshot instead of waiting
                        # forever for an overlap that may never arrive.
                        snapshot_id = self.last_update_id
                        final_update_id = int(event.get("u", 0))
                        first_update_id = int(event.get("U", 0))
                        if (
                            snapshot_id is not None
                            and final_update_id > snapshot_id
                            and first_update_id > snapshot_id
                        ):
                            self.last_error = (
                                "REST snapshot behind WebSocket stream; refreshing snapshot on current connection"
                            )
                            logger.warning(
                                "Snapshot too old for bridge; refreshing snapshot with buffered events retained: %s snapshot_id=%s U=%s u=%s pu=%s queued=%s",
                                self.symbol,
                                snapshot_id,
                                first_update_id,
                                final_update_id,
                                event.get("pu"),
                                event_queue.qsize(),
                            )
                            # Preserve events that may overlap the replacement snapshot.
                            # Only remove events already covered by the current snapshot.
                            pending_event = event
                            discarded_before, retained_before = _discard_depth_events_covered_by_snapshot(
                                event_queue, snapshot_id
                            )
                            logger.info(
                                "Filtered buffered depth events before snapshot refresh: %s discarded_covered=%s retained=%s",
                                self.symbol,
                                discarded_before,
                                retained_before,
                            )
                            snapshot = await self._fetch_snapshot()
                            async with self._lock:
                                self._load_snapshot(snapshot)
                            discarded_after, retained_after = _discard_depth_events_covered_by_snapshot(
                                event_queue, self.last_update_id
                            )
                            logger.info(
                                "REST snapshot refreshed on existing WebSocket: %s snapshot_id=%s discarded_covered=%s retained=%s",
                                self.symbol,
                                self.last_update_id,
                                discarded_after,
                                retained_after,
                            )
                            continue
                        logger.debug(
                            "Depth event did not bridge snapshot: %s snapshot_id=%s U=%s u=%s",
                            self.symbol,
                            self.last_update_id,
                            event.get("U"),
                            event.get("u"),
                        )

                logger.info(
                    "Order book synchronized: %s update_id=%s",
                    self.symbol,
                    self.last_update_id,
                )

                # Process live updates.
                while not self._stop_event.is_set():
                    event = await event_queue.get()

                    async with self._lock:
                        if not self._apply_event(event):
                            # A sequence gap occurred.
                            # Reconnect and obtain a fresh snapshot.
                            self.sequence_gap_count += 1
                            self.synchronized = False
                            self.synchronized_since = None
                            self.last_error = "Order-book sequence gap; reconnecting for snapshot recovery"
                            logger.warning(
                                "Order-book sequence gap detected"
                            )
                            return
                        self._emit_book_snapshot()

            finally:
                collector_task.cancel()

                try:
                    await collector_task
                except asyncio.CancelledError:
                    pass

    def _emit_book_snapshot(self):
        """Publish only a synchronized snapshot to the normalized engine."""
        if not self.on_book or not self.connected or not self.synchronized or self.last_update_id is None:
            return
        try:
            self.on_book({
                "symbol": self.symbol,
                "bids": [[p, q] for p, q in sorted(self.bids.items(), reverse=True)[:200]],
                "asks": [[p, q] for p, q in sorted(self.asks.items())[:200]],
                "last_update_id": self.last_update_id,
                "received_at_ms": int(time.time() * 1000),
            })
        except Exception as exc:
            logger.warning("Unified book callback failed: %s", exc)

    # --------------------------------------------------
    # REST snapshot
    # --------------------------------------------------

    async def _fetch_snapshot(self) -> dict[str, Any]:
        url = f"{self.rest_base_url}/fapi/v1/depth"

        params = {
            "symbol": self.symbol,
            "limit": self.snapshot_limit,
        }

        async with httpx.AsyncClient(
            timeout=10
        ) as client:

            response = await client.get(
                url,
                params=params,
            )

            response.raise_for_status()

            return response.json()

    # --------------------------------------------------
    # Order-book operations
    # --------------------------------------------------

    def _load_snapshot(self, snapshot: dict[str, Any]):
        self.bids = {
            float(price): float(quantity)
            for price, quantity in snapshot.get("bids", [])
            if float(quantity) > 0
        }

        self.asks = {
            float(price): float(quantity)
            for price, quantity in snapshot.get("asks", [])
            if float(quantity) > 0
        }

        self._trim_book_levels()
        self.last_update_id = int(
            snapshot["lastUpdateId"]
        )

        self.synchronized = False
        self.snapshot_count += 1
        self.last_error = None

    def _event_bridges_snapshot(
        self,
        event: dict[str, Any],
    ) -> bool:
        """
        Binance depth events contain:
        U = first update ID
        u = final update ID

        The first event after the snapshot must bridge
        the snapshot update ID.
        """

        if self.last_update_id is None:
            return False

        first_update_id = int(event["U"])
        final_update_id = int(event["u"])

        # USD-M Futures: accept the documented overlap (U <= snapshot < u)
        # or a direct continuation whose previous final ID equals the snapshot.
        # Events with u <= snapshot are already represented by REST.
        overlap = (
            first_update_id <= self.last_update_id
            and final_update_id > self.last_update_id
        )
        previous_final_id = event.get("pu")
        direct_continuation = False
        if previous_final_id is not None and final_update_id > self.last_update_id:
            try:
                direct_continuation = int(previous_final_id) == self.last_update_id
            except (TypeError, ValueError):
                direct_continuation = False
        return overlap or direct_continuation

    def _apply_event(
        self,
        event: dict[str, Any],
        *,
        validate_previous_sequence: bool = True,
    ) -> bool:
        """
        Apply a depth event.

        Returns False when a sequence gap is detected.
        """

        if self.last_update_id is None:
            return False

        first_update_id = int(event["U"])
        final_update_id = int(event["u"])

        # Ignore old events.
        if final_update_id <= self.last_update_id:
            return True

        # Snapshot-bridge events are validated by U/u overlap with the REST
        # snapshot. Only events after that bridge enforce pu continuity.
        if validate_previous_sequence:
            previous_final_id = event.get("pu")

            if previous_final_id is not None:
                if int(previous_final_id) != self.last_update_id:
                    return False

            elif first_update_id > self.last_update_id + 1:
                return False

        self._update_levels(
            self.bids,
            event.get("b", []),
        )

        self._update_levels(
            self.asks,
            event.get("a", []),
        )

        self._trim_book_levels()
        self.last_update_id = final_update_id
        # A progressing, accepted depth event—not mere message receipt—refreshes
        # the book's usable-data freshness clock.
        self.last_book_update_at = time.time()

        return True

    def _trim_book_levels(self):
        """Bound per-symbol order-book memory while retaining best executable levels."""
        if len(self.bids) > self.max_book_levels:
            keep = set(sorted(self.bids, reverse=True)[:self.max_book_levels])
            self.bids = {price: qty for price, qty in self.bids.items() if price in keep}
        if len(self.asks) > self.max_book_levels:
            keep = set(sorted(self.asks)[:self.max_book_levels])
            self.asks = {price: qty for price, qty in self.asks.items() if price in keep}

    @staticmethod
    def _update_levels(
        book: dict[float, float],
        updates: list[list[str]],
    ):
        for price_text, quantity_text in updates:
            price = float(price_text)
            quantity = float(quantity_text)

            if quantity == 0:
                book.pop(price, None)
            else:
                book[price] = quantity

    # --------------------------------------------------
    # API access methods
    # --------------------------------------------------

    async def get_status(self) -> dict[str, Any]:
        now = time.time()
        event_age = max(0.0, now - self.last_event_at) if self.last_event_at is not None else None
        sync_age = max(0.0, now - self.last_sync_at) if self.last_sync_at is not None else None
        recovery_age = max(0.0, now - self.last_recovery_at) if self.last_recovery_at is not None else None
        book_age = (
            max(0.0, now - self.last_book_update_at)
            if self.last_book_update_at is not None
            else None
        )
        stale = (
            not self.connected
            or not self.synchronized
            or book_age is None
            or book_age > self.stale_after_seconds
        )
        synchronized_duration = (
            max(0.0, now - self.synchronized_since)
            if self.synchronized and self.synchronized_since is not None
            else None
        )
        connected_duration = (
            max(0.0, now - self.connected_at)
            if self.connected and self.connected_at is not None
            else None
        )
        return {
            "symbol": self.symbol,
            "connected": self.connected,
            "synchronized": self.synchronized,
            "stale": stale,
            "fresh": not stale,
            "healthy": self.connected and self.synchronized and not stale,
            "stale_after_seconds": self.stale_after_seconds,
            "last_update_id": self.last_update_id,
            "last_error": self.last_error,
            "connected_duration_seconds": round(connected_duration, 3) if connected_duration is not None else None,
            "synchronized_duration_seconds": round(synchronized_duration, 3) if synchronized_duration is not None else None,
            "last_event_age_seconds": round(event_age, 3) if event_age is not None else None,
            "last_book_update_age_seconds": round(book_age, 3) if book_age is not None else None,
            "last_sync_age_seconds": round(sync_age, 3) if sync_age is not None else None,
            "last_disconnect_at": self.last_disconnect_at,
            "last_disconnect_reason": self.last_disconnect_reason,
            "connection_attempt_count": self.connection_attempt_count,
            "successful_connection_count": self.successful_connection_count,
            "reconnect_count": self.reconnect_count,
            "recovery_count": self.recovery_count,
            "last_reconnect_at": self.last_reconnect_at,
            "last_recovery_at": self.last_recovery_at,
            "last_recovery_age_seconds": round(recovery_age, 3) if recovery_age is not None else None,
            "messages_received": self.messages_received,
            "snapshot_count": self.snapshot_count,
            "sequence_gap_count": self.sequence_gap_count,
        }

    async def get_order_book(
        self,
        depth: int = 20,
    ) -> dict[str, Any] | None:

        async with self._lock:
            age_seconds = (
                max(0.0, time.time() - self.last_book_update_at)
                if self.last_book_update_at is not None
                else None
            )
            if (
                not self.connected
                or not self.synchronized
                or self.last_update_id is None
                or age_seconds is None
                or age_seconds > self.stale_after_seconds
            ):
                return None

            sorted_bids = sorted(
                self.bids.items(),
                key=lambda item: item[0],
                reverse=True,
            )[:depth]

            sorted_asks = sorted(
                self.asks.items(),
                key=lambda item: item[0],
            )[:depth]

            return {
                "last_update_id": self.last_update_id,
                "age_seconds": round(age_seconds, 3),
                "stale": False,
                "bids": [
                    [price, quantity]
                    for price, quantity in sorted_bids
                ],
                "asks": [
                    [price, quantity]
                    for price, quantity in sorted_asks
                ],
            }
