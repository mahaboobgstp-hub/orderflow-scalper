import asyncio
import json
import logging
from urllib.parse import urlparse

import websockets

logger = logging.getLogger("orderflow-scalper.binance-user-stream")


class BinanceDemoUserDataMonitor:
    """Demo private stream; dispatches reservation-scoped events without global REST reconciliation."""

    def __init__(self, *, client, on_event=None, on_disconnect=None, reconnect_delay: float = 3.0):
        self.client = client
        self.on_event = on_event
        self.on_disconnect = on_disconnect
        self.reconnect_delay = max(1.0, min(30.0, float(reconnect_delay)))
        self._stop = asyncio.Event()
        self._task = None
        self._listen_key = None
        self.last_event = None
        self.connected = False
        self.last_error = None

    async def start(self):
        if self._task and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self.run(), name="binance-demo-user-data-stream")

    async def stop(self):
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self.connected = False

    async def _handle_event(self, event: dict):
        if not isinstance(event, dict):
            return
        event_type = str(event.get("e") or "")
        self.last_event = {"event": event_type, "event_time": event.get("E")}
        logger.info(
            "Binance Demo private user-stream event received: event=%s event_time=%s",
            event_type or "UNKNOWN",
            event.get("E"),
        )
        if event_type == "ORDER_TRADE_UPDATE" and self.on_event is not None:
            # Resolve this exact order/reservation from authoritative Binance
            # order/trade history. Never launch an account-wide reconciliation.
            await self.on_event(event)

    async def _notify_disconnect(self):
        if self.on_disconnect is not None:
            try:
                await self.on_disconnect()
            except Exception:
                logger.exception("Binance Demo private-stream disconnect handler failed")

    async def run(self):
        while not self._stop.is_set():
            try:
                self._listen_key = await self.client.create_user_data_listen_key()
                url = self.client.user_data_stream_url(self._listen_key)
                parsed = urlparse(url)
                if parsed.scheme != "wss" or parsed.hostname != "demo-fstream.binance.com":
                    raise RuntimeError("Unsafe Binance Demo user-stream host")
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, close_timeout=5) as socket:
                    self.connected = True
                    self.last_error = None
                    logger.info("Binance Demo private user stream connected; global reconciliation is retired")
                    keepalive = asyncio.create_task(self._keepalive())
                    try:
                        async for raw in socket:
                            if self._stop.is_set():
                                break
                            event = json.loads(raw)
                            if isinstance(event, dict):
                                await self._handle_event(event)
                        if not self._stop.is_set():
                            await self._notify_disconnect()
                    finally:
                        keepalive.cancel()
                        try:
                            await keepalive
                        except asyncio.CancelledError:
                            pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = type(exc).__name__
                logger.warning("Binance Demo private user stream disconnected: %s", type(exc).__name__)
                if not self._stop.is_set():
                    await self._notify_disconnect()
            finally:
                self.connected = False
            if not self._stop.is_set():
                await asyncio.sleep(self.reconnect_delay)

    async def _keepalive(self):
        while not self._stop.is_set() and self._listen_key:
            await asyncio.sleep(30 * 60)
            if not self._stop.is_set():
                await self.client.keepalive_user_data_listen_key(self._listen_key)

    def status(self):
        return {
            "mode": "BINANCE_FUTURES_DEMO_ONLY",
            "connected": self.connected,
            "last_event": self.last_event,
            "last_error": self.last_error,
            "global_reconciliation_enabled": False,
            "reconciliation_on_connect_and_events": False,
            "reservation_event_processing": self.on_event is not None,
            "entry_fill_event_processor": self.on_event is not None,
        }



class BinanceLiveUserDataMonitor(BinanceDemoUserDataMonitor):
    """Independent Live private stream; disconnect handling remains reservation-scoped."""

    def __init__(self, *, client, on_event=None, on_disconnect=None, on_reconcile=None, reconnect_delay: float = 3.0):
        import re
        self.on_reconcile = on_reconcile
        self._live_stream_url_builder = lambda key: ("wss://fstream.binance.com/ws/" + str(key).strip() if re.fullmatch(r"[A-Za-z0-9_-]{20,256}", str(key or "").strip()) else (_ for _ in ()).throw(RuntimeError("Invalid Binance Live listenKey.")))
        super().__init__(client=client, on_event=on_event, on_disconnect=on_disconnect, reconnect_delay=reconnect_delay)

    async def _handle_event(self, event: dict):
        if not isinstance(event, dict):
            return
        event_type = str(event.get("e") or "")
        self.last_event = {"event": event_type, "event_time": event.get("E")}
        logger.info("Binance Live private user-stream event received: event=%s event_time=%s", event_type or "UNKNOWN", event.get("E"))
        if event_type == "ORDER_TRADE_UPDATE" and self.on_event is not None:
            await self.on_event(event)
        if event_type in {"ORDER_TRADE_UPDATE", "ACCOUNT_UPDATE", "ALGO_UPDATE", "ACCOUNT_CONFIG_UPDATE"} and self.on_reconcile is not None:
            await self.on_reconcile("LIVE_PRIVATE_" + event_type)

    async def run(self):
        while not self._stop.is_set():
            try:
                self._listen_key = await self.client.create_user_data_listen_key()
                url = self._live_stream_url_builder(self._listen_key)
                parsed = urlparse(url)
                if parsed.scheme != "wss" or parsed.hostname != "fstream.binance.com" or parsed.path != "/ws/" + self._listen_key or parsed.query or parsed.fragment:
                    raise RuntimeError("Unsafe Binance Live private user-stream host")
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, close_timeout=5) as socket:
                    self.last_error = None
                    logger.info("Binance Live private user stream connected; verifying reconciliation before marking ready")
                    if self.on_reconcile is not None:
                        await self.on_reconcile("LIVE_PRIVATE_STREAM_CONNECTED")
                    self.connected = True
                    keepalive = asyncio.create_task(self._keepalive())
                    try:
                        async for raw in socket:
                            if self._stop.is_set():
                                break
                            event = json.loads(raw)
                            if isinstance(event, dict):
                                await self._handle_event(event)
                        if not self._stop.is_set():
                            await self._notify_disconnect()
                    finally:
                        keepalive.cancel()
                        try:
                            await keepalive
                        except asyncio.CancelledError:
                            pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = type(exc).__name__
                logger.warning("Binance Live private user stream disconnected: %s", type(exc).__name__)
                if not self._stop.is_set():
                    await self._notify_disconnect()
            finally:
                self.connected = False
            if not self._stop.is_set():
                await asyncio.sleep(self.reconnect_delay)

    def status(self):
        result = super().status()
        result["mode"] = "BINANCE_FUTURES_LIVE"
        result["stream_host"] = "fstream.binance.com"
        result["global_reconciliation_enabled"] = self.on_reconcile is not None
        result["reconciliation_on_connect_and_events"] = self.on_reconcile is not None
        return result
