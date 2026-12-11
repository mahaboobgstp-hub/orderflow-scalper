import asyncio
import json
import logging
from urllib.parse import urlparse

import websockets

logger = logging.getLogger("orderflow-scalper.binance-user-stream")


def _private_stream_reconciliation_is_safe(result: dict) -> bool:
    """Ignore manual-only historical audit debt, never active-state or autonomous failures."""
    if result.get("complete") is True:
        return True
    return (
        result.get("active_state_complete") is True
        and result.get("manual_state_complete") is True
        and result.get("autonomous_state_complete") is True
        and result.get("autonomous_historical_breach_audit_complete",
                       result.get("historical_breach_audit_complete")) is True
        and not result.get("manual_failures")
        and not result.get("autonomous_failures")
        and not result.get("account_state_mismatches")
    )


class BinanceDemoUserDataMonitor:
    """Environment-scoped private order stream; Demo defaults remain unchanged."""

    def __init__(self, *, client, on_reconcile, on_event=None, reconnect_delay: float = 3.0,
                 stream_host: str = "demo-fstream.binance.com", mode: str = "BINANCE_FUTURES_DEMO_ONLY",
                 stream_url_builder=None):
        if stream_host not in {"demo-fstream.binance.com", "fstream.binance.com"}:
            raise ValueError("Unsupported Binance Futures private-stream host.")
        if mode not in {"BINANCE_FUTURES_DEMO_ONLY", "BINANCE_FUTURES_LIVE"}:
            raise ValueError("Unsupported Binance Futures execution mode.")
        self.client = client
        self.stream_host = stream_host
        self.mode = mode
        self.stream_url_builder = stream_url_builder
        self.on_reconcile = on_reconcile
        self.on_event = on_event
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
        self._task = asyncio.create_task(self.run(), name="binance-user-data-stream-" + self.mode.lower())

    async def stop(self):
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self.connected = False

    async def _reconcile(self, reason: str):
        try:
            result = await self.on_reconcile(reason)
            if not isinstance(result, dict) or not _private_stream_reconciliation_is_safe(result):
                raise RuntimeError("REST active/autonomous exchange reconciliation did not complete")
            self.last_error = None
        except Exception as exc:
            self.last_error = type(exc).__name__
            logger.exception("Binance %s user-stream reconciliation failed; execution must remain halted", self.mode)
            try:
                self.client  # retain explicit client ownership; halt is performed by callback/service
            finally:
                raise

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
            # Process the entry event first. The callback must fetch authoritative
            # REST order/trade data; the WebSocket message itself is never booked.
            await self.on_event(event)
        if event_type in {"ORDER_TRADE_UPDATE", "ALGO_UPDATE", "ACCOUNT_UPDATE",
                          "CONDITIONAL_ORDER_TRIGGER_REJECT", "listenKeyExpired"}:
            await self._reconcile("USER_STREAM_" + event_type)

    async def run(self):
        while not self._stop.is_set():
            try:
                self._listen_key = await self.client.create_user_data_listen_key()
                await self._reconcile("USER_STREAM_CONNECT")
                if self.stream_url_builder is not None:
                    url = self.stream_url_builder(self._listen_key)
                else:
                    url = self.client.user_data_stream_url(self._listen_key)
                parsed = urlparse(url)
                expected_path = "/ws/" + self._listen_key
                if parsed.scheme != "wss" or parsed.hostname != self.stream_host or parsed.path != expected_path or parsed.query or parsed.fragment:
                    raise RuntimeError("Unsafe Binance Futures private user-stream host")
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, close_timeout=5) as socket:
                    self.connected = True
                    self.last_error = None
                    logger.info("Binance Demo private user stream connected after successful REST reconciliation")
                    keepalive = asyncio.create_task(self._keepalive())
                    try:
                        async for raw in socket:
                            if self._stop.is_set():
                                break
                            event = json.loads(raw)
                            if not isinstance(event, dict):
                                continue
                            await self._handle_event(event)
                            event_type = str(event.get("e") or "")
                            if event_type == "listenKeyExpired":
                                break
                        if not self._stop.is_set():
                            await self.on_reconcile("USER_STREAM_DISCONNECTED")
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
                logger.warning("Binance Demo user stream disconnected; REST reconciliation required: %s", type(exc).__name__)
                try:
                    await self.on_reconcile("USER_STREAM_DISCONNECTED")
                except Exception:
                    pass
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
            "mode": self.mode,
            "connected": self.connected,
            "last_event": self.last_event,
            "last_error": self.last_error,
            "reconciliation_on_connect_and_events": True,
            "entry_fill_event_processor": self.on_event is not None,
        }


class BinanceLiveUserDataMonitor(BinanceDemoUserDataMonitor):
    """Live private stream using independent Live client, callbacks and reconciliation state."""

    def __init__(self, *, client, on_reconcile, on_event=None, reconnect_delay: float = 3.0):
        import re
        def build_live_stream_url(listen_key: str) -> str:
            key = str(listen_key or "").strip()
            if not re.fullmatch(r"[A-Za-z0-9_-]{20,256}", key):
                raise RuntimeError("Invalid Binance Live listenKey.")
            return "wss://fstream.binance.com/ws/" + key
        super().__init__(client=client, on_reconcile=on_reconcile, on_event=on_event,
                         reconnect_delay=reconnect_delay, stream_host="fstream.binance.com",
                         mode="BINANCE_FUTURES_LIVE", stream_url_builder=build_live_stream_url)
