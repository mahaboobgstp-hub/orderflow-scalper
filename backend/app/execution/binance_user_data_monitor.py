import asyncio
import json
import logging
from urllib.parse import urlparse

import websockets

logger = logging.getLogger("orderflow-scalper.binance-user-stream")


class BinanceDemoUserDataMonitor:
    """Demo private stream; dispatches reservation-scoped events without global REST reconciliation."""

    def __init__(self, *, client, on_event=None, on_algo_event=None, on_disconnect=None, reconnect_delay: float = 3.0):
        self.client = client
        self.on_event = on_event
        self.on_algo_event = on_algo_event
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
            await self.on_event(event)
        elif event_type == "ALGO_UPDATE":
            # Binance USD-M Futures documents Algo details under "ao". Keep
            # compatibility with older "o" payloads, and log only an explicit
            # allowlist: never dump the complete private-stream event.
            algo = event.get("ao") if isinstance(event.get("ao"), dict) else (
                event.get("o") if isinstance(event.get("o"), dict) else {}
            )
            def safe_text(value, limit=240):
                return str(value if value is not None else "").replace("\\r", " ").replace("\\n", " ")[:limit]
            logger.info(
                "BINANCE_ALGO_UPDATE_DIAGNOSTICS symbol=%s client_algo_id=%s algo_id=%s "
                "algo_type=%s order_type=%s status=%s side=%s position_side=%s "
                "trigger_price=%s order_price=%s working_type=%s close_position=%s "
                "reduce_only=%s actual_order_id=%s avg_price=%s executed_qty=%s "
                "actual_order_type=%s trigger_time=%s failure_reason=%s "
                "event_time=%s transaction_time=%s futures_segment=%s activated=%s",
                safe_text(algo.get("s")), safe_text(algo.get("caid")), safe_text(algo.get("aid")),
                safe_text(algo.get("at")), safe_text(algo.get("o")), safe_text(algo.get("X")),
                safe_text(algo.get("S")), safe_text(algo.get("ps")), safe_text(algo.get("tp") or algo.get("sp")),
                safe_text(algo.get("p")), safe_text(algo.get("wt")), safe_text(algo.get("cp")),
                safe_text(algo.get("R")), safe_text(algo.get("ai")), safe_text(algo.get("ap")),
                safe_text(algo.get("aq")), safe_text(algo.get("act")), safe_text(algo.get("tt")),
                safe_text(algo.get("rm")), safe_text(event.get("E")), safe_text(event.get("T")),
                safe_text(event.get("fs")), safe_text(algo.get("ia")),
            )
            if self.on_algo_event is not None:
                # Keep conditional Algo events on a dedicated, symbol-scoped path.
                # Normalize current "ao" and legacy "o" payloads for consumers.
                normalized_event = dict(event)
                normalized_event["o"] = dict(algo)
                await self.on_algo_event(normalized_event)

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
            "algo_order_event_processor": self.on_algo_event is not None,
        }
