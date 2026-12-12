"""Bounded multi-symbol Binance USD-M Futures demo order-book feeder.

Each symbol uses the existing sequence-synchronized REST snapshot + depth WebSocket
implementation. This module manages symbol streams only; it never places orders.
"""
from __future__ import annotations

import asyncio
import inspect
from collections import deque
import hashlib
import json
import logging
import math
import time

import websockets
from typing import Callable, Any

from app.market_data.backend_stream import BinanceOrderBookStream

logger = logging.getLogger(__name__)


class MultiSymbolOrderBookFeeder:
    def __init__(
        self,
        on_book: Callable[[dict[str, Any]], None],
        on_trade: Callable[[dict[str, Any]], None] | None = None,
        max_symbols: int | None = None,
        max_concurrent_handshakes: int = 4,
        environment: str = "DEMO",
        on_environment_change: Callable[[str], Any] | None = None,
    ):
        self.on_environment_change = on_environment_change
        self.environment = str(environment or "DEMO").strip().upper()
        endpoints = {
            "DEMO": ("https://demo-fapi.binance.com", "wss://demo-fstream.binance.com"),
            "LIVE": ("https://fapi.binance.com", "wss://fstream.binance.com"),
        }
        if self.environment not in endpoints:
            raise ValueError("Unsupported Binance Futures feeder environment.")
        self.rest_base_url, self.websocket_base_url = endpoints[self.environment]
        self.on_book = on_book
        self.on_trade = on_trade
        self.max_symbols = max(1, int(max_symbols)) if max_symbols is not None else None
        self.max_concurrent_handshakes = max(1, int(max_concurrent_handshakes))
        self.connection_semaphore = asyncio.Semaphore(self.max_concurrent_handshakes)
        self.snapshot_semaphore = asyncio.Semaphore(4)
        # Snapshot capacity alone is not enough: consumers waiting for a REST
        # slot still buffer live depth events. Admit at most four symbols across
        # all eight groups into bootstrap until each has a verified sequence bridge.
        self.bootstrap_capacity = 4
        self._bootstrap_in_use = 0
        self._bootstrap_condition = asyncio.Condition()
        self._bootstrap_waiters = deque()
        self.streams: dict[str, BinanceOrderBookStream] = {}
        self._group_symbols: dict[int, list[str]] = {}
        self._group_tasks: dict[int, asyncio.Task] = {}
        self._group_stop_events: dict[int, asyncio.Event] = {}
        self._group_update_queues: dict[int, asyncio.Queue] = {}
        self._book_update_queue: asyncio.Queue = asyncio.Queue(maxsize=2048)
        self._depth_queues: dict[str, asyncio.Queue] = {}
        self._depth_queue_overflow_count = 0
        self._last_depth_queue_overflow: dict[str, Any] | None = None
        self._subscription_command_count = 0
        self._subscription_ack_count = 0
        self._subscription_error_count = 0
        self._subscription_timeout_count = 0
        self._last_subscription_update_at = None
        self._last_subscription_error = None
        self._last_subscription_ack_request_id = None
        self._last_subscription_ack_method = None
        self._last_subscription_ack_parameter_count = 0
        self._last_subscription_ack_latency_ms = None
        self._lock = asyncio.Lock()

    @staticmethod
    def normalize(symbol: str) -> str:
        return str(symbol or "").upper().strip()

    @staticmethod
    def _group_for_symbol(symbol: str) -> int:
        # Stable hashing keeps symbols in the same shared socket group between scans.
        return hashlib.sha1(symbol.encode("utf-8")).digest()[0] % 8

    @staticmethod
    def _bootstrap_batches(symbols: list[str], batch_size: int = 4):
        """Yield deterministic, bounded symbol batches for sequence-safe bootstrap."""
        size = max(1, int(batch_size))
        ordered = sorted(set(symbols))
        for offset in range(0, len(ordered), size):
            yield ordered[offset:offset + size]

    async def _acquire_bootstrap_slots(self, count: int) -> None:
        """Atomically reserve capacity for a complete symbol bootstrap batch."""
        requested = max(1, int(count))
        if requested > self.bootstrap_capacity:
            raise ValueError(
                f"Bootstrap batch of {requested} exceeds global capacity {self.bootstrap_capacity}"
            )
        ticket = object()
        async with self._bootstrap_condition:
            self._bootstrap_waiters.append((ticket, requested))
            try:
                await self._bootstrap_condition.wait_for(
                    lambda: (
                        bool(self._bootstrap_waiters)
                        and self._bootstrap_waiters[0][0] is ticket
                        and self._bootstrap_in_use + requested <= self.bootstrap_capacity
                    )
                )
                self._bootstrap_waiters.popleft()
                self._bootstrap_in_use += requested
                self._bootstrap_condition.notify_all()
            except BaseException:
                self._bootstrap_waiters = deque(
                    entry for entry in self._bootstrap_waiters if entry[0] is not ticket
                )
                self._bootstrap_condition.notify_all()
                raise

    async def _release_bootstrap_slots(self, count: int) -> None:
        """Release a previously acquired bootstrap batch and wake waiting groups."""
        released = max(1, int(count))
        async with self._bootstrap_condition:
            if released > self._bootstrap_in_use:
                raise RuntimeError("Bootstrap admission slot release exceeds active reservations")
            self._bootstrap_in_use -= released
            self._bootstrap_condition.notify_all()

    async def _stop_group(self, group_id: int):
        stop_event = self._group_stop_events.pop(group_id, None)
        task = self._group_tasks.pop(group_id, None)
        if stop_event:
            stop_event.set()
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def set_symbols(self, symbols: list[str]) -> dict[str, Any]:
        requested = []
        for raw in symbols:
            symbol = self.normalize(raw)
            if symbol and symbol.isalnum() and symbol.endswith("USDT") and symbol not in requested:
                requested.append(symbol)
        if self.max_symbols is not None:
            requested = requested[: self.max_symbols]

        desired: dict[int, list[str]] = {}
        for symbol in requested:
            desired.setdefault(self._group_for_symbol(symbol), []).append(symbol)
        for members in desired.values():
            members.sort()

        async with self._lock:
            all_groups = set(self._group_symbols) | set(desired)
            started, stopped = [], []
            for group_id in sorted(all_groups):
                old_symbols = self._group_symbols.get(group_id, [])
                new_symbols = desired.get(group_id, [])
                group_task = self._group_tasks.get(group_id)
                # Keep healthy sockets untouched, but recover a group whose task
                # exited unexpectedly even when Stage 1 membership is unchanged.
                if old_symbols == new_symbols and group_task is not None and not group_task.done():
                    continue
                added = sorted(set(new_symbols) - set(old_symbols))
                removed = sorted(set(old_symbols) - set(new_symbols))
                started.extend(added)
                stopped.extend(removed)
                if not new_symbols:
                    await self._stop_group(group_id)
                    self._group_symbols.pop(group_id, None)
                    self._group_update_queues.pop(group_id, None)
                    for symbol in removed:
                        stream = self.streams.pop(symbol, None)
                        if stream:
                            await stream.stop()
                    continue

                for symbol in added:
                    stream_kwargs = {
                        "symbol": symbol,
                        "on_book": self._handle_book_update,
                        "on_trade": self.on_trade,
                    }
                    # Test doubles and compatible adapters may expose only the
                    # original constructor. Pass environment endpoints only when
                    # the active stream implementation explicitly supports them.
                    stream_parameters = inspect.signature(BinanceOrderBookStream).parameters
                    if "rest_base_url" in stream_parameters and "websocket_base_url" in stream_parameters:
                        stream_kwargs["rest_base_url"] = self.rest_base_url
                        stream_kwargs["websocket_base_url"] = self.websocket_base_url
                    self.streams[symbol] = BinanceOrderBookStream(**stream_kwargs)
                self._group_symbols[group_id] = list(new_symbols)
                update_queue = self._group_update_queues.get(group_id)
                if update_queue is None or group_id not in self._group_tasks or self._group_tasks[group_id].done():
                    stop_event = asyncio.Event()
                    update_queue = asyncio.Queue()
                    self._group_stop_events[group_id] = stop_event
                    self._group_update_queues[group_id] = update_queue
                    self._group_tasks[group_id] = asyncio.create_task(
                        self._run_group_forever(group_id, list(new_symbols), stop_event, update_queue)
                    )
                else:
                    # The running socket applies this membership delta with Binance
                    # SUBSCRIBE/UNSUBSCRIBE; unaffected symbol streams stay connected.
                    await update_queue.put(list(new_symbols))
                    # Remove retired symbols from the public active-stream registry
                    # immediately; the group task still owns their objects long
                    # enough to cancel their consumers and send UNSUBSCRIBE.
                    for symbol in removed:
                        self.streams.pop(symbol, None)

        return {
            "requested": requested, "started": started, "stopped": stopped,
            "active": sorted(self.streams), "websocket_group_count": len(self._group_tasks),
        }

    def _handle_book_update(self, book: dict[str, Any]):
        """Fan out synchronized book updates to the market-data store and Stage 3."""
        if self.on_book:
            try:
                self.on_book(book)
            except Exception:
                logger.exception("Normalized market-data callback failed for %s", book.get("symbol"))
        symbol = str(book.get("symbol", "")).upper()
        if not symbol:
            return
        update = {"symbol": symbol, "last_update_id": book.get("last_update_id"), "received_at_ms": book.get("received_at_ms")}
        try:
            self._book_update_queue.put_nowait(update)
        except asyncio.QueueFull:
            # Preserve the newest notification for every symbol under pressure.
            # A blind FIFO eviction can starve a quieter symbol behind a fast one.
            latest_by_symbol = {symbol: update}
            retained_order = []
            while True:
                try:
                    queued = self._book_update_queue.get_nowait()
                    self._book_update_queue.task_done()
                except asyncio.QueueEmpty:
                    break
                queued_symbol = str(queued.get("symbol", "")).upper()
                if queued_symbol and queued_symbol != symbol:
                    if queued_symbol not in latest_by_symbol:
                        retained_order.append(queued_symbol)
                    # Iteration is FIFO, so the last queued update wins.
                    latest_by_symbol[queued_symbol] = queued
            for queued_symbol in retained_order:
                if queued_symbol == symbol:
                    continue
                try:
                    self._book_update_queue.put_nowait(latest_by_symbol[queued_symbol])
                except asyncio.QueueFull:
                    logger.error("Unable to retain latest Stage 3 notification for %s", queued_symbol)
                    break
            try:
                self._book_update_queue.put_nowait(update)
            except asyncio.QueueFull:
                logger.error("Stage 3 notification queue full after coalescing; latest update deferred for %s", symbol)

    async def next_book_update(self):
        """Await the next synchronized per-symbol book update."""
        return await self._book_update_queue.get()

    def _enqueue_depth_event(self, event_queue: asyncio.Queue, event: dict[str, Any], symbol: str) -> None:
        """Enqueue without growing memory; overflow forces caller resynchronization."""
        try:
            event_queue.put_nowait(event)
        except asyncio.QueueFull as exc:
            self._depth_queue_overflow_count += 1
            self._last_depth_queue_overflow = {
                "symbol": symbol, "queue_depth": event_queue.qsize(),
                "queue_capacity": event_queue.maxsize, "occurred_at_ms": int(time.time() * 1000),
            }
            raise RuntimeError(f"Depth event backlog exceeded for {symbol}; forcing safe resynchronization") from exc

    async def _run_group_forever(
        self, group_id: int, symbols: list[str], stop_event: asyncio.Event,
        update_queue: asyncio.Queue,
    ):
        """Keep one combined socket alive while applying incremental membership changes."""
        while not stop_event.is_set():
            # A membership change can race the first scheduling turn of this task.
            # Always bootstrap from the latest desired registry, not the stale
            # symbol list captured by create_task().
            symbols = list(self._group_symbols.get(group_id, symbols))
            if not symbols:
                return
            all_symbols = sorted(symbol for symbol in symbols if symbol in self.streams)
            if not all_symbols:
                await asyncio.sleep(0.05)
                continue
            # Bootstrap in small bounded waves. Two symbols per group allow
            # sixteen concurrent consumers across eight groups while the shared
            # four-slot snapshot semaphore limits REST pressure. Every wave still
            # waits for sequence-verified books before the next wave is admitted.
            bootstrap_batch_size = 2
            # Keep reconnect bootstrap deterministic: the first symbol is
            # established by the URL, and all later members—including those
            # restored after a reconnect—must use acknowledged SUBSCRIBE waves.
            symbols = all_symbols[:1]
            streams = {symbol: self.streams[symbol] for symbol in symbols}
            members = set(symbols)
            queues = {symbol: asyncio.Queue(maxsize=128) for symbol in symbols}
            self._depth_queues.update(queues)
            consumers: dict[str, asyncio.Task] = {}
            consumer_failure = asyncio.Event()
            reader_task = None
            update_task = None
            try:
                for stream in streams.values():
                    stream._record_connection_attempt()
                stream_names = []
                for symbol in symbols:
                    lower = symbol.lower()
                    stream_names.extend((f"{lower}@depth@100ms", f"{lower}@aggTrade"))
                stream_url = self.websocket_base_url + "/stream?streams=" + "/".join(stream_names)
                # Reserve global bootstrap capacity before opening this group's
                # socket. Otherwise groups waiting for a snapshot slot still receive
                # depth events and can overflow their per-symbol queues.
                initial_bootstrap_slots = 0
                logger.info(
                    "BINANCE_DEMO_BOOTSTRAP_SLOT_WAIT group=%s phase=initial requested=1 in_use=%s",
                    group_id, self._bootstrap_in_use,
                )
                await self._acquire_bootstrap_slots(1)
                initial_bootstrap_slots = 1
                logger.info(
                    "BINANCE_DEMO_BOOTSTRAP_SLOT_GRANTED group=%s phase=initial in_use=%s",
                    group_id, self._bootstrap_in_use,
                )
                async with self.connection_semaphore:
                    websocket_connection = await websockets.connect(
                        stream_url, ping_interval=20, ping_timeout=20,
                        close_timeout=5, max_size=2**20,
                    )
                async with websocket_connection as websocket:
                    for stream in streams.values():
                        stream._record_connection_success()

                    def start_consumer(symbol: str):
                        task = asyncio.create_task(
                            streams[symbol].consume_external_events(queues[symbol], self.snapshot_semaphore)
                        )
                        consumers[symbol] = task
                        def notice_unexpected_exit(done_task):
                            if not done_task.cancelled() and done_task.exception() is not None:
                                consumer_failure.set()
                        task.add_done_callback(notice_unexpected_exit)

                    for symbol in symbols:
                        start_consumer(symbol)

                    request_id = 1
                    pending_control_acks: dict[int, asyncio.Future] = {}

                    async def send_control(method: str, params: list[str], control_id: int):
                        future = asyncio.get_running_loop().create_future()
                        pending_control_acks[control_id] = future
                        request_started = time.monotonic()
                        try:
                            await websocket.send(json.dumps({"method": method, "params": params, "id": control_id}))
                            self._subscription_command_count += 1
                            # A subscription is not considered active until Binance
                            # acknowledges the exact request. Timeout/rejection tears
                            # down this group so reconnect rebuilds the desired set.
                            result = await asyncio.wait_for(future, timeout=5.0)
                            latency_ms = round((time.monotonic() - request_started) * 1000, 2)
                            self._subscription_ack_count += 1
                            self._last_subscription_update_at = time.time()
                            self._last_subscription_error = None
                            self._last_subscription_ack_request_id = control_id
                            self._last_subscription_ack_method = method
                            self._last_subscription_ack_parameter_count = len(params)
                            self._last_subscription_ack_latency_ms = latency_ms
                            logger.info(
                                "BINANCE_DEMO_SUBSCRIPTION_ACK group=%s request_id=%s method=%s parameter_count=%s latency_ms=%s result=%s",
                                group_id, control_id, method, len(params), latency_ms, result,
                            )
                            return result
                        except asyncio.TimeoutError:
                            self._subscription_timeout_count += 1
                            self._last_subscription_error = f"{method} acknowledgement timed out"
                            logger.error(
                                "BINANCE_DEMO_SUBSCRIPTION_ACK_TIMEOUT group=%s request_id=%s method=%s parameter_count=%s",
                                group_id, control_id, method, len(params),
                            )
                            raise
                        except Exception as exc:
                            self._subscription_error_count += 1
                            self._last_subscription_error = f"{method}_FAILED: {type(exc).__name__}: {str(exc)[:160]}"
                            logger.error(
                                "BINANCE_DEMO_SUBSCRIPTION_ACK_REJECTED group=%s request_id=%s method=%s parameter_count=%s error=%s",
                                group_id, control_id, method, len(params), type(exc).__name__,
                            )
                            raise
                        finally:
                            pending_control_acks.pop(control_id, None)
                            if not future.done():
                                future.cancel()

                    async def dispatch_events():
                        async for message in websocket:
                            payload = json.loads(message)
                            if not isinstance(payload, dict):
                                continue
                            # Binance control-plane acknowledgements have an id/result
                            # and must never enter the market-data event path.
                            if "id" in payload and ("result" in payload or "code" in payload):
                                ack = pending_control_acks.get(int(payload["id"]))
                                if ack is not None and not ack.done():
                                    if payload.get("code") is not None:
                                        ack.set_exception(RuntimeError(f"Binance {payload.get('code')}: {payload.get('msg', 'subscription control rejected')}"))
                                    else:
                                        ack.set_result(payload.get("result"))
                                continue
                            event = payload.get("data", payload)
                            stream_name = str(payload.get("stream", "")).lower()
                            if not isinstance(event, dict):
                                continue
                            symbol = str(event.get("s") or stream_name.split("@", 1)[0]).upper()
                            stream = streams.get(symbol)
                            if stream is None:
                                continue
                            stream.messages_received += 1
                            stream.last_event_at = time.time()
                            if stream_name.endswith("@aggtrade") or event.get("e") == "aggTrade":
                                if self.on_trade:
                                    try:
                                        self.on_trade(event)
                                    except Exception as exc:
                                        logger.warning("Trade callback failed for %s: %s", symbol, exc)
                            elif "@depth" in stream_name or ("U" in event and "u" in event):
                                stream.depth_events_received += 1
                                stream.last_depth_event_at = time.time()
                                try:
                                    stream.last_depth_first_update_id = int(event.get("U"))
                                    stream.last_depth_final_update_id = int(event.get("u"))
                                    previous_id = event.get("pu")
                                    stream.last_depth_previous_final_id = int(previous_id) if previous_id is not None else None
                                except (TypeError, ValueError):
                                    stream.last_error = "Invalid Binance depth event sequence fields"
                                self._enqueue_depth_event(queues[symbol], event, symbol)

                    async def apply_membership_updates():
                        nonlocal request_id
                        while not stop_event.is_set():
                            await update_queue.get()
                            # Coalesce rapid Stage 2 changes and apply only the latest
                            # desired membership, preventing orphan subscriptions.
                            while True:
                                try:
                                    update_queue.get_nowait()
                                except asyncio.QueueEmpty:
                                    break
                            desired_members = set(self._group_symbols.get(group_id, []))
                            # A symbol can be removed and re-added while an earlier
                            # delta is queued. Compare stream identity as well as name.
                            replacements = sorted(
                                symbol for symbol in (desired_members & members)
                                if symbol in streams and self.streams.get(symbol) is not streams[symbol]
                            )
                            removals = sorted((members - desired_members) | set(replacements))
                            additions = sorted((desired_members - members) | set(replacements))
                            if removals:
                                params = []
                                for symbol in removals:
                                    lower = symbol.lower()
                                    params.extend((f"{lower}@depth@100ms", f"{lower}@aggTrade"))
                                await send_control("UNSUBSCRIBE", params, request_id)
                                request_id += 1
                                for symbol in removals:
                                    task = consumers.pop(symbol, None)
                                    if task:
                                        task.cancel()
                                        await asyncio.gather(task, return_exceptions=True)
                                    stream = streams.pop(symbol, None)
                                    queues.pop(symbol, None)
                                    self._depth_queues.pop(symbol, None)
                                    if stream:
                                        stream._record_disconnect("dynamic_unsubscribe")
                                        await stream.stop()
                                members.difference_update(removals)

                            if additions:
                                # Bound the number of symbols entering snapshot
                                # synchronization simultaneously. Wait for a valid
                                # sequence bridge before admitting the next batch.
                                for batch in self._bootstrap_batches(additions, bootstrap_batch_size):
                                    subscribed = [
                                        symbol for symbol in batch if self.streams.get(symbol) is not None
                                    ]
                                    requested_slots = len(subscribed)
                                    admitted_slots = 0
                                    try:
                                        if requested_slots:
                                            # Reserve the entire batch atomically. Never
                                            # let groups hold partial capacity while each
                                            # waits for another slot to finish its batch.
                                            logger.info(
                                                "BINANCE_DEMO_BOOTSTRAP_SLOT_WAIT group=%s phase=dynamic requested=%s in_use=%s",
                                                group_id, requested_slots, self._bootstrap_in_use,
                                            )
                                            await self._acquire_bootstrap_slots(requested_slots)
                                            admitted_slots = requested_slots
                                            logger.info(
                                                "BINANCE_DEMO_BOOTSTRAP_SLOT_GRANTED group=%s phase=dynamic requested=%s in_use=%s",
                                                group_id, requested_slots, self._bootstrap_in_use,
                                            )
                                            for symbol in subscribed:
                                                stream = self.streams[symbol]
                                                streams[symbol] = stream
                                                queues[symbol] = asyncio.Queue(maxsize=128)
                                                self._depth_queues[symbol] = queues[symbol]
                                        params = []
                                        for symbol in subscribed:
                                            lower = symbol.lower()
                                            params.extend((f"{lower}@depth@100ms", f"{lower}@aggTrade"))
                                        if params:
                                            await send_control("SUBSCRIBE", params, request_id)
                                            request_id += 1
                                            for symbol in subscribed:
                                                streams[symbol]._record_subscription_success()
                                                start_consumer(symbol)
                                                streams[symbol]._emit_book_snapshot()
                                            members.update(subscribed)
                                            await asyncio.gather(*(
                                                streams[symbol].wait_until_synchronized(timeout=60.0)
                                                for symbol in subscribed
                                            ))
                                            logger.info(
                                                "BINANCE_DEMO_BOOTSTRAP_BATCH_READY group=%s ready=%s group_ready=%s group_total=%s",
                                                group_id, len(subscribed), len(members), len(self._group_symbols.get(group_id, [])),
                                            )
                                    finally:
                                        if admitted_slots:
                                            await self._release_bootstrap_slots(admitted_slots)

                    # The URL bootstrap symbol is the first member of this group.
                    # Do not admit any additional symbols until its REST snapshot and
                    # buffered depth stream have produced a sequence-verified book.
                    # The reader must already be running so depth events can reach the
                    # consumer while this readiness barrier is awaited.
                    reader_task = asyncio.create_task(dispatch_events())
                    try:
                        await asyncio.gather(*(
                            streams[symbol].wait_until_synchronized(timeout=60.0)
                            for symbol in symbols
                        ))
                    finally:
                        for _ in range(initial_bootstrap_slots):
                            await self._release_bootstrap_slots(1)
                        initial_bootstrap_slots = 0
                        logger.info(
                            "BINANCE_DEMO_BOOTSTRAP_SLOT_RELEASED group=%s phase=initial in_use=%s",
                            group_id, self._bootstrap_in_use,
                        )
                    logger.info(
                        "BINANCE_DEMO_BOOTSTRAP_INITIAL_READY group=%s ready=%s group_total=%s",
                        group_id, len(symbols), len(all_symbols),
                    )
                    update_task = asyncio.create_task(apply_membership_updates())
                    if len(all_symbols) > len(members):
                        # Only after the initial URL batch is synchronized may the
                        # worker subscribe the remaining symbols in acknowledged,
                        # sequence-verified batches.
                        await update_queue.put(list(self._group_symbols.get(group_id, all_symbols)))
                    failure_waiter = asyncio.create_task(consumer_failure.wait())
                    try:
                        done, _ = await asyncio.wait(
                            [reader_task, update_task, failure_waiter],
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        if stop_event.is_set():
                            break
                        for task in done:
                            if task is reader_task or task is update_task:
                                task.result()
                        if failure_waiter in done and consumer_failure.is_set():
                            failed = next((task for task in consumers.values() if task.done() and not task.cancelled() and task.exception() is not None), None)
                            if failed:
                                failed.result()
                    finally:
                        if not failure_waiter.done():
                            failure_waiter.cancel()
                        await asyncio.gather(failure_waiter, return_exceptions=True)
                    raise RuntimeError("Binance multiplexed socket or symbol consumer ended; reconnecting for safe resynchronization")
            except asyncio.CancelledError:
                # Cancellation tears down the shared transport. Clear readiness
                # immediately so Stage 3 cannot consume a disconnected book.
                for stream in streams.values():
                    stream._record_disconnect("shared_websocket_group_cancelled")
                raise
            except Exception as exc:
                logger.warning(
                    "Binance Demo multiplexed stream group failed group=%s symbols=%s error=%s detail=%s",
                    group_id, len(streams), type(exc).__name__, str(exc)[:240],
                )
                for stream in streams.values():
                    stream.last_error = str(exc)[:240]
                    stream._record_disconnect(str(exc)[:240])
            finally:
                if initial_bootstrap_slots:
                    await self._release_bootstrap_slots(initial_bootstrap_slots)
                initial_bootstrap_slots = 0
                for task in (reader_task, update_task, *consumers.values()):
                    if task and not task.done():
                        task.cancel()
                pending = [task for task in (reader_task, update_task, *consumers.values()) if task]
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                for symbol, queue in queues.items():
                    if self._depth_queues.get(symbol) is queue:
                        self._depth_queues.pop(symbol, None)
            if not stop_event.is_set():
                # Stagger group reconnects to avoid eight simultaneous TLS
                # handshakes after a shared exchange/network interruption.
                await asyncio.sleep(2.0 + (group_id * 0.25))
                # A membership change may have arrived during reconnect backoff.
                latest = self._group_symbols.get(group_id, [])
                symbols = list(latest)

    async def start(self, symbols: list[str] | None = None):
        await self.set_symbols(symbols or ["BTCUSDT"])

    async def stop(self):
        async with self._lock:
            groups = list(self._group_tasks)
            await asyncio.gather(*(self._stop_group(group_id) for group_id in groups), return_exceptions=True)
            streams = list(self.streams.values())
            self.streams.clear()
            self._group_symbols.clear()
            self._group_update_queues.clear()
            for stream in streams:
                await stream.stop()

    async def set_environment(self, environment: str) -> dict[str, Any]:
        """Switch public market-data endpoints while preserving current subscriptions."""
        selected = str(environment or "").strip().upper()
        endpoints = {
            "DEMO": ("https://demo-fapi.binance.com", "wss://demo-fstream.binance.com"),
            "LIVE": ("https://fapi.binance.com", "wss://fstream.binance.com"),
        }
        if selected not in endpoints:
            raise ValueError("Unsupported Binance Futures feeder environment.")
        if selected == self.environment:
            return {"environment": self.environment, "restarted": False, "active": sorted(self.streams)}
        symbols = sorted(self.streams)
        await self.stop()
        self.environment = selected
        self.rest_base_url, self.websocket_base_url = endpoints[selected]
        if self.on_environment_change is not None:
            changed = self.on_environment_change(selected)
            if asyncio.iscoroutine(changed):
                await changed
        result = await self.set_symbols(symbols) if symbols else {"active": []}
        return {"environment": self.environment, "restarted": True, **result}

    @staticmethod
    def _stream_diagnostics(stream: BinanceOrderBookStream, now: float) -> dict[str, Any]:
        book_age = (
            max(0.0, now - stream.last_book_update_at)
            if stream.last_book_update_at is not None
            else None
        )
        event_age = (
            max(0.0, now - stream.last_event_at)
            if stream.last_event_at is not None
            else None
        )
        sync_age = (
            max(0.0, now - stream.last_sync_at)
            if stream.last_sync_at is not None
            else None
        )
        connected_duration = (
            max(0.0, now - stream.connected_at)
            if stream.connected and stream.connected_at is not None
            else None
        )
        synchronized_duration = (
            max(0.0, now - stream.synchronized_since)
            if stream.synchronized and stream.synchronized_since is not None
            else None
        )
        # Status rendering runs synchronously on the event loop, so stream
        # callbacks cannot interleave unless a foreign thread mutates a book.
        # Read the live maps directly to avoid allocating two full dictionary
        # copies per symbol on every dashboard poll. If concurrent mutation is
        # detected, report an invalid book and let readiness fail closed.
        bid_count = len(stream.bids)
        ask_count = len(stream.asks)
        try:
            best_bid = max(stream.bids, default=None)
            best_ask = min(stream.asks, default=None)
            levels_valid = all(
                math.isfinite(float(price)) and float(price) > 0
                and math.isfinite(float(quantity)) and float(quantity) > 0
                for side in (stream.bids, stream.asks)
                for price, quantity in side.items()
            )
        except RuntimeError:
            best_bid = best_ask = None
            levels_valid = False
        book_valid = bool(
            bid_count and ask_count and levels_valid
            and best_bid is not None and best_ask is not None
            and best_bid < best_ask
        )
        stale = (
            not stream.connected
            or not stream.synchronized
            or book_age is None
            or book_age > stream.stale_after_seconds
        )
        return {
            "connected": stream.connected,
            "synchronized": stream.synchronized,
            "stale": stale,
            "fresh": not stale,
            "healthy": stream.connected and stream.synchronized and not stale,
            "stale_after_seconds": stream.stale_after_seconds,
            "last_update_id": stream.last_update_id,
            "last_book_update_age_seconds": round(book_age, 3) if book_age is not None else None,
            "last_event_age_seconds": round(event_age, 3) if event_age is not None else None,
            "last_sync_age_seconds": round(sync_age, 3) if sync_age is not None else None,
            "connected_duration_seconds": round(connected_duration, 3) if connected_duration is not None else None,
            "synchronized_duration_seconds": round(synchronized_duration, 3) if synchronized_duration is not None else None,
            "connected_at": stream.connected_at,
            "synchronized_since": stream.synchronized_since,
            "last_sync_at": stream.last_sync_at,
            "last_book_update_at": stream.last_book_update_at,
            "last_disconnect_at": stream.last_disconnect_at,
            "last_disconnect_reason": stream.last_disconnect_reason,
            "last_reconnect_at": stream.last_reconnect_at,
            "last_recovery_at": stream.last_recovery_at,
            "last_recovery_age_seconds": (
                round(max(0.0, now - stream.last_recovery_at), 3)
                if stream.last_recovery_at is not None
                else None
            ),
            "connection_attempt_count": stream.connection_attempt_count,
            "successful_connection_count": stream.successful_connection_count,
            "reconnect_count": stream.reconnect_count,
            "recovery_count": stream.recovery_count,
            "messages_received": stream.messages_received,
            "depth_events_received": getattr(stream, "depth_events_received", 0),
            "last_depth_event_age_seconds": (
                round(max(0.0, now - stream.last_depth_event_at), 3)
                if getattr(stream, "last_depth_event_at", None) is not None else None
            ),
            "last_depth_first_update_id": getattr(stream, "last_depth_first_update_id", None),
            "last_depth_final_update_id": getattr(stream, "last_depth_final_update_id", None),
            "last_depth_previous_final_id": getattr(stream, "last_depth_previous_final_id", None),
            "snapshot_count": stream.snapshot_count,
            "sequence_gaps": stream.sequence_gap_count,
            "error": stream.last_error,
            "book_valid": book_valid,
            "best_bid": best_bid,
            "best_ask": best_ask,
            "bid_level_count": bid_count,
            "ask_level_count": ask_count,
        }

    @staticmethod
    def _process_memory_diagnostics() -> dict[str, int | None]:
        """Read Linux process RSS counters without adding a runtime dependency."""
        values: dict[str, int | None] = {"rss_bytes": None, "peak_rss_bytes": None}
        try:
            with open("/proc/self/status", "r", encoding="utf-8") as status_file:
                for line in status_file:
                    if line.startswith("VmRSS:"):
                        values["rss_bytes"] = int(line.split()[1]) * 1024
                    elif line.startswith("VmHWM:"):
                        values["peak_rss_bytes"] = int(line.split()[1]) * 1024
        except (OSError, ValueError, IndexError):
            # Non-Linux/test environments simply omit process memory readings.
            pass
        return values

    def status(self, symbols: set[str] | None = None) -> dict[str, Any]:
        now = time.time()
        selected_streams = {symbol: stream for symbol, stream in self.streams.items() if symbols is None or symbol in symbols}
        bid_levels = sum(len(stream.bids) for stream in selected_streams.values())
        ask_levels = sum(len(stream.asks) for stream in selected_streams.values())
        memory = self._process_memory_diagnostics()
        synchronized_symbols = sum(
            1 for stream in selected_streams.values()
            if stream.connected and stream.synchronized and stream.last_update_id is not None
        )
        fresh_symbols = sum(
            1 for stream in selected_streams.values()
            if stream.connected and stream.synchronized
            and stream.last_book_update_at is not None
            and now - stream.last_book_update_at <= stream.stale_after_seconds
        )
        return {
            "process_memory": memory,
            "bootstrap_readiness": {
                "requested_symbols": len(selected_streams),
                "synchronized_symbols": synchronized_symbols,
                "fresh_symbols": fresh_symbols,
                "pending_or_unready_symbols": max(0, len(selected_streams) - synchronized_symbols),
                "all_symbols_synchronized": bool(selected_streams) and synchronized_symbols == len(selected_streams),
                "all_symbols_fresh": bool(selected_streams) and fresh_symbols == len(selected_streams),
                "batch_size_per_group": 2,
            },
            "depth_queue_diagnostics": {
                "active_queue_count": len(self._depth_queues),
                "total_depth": sum(queue.qsize() for queue in self._depth_queues.values()),
                "total_capacity": sum(queue.maxsize for queue in self._depth_queues.values()),
                "max_queue_depth": max((queue.qsize() for queue in self._depth_queues.values()), default=0),
                "overflow_count": self._depth_queue_overflow_count,
                "last_overflow": self._last_depth_queue_overflow,
            },
            "book_storage": {
                "active_symbol_count": len(selected_streams),
                "bid_level_count": bid_levels,
                "ask_level_count": ask_levels,
                "total_book_level_count": bid_levels + ask_levels,
                "stage3_notification_queue_depth": self._book_update_queue.qsize(),
                "stage3_notification_queue_capacity": self._book_update_queue.maxsize,
            },
            "mode": "BINANCE_USDM_DEMO_PUBLIC_BOOKS",
            "observed_at_ms": int(now * 1000),
            "max_symbols": self.max_symbols,
            "max_concurrent_handshakes": self.max_concurrent_handshakes,
            "bootstrap_admission": {
                "capacity": self.bootstrap_capacity,
                "in_use": self._bootstrap_in_use,
                "available_slots": max(0, self.bootstrap_capacity - self._bootstrap_in_use),
                "waiting_groups_or_symbols": len(self._bootstrap_waiters),
            },
            "subscription_architecture": "BINANCE_COMBINED_STREAMS_DYNAMIC_SUBSCRIBE_UNSUBSCRIBE",
            "subscription_commands": self._subscription_command_count,
            "subscription_acknowledgements": self._subscription_ack_count,
            "subscription_errors": self._subscription_error_count,
            "subscription_ack_timeouts": self._subscription_timeout_count,
            "last_subscription_update_at": self._last_subscription_update_at,
            "last_subscription_error": self._last_subscription_error,
            "last_subscription_ack_request_id": self._last_subscription_ack_request_id,
            "last_subscription_ack_method": self._last_subscription_ack_method,
            "last_subscription_ack_parameter_count": self._last_subscription_ack_parameter_count,
            "last_subscription_ack_latency_ms": self._last_subscription_ack_latency_ms,
            "stage3_book_update_queue_depth": self._book_update_queue.qsize(),
            "stage3_book_update_queue_capacity": self._book_update_queue.maxsize,
            "websocket_group_count": len(self._group_tasks),
            "symbols_per_group": {str(group): len(symbols) for group, symbols in self._group_symbols.items()},
            "active_symbols": sorted(list(selected_streams.keys())),
            "symbol_status": {
                symbol: self._stream_diagnostics(stream, now)
                for symbol, stream in selected_streams.items()
            },
        }
