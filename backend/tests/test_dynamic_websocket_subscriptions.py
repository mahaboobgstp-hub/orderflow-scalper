import asyncio
import unittest
from unittest.mock import patch

from app.market_data.backend_stream import BinanceOrderBookStream
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


async def _fake_synchronized_consumer(self, event_queue, snapshot_semaphore=None):
    self._load_snapshot({
        "lastUpdateId": 100,
        "bids": [["100", "2"]],
        "asks": [["101", "3"]],
    })
    self._apply_snapshot_bridge({
        "e": "depthUpdate", "E": 1, "s": self.symbol,
        "U": 100, "u": 101, "pu": 100,
        "b": [["100", "2.5"]], "a": [],
    })


class DynamicSubscriptionMembershipTests(unittest.IsolatedAsyncioTestCase):
    def test_bootstrap_batches_are_bounded_to_two_symbols_and_preserve_membership(self):
        symbols = [f"T{i:03d}USDT" for i in range(17)]
        batches = list(MultiSymbolOrderBookFeeder._bootstrap_batches(symbols, batch_size=2))
        self.assertTrue(all(1 <= len(batch) <= 2 for batch in batches))
        self.assertEqual([symbol for batch in batches for symbol in batch], sorted(symbols))
        self.assertEqual(len({symbol for batch in batches for symbol in batch}), len(symbols))

    async def test_default_handshake_concurrency_matches_snapshot_capacity(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        self.assertEqual(feeder.max_concurrent_handshakes, 4)
        self.assertEqual(feeder.connection_semaphore._value, 4)
        self.assertEqual(feeder.snapshot_semaphore._value, 4)
        self.assertEqual(feeder.bootstrap_capacity, 4)
        self.assertEqual(feeder._bootstrap_in_use, 0)

    async def test_bootstrap_admission_reserves_complete_batches_atomically(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        release = asyncio.Event()
        active_slots = 0
        peak_active_slots = 0

        async def bootstrap_two_symbols():
            nonlocal active_slots, peak_active_slots
            await feeder._acquire_bootstrap_slots(2)
            active_slots += 2
            peak_active_slots = max(peak_active_slots, active_slots)
            await release.wait()
            active_slots -= 2
            await feeder._release_bootstrap_slots(2)

        tasks = [asyncio.create_task(bootstrap_two_symbols()) for _ in range(8)]
        try:
            for _ in range(100):
                if peak_active_slots == 4:
                    break
                await asyncio.sleep(0.001)
            self.assertEqual(peak_active_slots, 4)
            self.assertEqual(feeder._bootstrap_in_use, 4)
            self.assertGreater(len(feeder._bootstrap_waiters), 0)
        finally:
            release.set()
            await asyncio.gather(*tasks)
        self.assertEqual(feeder._bootstrap_in_use, 0)
        self.assertEqual(len(feeder._bootstrap_waiters), 0)

    async def test_bootstrap_admission_is_fifo_for_waiting_batches(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        await feeder._acquire_bootstrap_slots(4)
        order = []

        async def waiter(label):
            await feeder._acquire_bootstrap_slots(2)
            order.append(label)
            await feeder._release_bootstrap_slots(2)

        first = asyncio.create_task(waiter("first"))
        second = asyncio.create_task(waiter("second"))
        try:
            for _ in range(100):
                if len(feeder._bootstrap_waiters) == 2:
                    break
                await asyncio.sleep(0.001)
            self.assertEqual(len(feeder._bootstrap_waiters), 2)
            await feeder._release_bootstrap_slots(4)
            await asyncio.gather(first, second)
        finally:
            for task in (first, second):
                if not task.done():
                    task.cancel()
            await asyncio.gather(first, second, return_exceptions=True)
            if feeder._bootstrap_in_use:
                await feeder._release_bootstrap_slots(feeder._bootstrap_in_use)
        self.assertEqual(order, ["first", "second"])
        self.assertEqual(feeder._bootstrap_in_use, 0)
        self.assertEqual(len(feeder._bootstrap_waiters), 0)

    async def test_membership_delta_is_queued_without_restarting_group_task(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        second = next(
            f"COIN{i}USDT" for i in range(10000)
            if feeder._group_for_symbol(f"COIN{i}USDT") == group_id
        )
        received = asyncio.Queue()
        started = asyncio.Event()

        async def fake_group_runner(group, symbols, stop_event, update_queue):
            started.set()
            await received.put((group, symbols))
            while not stop_event.is_set():
                update = await update_queue.get()
                await received.put((group, update))

        feeder._run_group_forever = fake_group_runner
        await feeder.set_symbols([first])
        task_before = feeder._group_tasks[group_id]
        await started.wait()
        initial = await asyncio.wait_for(received.get(), timeout=1)
        self.assertEqual(initial, (group_id, [first]))
        await feeder.set_symbols([first, second])
        task_after = feeder._group_tasks[group_id]

        self.assertIs(task_before, task_after)
        self.assertFalse(task_after.cancelled())
        update = await asyncio.wait_for(received.get(), timeout=1)
        self.assertEqual(update, (group_id, [first, second]))
        self.assertEqual(set(feeder.streams), {first, second})
        await feeder.stop()

    async def test_live_socket_sends_subscribe_and_unsubscribe_without_reconnect(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        second = next(f"COIN{i}USDT" for i in range(10000) if feeder._group_for_symbol(f"COIN{i}USDT") == group_id)
        class FakeSocket:
            def __init__(self):
                self.incoming = asyncio.Queue()
                self.sent = asyncio.Queue()
                self.connected = asyncio.Event()
            async def __aenter__(self):
                self.connected.set()
                return self
            async def __aexit__(self, *args):
                return False
            def __aiter__(self):
                return self
            async def __anext__(self):
                item = await self.incoming.get()
                if item is None:
                    raise StopAsyncIteration
                return item
            async def send(self, message):
                import json
                payload = json.loads(message)
                await self.sent.put(payload)
                await self.incoming.put(json.dumps({"id": payload["id"], "result": None}))
        socket = FakeSocket()
        connect_calls = []
        async def fake_connect(*args, **kwargs):
            connect_calls.append(args[0])
            return socket
        async def fake_consume(self, event_queue, snapshot_semaphore=None):
            await _fake_synchronized_consumer(self, event_queue, snapshot_semaphore)
            await asyncio.Event().wait()
        with patch("app.market_data.multi_symbol_feeder.websockets.connect", fake_connect), patch.object(BinanceOrderBookStream, "consume_external_events", fake_consume):
            await feeder.set_symbols([first])
            await asyncio.wait_for(socket.connected.wait(), timeout=1)
            await feeder.set_symbols([first, second])
            subscribe = await asyncio.wait_for(socket.sent.get(), timeout=1)
            self.assertEqual(subscribe["method"], "SUBSCRIBE")
            self.assertIn(f"{second.lower()}@depth@100ms", subscribe["params"])
            self.assertIn(f"{second.lower()}@aggTrade", subscribe["params"])
            for _ in range(100):
                if feeder.streams[second].connected:
                    break
                await asyncio.sleep(0.01)
            self.assertTrue(feeder.streams[second].connected)
            self.assertTrue(feeder.streams[second].synchronized, "test consumer completed the sequence bridge")
            synchronized_book = await feeder.streams[second].get_order_book()
            self.assertIsNotNone(synchronized_book)
            self.assertFalse(synchronized_book["stale"])
            await feeder.set_symbols([first])
            unsubscribe = await asyncio.wait_for(socket.sent.get(), timeout=1)
            self.assertEqual(unsubscribe["method"], "UNSUBSCRIBE")
            self.assertIn(f"{second.lower()}@depth@100ms", unsubscribe["params"])
            self.assertEqual(len(connect_calls), 1, "membership changes must not reconnect the shared socket")
            status = feeder.status()
            self.assertEqual(status["subscription_commands"], 2)
            for _ in range(100):
                if feeder.status()["subscription_acknowledgements"] == 2:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(feeder.status()["subscription_acknowledgements"], 2)
            self.assertEqual(status["subscription_errors"], 0)
            await feeder.stop()

    async def test_rejected_subscription_ack_forces_reconnect_with_desired_membership(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        second = next(f"COIN{i}USDT" for i in range(10000) if feeder._group_for_symbol(f"COIN{i}USDT") == group_id)

        class FakeSocket:
            def __init__(self, reject=False):
                self.incoming = asyncio.Queue()
                self.sent = asyncio.Queue()
                self.connected = asyncio.Event()
                self.reject = reject
            async def __aenter__(self):
                self.connected.set()
                return self
            async def __aexit__(self, *args):
                return False
            def __aiter__(self):
                return self
            async def __anext__(self):
                item = await self.incoming.get()
                if item is None:
                    raise StopAsyncIteration
                return item
            async def send(self, message):
                import json
                payload = json.loads(message)
                await self.sent.put(payload)
                if self.reject:
                    await self.incoming.put(json.dumps({
                        "id": payload["id"], "code":  -404, "msg": "subscription rejected"
                    }))
                else:
                    await self.incoming.put(json.dumps({"id": payload["id"], "result": None}))

        sockets = [FakeSocket(), FakeSocket()]
        urls = []
        async def fake_connect(url, **kwargs):
            urls.append(url)
            return sockets[min(len(urls) - 1, 1)]
        async def fake_consume(self, event_queue, snapshot_semaphore=None):
            await _fake_synchronized_consumer(self, event_queue, snapshot_semaphore)
            await asyncio.Event().wait()

        with patch("app.market_data.multi_symbol_feeder.websockets.connect", fake_connect), patch.object(BinanceOrderBookStream, "consume_external_events", fake_consume):
            await feeder.set_symbols([first])
            await asyncio.wait_for(sockets[0].connected.wait(), timeout=1)
            sockets[0].reject = True
            await feeder.set_symbols([first, second])
            for _ in range(400):
                if len(urls) >= 2:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(len(urls), 2, "a rejected control acknowledgement must fail the socket group closed")
            self.assertIn(f"{first.lower()}@depth@100ms", urls[1])
            reconnect_subscribe = await asyncio.wait_for(sockets[1].sent.get(), timeout=1)
            self.assertEqual(reconnect_subscribe["method"], "SUBSCRIBE")
            self.assertIn(f"{second.lower()}@depth@100ms", reconnect_subscribe["params"])
            for _ in range(100):
                if feeder.streams[second].synchronized:
                    break
                await asyncio.sleep(0.01)
            self.assertTrue(feeder.streams[second].connected)
            self.assertTrue(feeder.streams[second].synchronized, "reconnected test consumer completed a fresh sequence bridge")
            await feeder.stop()

    async def test_rejected_subscription_ack_forces_safe_reconnect(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        second = next(f"COIN{i}USDT" for i in range(10000) if feeder._group_for_symbol(f"COIN{i}USDT") == group_id)
        class FakeSocket:
            def __init__(self, reject=False):
                self.incoming = asyncio.Queue()
                self.sent = asyncio.Queue()
                self.reject = reject
                self.connected = asyncio.Event()
            async def __aenter__(self):
                self.connected.set()
                return self
            async def __aexit__(self, *args):
                return False
            def __aiter__(self):
                return self
            async def __anext__(self):
                item = await self.incoming.get()
                if item is None:
                    raise StopAsyncIteration
                return item
            async def send(self, message):
                import json
                payload = json.loads(message)
                await self.sent.put(payload)
                ack = ({"id": payload["id"], "code": -1003, "msg": "test subscription rejection"}
                       if self.reject else {"id": payload["id"], "result": None})
                await self.incoming.put(json.dumps(ack))
        sockets = [FakeSocket(reject=True), FakeSocket()]
        connect_calls = []
        async def fake_connect(*args, **kwargs):
            socket = sockets[min(len(connect_calls), 1)]
            connect_calls.append(socket)
            return socket
        async def fake_consume(self, event_queue, snapshot_semaphore=None):
            await _fake_synchronized_consumer(self, event_queue, snapshot_semaphore)
            await asyncio.Event().wait()
        with patch("app.market_data.multi_symbol_feeder.websockets.connect", fake_connect), patch.object(BinanceOrderBookStream, "consume_external_events", fake_consume):
            await feeder.set_symbols([first])
            await asyncio.wait_for(sockets[0].connected.wait(), timeout=1)
            await feeder.set_symbols([first, second])
            for _ in range(300):
                if len(connect_calls) >= 2:
                    break
                await asyncio.sleep(0.01)
            self.assertGreaterEqual(len(connect_calls), 2)
            reconnect_subscribe = await asyncio.wait_for(sockets[1].sent.get(), timeout=1)
            self.assertEqual(reconnect_subscribe["method"], "SUBSCRIBE")
            self.assertIn(f"{second.lower()}@depth@100ms", reconnect_subscribe["params"])
            status = feeder.status()
            self.assertGreaterEqual(status["subscription_errors"], 1)
            last_error = status["last_subscription_error"]
            self.assertTrue(
                last_error is None or "SUBSCRIBE_FAILED" in last_error,
                "the rejected control request must remain observable until cleared by a later successful acknowledgement",
            )
            await feeder.stop()

    async def test_rapid_remove_and_readd_replaces_stale_symbol_consumer(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        second = next(f"COIN{i}USDT" for i in range(10000) if feeder._group_for_symbol(f"COIN{i}USDT") == group_id)
        class FakeSocket:
            def __init__(self):
                self.incoming = asyncio.Queue()
                self.sent = asyncio.Queue()
                self.connected = asyncio.Event()
            async def __aenter__(self):
                self.connected.set()
                return self
            async def __aexit__(self, *args):
                return False
            def __aiter__(self):
                return self
            async def __anext__(self):
                item = await self.incoming.get()
                if item is None:
                    raise StopAsyncIteration
                return item
            async def send(self, message):
                import json
                payload = json.loads(message)
                await self.sent.put(payload)
                await self.incoming.put(json.dumps({"id": payload["id"], "result": None}))
        socket = FakeSocket()
        async def fake_connect(*args, **kwargs):
            return socket
        async def fake_consume(self, event_queue, snapshot_semaphore=None):
            await _fake_synchronized_consumer(self, event_queue, snapshot_semaphore)
            await asyncio.Event().wait()
        with patch("app.market_data.multi_symbol_feeder.websockets.connect", fake_connect), patch.object(BinanceOrderBookStream, "consume_external_events", fake_consume):
            await feeder.set_symbols([first, second])
            await asyncio.wait_for(socket.connected.wait(), timeout=1)
            # Wait until the staged bootstrap has actually admitted the
            # second symbol before testing its removal and replacement.
            initial_subscribe = await asyncio.wait_for(socket.sent.get(), timeout=1)
            self.assertEqual(initial_subscribe["method"], "SUBSCRIBE")
            old_stream = feeder.streams[second]
            await feeder.set_symbols([first])
            unsubscribe = await asyncio.wait_for(socket.sent.get(), timeout=1)
            self.assertEqual(unsubscribe["method"], "UNSUBSCRIBE")
            await feeder.set_symbols([first, second])
            new_stream = feeder.streams[second]
            self.assertIsNot(old_stream, new_stream)
            subscribe = await asyncio.wait_for(socket.sent.get(), timeout=1)
            self.assertEqual(subscribe["method"], "SUBSCRIBE")
            self.assertIn(second, feeder.streams)
            await feeder.stop()

    async def test_subscription_rejection_forces_group_reconnect(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        symbol = "BTCUSDT"
        group_id = feeder._group_for_symbol(symbol)

        class RejectingSocket:
            def __init__(self):
                self.incoming = asyncio.Queue()
                self.sent = asyncio.Queue()
                self.connected = asyncio.Event()
            async def __aenter__(self):
                self.connected.set()
                return self
            async def __aexit__(self, *args):
                return False
            def __aiter__(self):
                return self
            async def __anext__(self):
                item = await self.incoming.get()
                if item is None:
                    raise StopAsyncIteration
                return item
            async def send(self, message):
                import json
                payload = json.loads(message)
                await self.sent.put(payload)
                await self.incoming.put(json.dumps({
                    "id": payload["id"], "code": 400, "msg": "test subscription rejection"
                }))

        sockets = [RejectingSocket(), RejectingSocket()]
        connect_urls = []
        async def fake_connect(url, **kwargs):
            connect_urls.append(url)
            return sockets[min(len(connect_urls) - 1, 1)]
        async def fake_consume(self, event_queue, snapshot_semaphore=None):
            await _fake_synchronized_consumer(self, event_queue, snapshot_semaphore)
            await asyncio.Event().wait()

        with patch("app.market_data.multi_symbol_feeder.websockets.connect", fake_connect), patch.object(BinanceOrderBookStream, "consume_external_events", fake_consume):
            await feeder.set_symbols([symbol])
            await asyncio.wait_for(sockets[0].connected.wait(), timeout=1)
            second = next(f"COIN{i}USDT" for i in range(10000) if feeder._group_for_symbol(f"COIN{i}USDT") == group_id)
            await feeder.set_symbols([symbol, second])
            for _ in range(300):
                if len(connect_urls) >= 2:
                    break
                await asyncio.sleep(0.01)
            self.assertGreaterEqual(len(connect_urls), 2, "rejected subscription must not be treated as active")
            reconnect_subscribe = await asyncio.wait_for(sockets[1].sent.get(), timeout=1)
            self.assertEqual(reconnect_subscribe["method"], "SUBSCRIBE")
            self.assertIn(f"{second.lower()}@depth@100ms", reconnect_subscribe["params"])
            await feeder.stop()

    async def test_depth_events_are_demultiplexed_to_the_matching_symbol_consumer(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        second = next(f"COIN{i}USDT" for i in range(10000) if feeder._group_for_symbol(f"COIN{i}USDT") == group_id)

        class FakeSocket:
            def __init__(self):
                self.incoming = asyncio.Queue()
                self.connected = asyncio.Event()
            async def __aenter__(self):
                self.connected.set()
                return self
            async def __aexit__(self, *args):
                return False
            def __aiter__(self):
                return self
            async def __anext__(self):
                item = await self.incoming.get()
                if item is None:
                    raise StopAsyncIteration
                return item
            async def send(self, message):
                import json
                payload = json.loads(message)
                await self.incoming.put(json.dumps({"id": payload["id"], "result": None}))

        socket = FakeSocket()
        received = {}
        ready = asyncio.Event()
        async def fake_connect(*args, **kwargs):
            return socket
        async def fake_consume(self, event_queue, snapshot_semaphore=None):
            await _fake_synchronized_consumer(self, event_queue, snapshot_semaphore)
            event = await event_queue.get()
            received[self.symbol] = event
            if len(received) == 2:
                ready.set()

        with patch("app.market_data.multi_symbol_feeder.websockets.connect", fake_connect), patch.object(BinanceOrderBookStream, "consume_external_events", fake_consume):
            await feeder.set_symbols([first])
            await asyncio.wait_for(socket.connected.wait(), timeout=1)
            await feeder.set_symbols([first, second])
            await asyncio.sleep(0.02)
            import json
            await socket.incoming.put(json.dumps({"stream": f"{first.lower()}@depth@100ms", "data": {"s": first, "U": 10, "u": 11}}))
            await socket.incoming.put(json.dumps({"stream": f"{second.lower()}@depth@100ms", "data": {"s": second, "U": 20, "u": 21}}))
            await asyncio.wait_for(ready.wait(), timeout=1)
            self.assertEqual(received[first]["u"], 11)
            self.assertEqual(received[second]["u"], 21)
            await feeder.stop()

    async def test_reconnect_restores_latest_dynamic_membership(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        second = next(f"COIN{i}USDT" for i in range(10000) if feeder._group_for_symbol(f"COIN{i}USDT") == group_id)
        class FakeSocket:
            def __init__(self):
                self.incoming = asyncio.Queue()
                self.sent = asyncio.Queue()
                self.connected = asyncio.Event()
            async def __aenter__(self):
                self.connected.set()
                return self
            async def __aexit__(self, *args):
                return False
            def __aiter__(self):
                return self
            async def __anext__(self):
                item = await self.incoming.get()
                if item is None:
                    raise StopAsyncIteration
                return item
            async def send(self, message):
                import json
                payload = json.loads(message)
                await self.sent.put(payload)
                await self.incoming.put(json.dumps({"id": payload["id"], "result": None}))
            async def close(self):
                await self.incoming.put(None)
        sockets = [FakeSocket(), FakeSocket()]
        connect_urls = []
        async def fake_connect(url, **kwargs):
            connect_urls.append(url)
            return sockets[min(len(connect_urls) - 1, 1)]
        async def fake_consume(self, event_queue, snapshot_semaphore=None):
            await _fake_synchronized_consumer(self, event_queue, snapshot_semaphore)
            await asyncio.Event().wait()
        with patch("app.market_data.multi_symbol_feeder.websockets.connect", fake_connect), patch.object(BinanceOrderBookStream, "consume_external_events", fake_consume):
            await feeder.set_symbols([first])
            await asyncio.wait_for(sockets[0].connected.wait(), timeout=1)
            await feeder.set_symbols([first, second])
            await asyncio.wait_for(sockets[0].sent.get(), timeout=1)
            await sockets[0].close()
            for _ in range(350):
                if len(connect_urls) >= 2:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(len(connect_urls), 2)
            self.assertIn(f"{first.lower()}@depth@100ms", connect_urls[1])
            reconnect_subscribe = await asyncio.wait_for(sockets[1].sent.get(), timeout=1)
            self.assertEqual(reconnect_subscribe["method"], "SUBSCRIBE")
            self.assertIn(f"{second.lower()}@depth@100ms", reconnect_subscribe["params"])
            await feeder.stop()

    async def test_new_symbol_emits_readiness_only_after_snapshot_bridge(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        stream = BinanceOrderBookStream("BTCUSDT", on_book=feeder._handle_book_update)
        stream._load_snapshot({
            "lastUpdateId": 100,
            "bids": [["100", "2"]],
            "asks": [["101", "3"]],
        })
        # A newly added stream is acknowledged before its consumer starts;
        # only the later sequence-valid snapshot bridge makes it ready.
        stream._record_subscription_success()
        self.assertTrue(stream.connected)
        self.assertFalse(stream.synchronized)
        self.assertTrue(stream._apply_snapshot_bridge({
            "e": "depthUpdate", "E": 1, "s": "BTCUSDT",
            "U": 100, "u": 101, "pu": 100,
            "b": [["100", "2.5"]], "a": [],
        }))
        self.assertTrue(stream.synchronized)
        update = await asyncio.wait_for(feeder.next_book_update(), timeout=1)
        self.assertEqual(update["symbol"], "BTCUSDT")
        self.assertEqual(update["last_update_id"], 101)
        self.assertTrue(stream.synchronized)
        self.assertEqual(stream.last_update_id, 101)
        await feeder.stop()

    async def test_stage3_evaluates_from_per_symbol_synchronized_book_event(self):
        class EmptyScanner:
            min_quote_volume_usdt = 0
        class EmptyPaperEngine:
            positions = []
            closed_trades = []
            orders = []
            fee_rate = 0.0004
        class FakeMarketData:
            def get_book(self, exchange, symbol):
                return {"synchronized": True, "stale": False, "integrity_error": None, "received_timestamp_ms": 1000, "sequence": 77}
        published_books = []
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: published_books.append(book))
        runtime = AutonomousPaperRuntime(EmptyScanner(), EmptyPaperEngine(), {"run_duration_seconds": 3600, "stage3_batch_mode_enabled": False}, [], feeder=feeder, market_data=FakeMarketData())
        runtime._running = True
        runtime._stage2_snapshot = {"markets": [{"symbol": "BTCUSDT"}], "market_breadth": None}
        runtime._capture_cycle_evidence = lambda symbols, scan_id, started: {"snapshots": {"BTCUSDT": {"provenance": {"book_update_id": 77}}}}
        evaluated = []
        runtime._evaluate_symbol = lambda market, broader, evidence, demo_risk_snapshot=None: evaluated.append(market["symbol"]) or {"symbol": market["symbol"], "signal_to_trade": {}}
        # Hold the symbol lock while the event arrives. Stage 3 must wait
        # and evaluate the newest synchronized book instead of dropping it.
        symbol_lock = runtime._stage3_symbol_locks.setdefault("BTCUSDT", asyncio.Lock())
        await symbol_lock.acquire()
        task = asyncio.create_task(runtime._stage3_event_loop())
        feeder._handle_book_update({"symbol": "BTCUSDT", "last_update_id": 77, "received_at_ms": 1000, "bids": [[100, 1]], "asks": [[101, 1]]})
        self.assertEqual(len(published_books), 1)
        try:
            await asyncio.sleep(0.05)
            self.assertEqual(evaluated, [])
            symbol_lock.release()
            for _ in range(100):
                if evaluated:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(evaluated, ["BTCUSDT"])
            self.assertEqual(runtime._stage3_evaluated_event_count, 1)
        finally:
            runtime._running = False
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await feeder.stop()

    async def test_stage3_coalesces_busy_symbol_to_latest_book_event(self):
        class EmptyScanner:
            min_quote_volume_usdt = 0
        class EmptyPaperEngine:
            positions = []
            closed_trades = []
            orders = []
            fee_rate = 0.0004
        class FakeMarketData:
            sequence = 1
            def get_book(self, exchange, symbol):
                return {"synchronized": True, "stale": False, "integrity_error": None,
                        "received_timestamp_ms": 1000 + self.sequence, "sequence": self.sequence}
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        market_data = FakeMarketData()
        provider_started = asyncio.Event()
        release_provider = asyncio.Event()
        async def account_snapshot():
            provider_started.set()
            await release_provider.wait()
            return {"available_balance": 1000}
        runtime = AutonomousPaperRuntime(
            EmptyScanner(), EmptyPaperEngine(), {"run_duration_seconds": 3600, "stage3_batch_mode_enabled": False},
            [], feeder=feeder, market_data=market_data, demo_account_provider=account_snapshot,
        )
        runtime._running = True
        runtime._stage2_snapshot = {"markets": [{"symbol": "BTCUSDT"}], "market_breadth": None}
        runtime._capture_cycle_evidence = lambda symbols, scan_id, started: {
            "snapshots": {"BTCUSDT": {"provenance": {"book_update_id": market_data.sequence}}}
        }
        evaluated = []
        runtime._evaluate_symbol = lambda market, broader, evidence, demo_risk_snapshot=None: (
            evaluated.append(evidence["provenance"]["book_update_id"])
            or {"symbol": market["symbol"], "signal_to_trade": {}}
        )
        task = asyncio.create_task(runtime._stage3_event_loop())
        try:
            await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 1, "received_at_ms": 1001})
            await asyncio.wait_for(provider_started.wait(), timeout=1)
            market_data.sequence = 3
            await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 2, "received_at_ms": 1002})
            await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 3, "received_at_ms": 1003})
            await asyncio.sleep(0.05)
            release_provider.set()
            for _ in range(100):
                if evaluated:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(evaluated, [3])
            self.assertEqual(runtime._stage3_last_evaluated_update_by_symbol["BTCUSDT"], 3)
        finally:
            runtime._running = False
            release_provider.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await feeder.stop()


    async def test_stage3_rejects_unsynchronized_or_stale_book_events(self):
        class EmptyScanner:
            min_quote_volume_usdt = 0
        class EmptyPaperEngine:
            positions = []
            closed_trades = []
            orders = []
            fee_rate = 0.0004
        class FakeMarketData:
            def get_book(self, exchange, symbol):
                return {"synchronized": False, "stale": True, "integrity_error": None, "received_timestamp_ms": 1000, "sequence": 77}
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        runtime = AutonomousPaperRuntime(EmptyScanner(), EmptyPaperEngine(), {"run_duration_seconds": 3600, "stage3_batch_mode_enabled": False}, [], feeder=feeder, market_data=FakeMarketData())
        runtime._running = True
        runtime._stage2_snapshot = {"markets": [{"symbol": "BTCUSDT"}], "market_breadth": None}
        runtime._capture_cycle_evidence = lambda symbols, scan_id, started: {"snapshots": {"BTCUSDT": {"provenance": {"book_update_id": 77}}}}
        evaluated = []
        runtime._evaluate_symbol = lambda *args, **kwargs: evaluated.append("BTCUSDT") or {"symbol": "BTCUSDT"}
        task = asyncio.create_task(runtime._stage3_event_loop())
        await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 77, "received_at_ms": 1000})
        try:
            await asyncio.sleep(0.1)
            self.assertEqual(evaluated, [])
            self.assertEqual(runtime._stage3_evaluated_event_count, 0)
        finally:
            runtime._running = False
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await feeder.stop()

    async def test_stage3_rejects_stale_or_unsynchronized_book_events(self):
        class EmptyScanner:
            min_quote_volume_usdt = 0
        class EmptyPaperEngine:
            positions = []
            closed_trades = []
            orders = []
            fee_rate = 0.0004
        class StaleMarketData:
            def get_book(self, exchange, symbol):
                return {"synchronized": True, "stale": True, "integrity_error": None, "received_timestamp_ms": 1000, "sequence": 88}
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        runtime = AutonomousPaperRuntime(EmptyScanner(), EmptyPaperEngine(), {"run_duration_seconds": 3600, "stage3_batch_mode_enabled": False}, [], feeder=feeder, market_data=StaleMarketData())
        runtime._running = True
        runtime._stage2_snapshot = {"markets": [{"symbol": "BTCUSDT"}], "market_breadth": None}
        evaluated = []
        runtime._evaluate_symbol = lambda *args, **kwargs: evaluated.append("BTCUSDT") or {"symbol": "BTCUSDT"}
        task = asyncio.create_task(runtime._stage3_event_loop())
        await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 88, "received_at_ms": 1000})
        try:
            await asyncio.sleep(0.1)
            self.assertEqual(evaluated, [])
            self.assertEqual(runtime._stage3_evaluated_event_count, 0)
            self.assertNotIn("BTCUSDT", runtime._stage3_last_evaluated_update_by_symbol)
        finally:
            runtime._running = False
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await feeder.stop()

    async def test_stage3_does_not_evaluate_the_same_book_sequence_twice(self):
        class EmptyScanner:
            min_quote_volume_usdt = 0
        class EmptyPaperEngine:
            positions = []
            closed_trades = []
            orders = []
            fee_rate = 0.0004
        class FreshMarketData:
            def get_book(self, exchange, symbol):
                return {"synchronized": True, "stale": False, "integrity_error": None, "received_timestamp_ms": 1000, "sequence": 99}
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        runtime = AutonomousPaperRuntime(EmptyScanner(), EmptyPaperEngine(), {"run_duration_seconds": 3600, "stage3_symbol_min_interval_ms": 0, "stage3_batch_mode_enabled": False}, [], feeder=feeder, market_data=FreshMarketData())
        runtime._running = True
        runtime._stage2_snapshot = {"markets": [{"symbol": "BTCUSDT"}], "market_breadth": None}
        runtime._capture_cycle_evidence = lambda symbols, scan_id, started: {"snapshots": {"BTCUSDT": {"provenance": {"book_update_id": 99}}}}
        evaluated = []
        runtime._evaluate_symbol = lambda market, broader, evidence, demo_risk_snapshot=None: evaluated.append(market["symbol"]) or {"symbol": market["symbol"], "signal_to_trade": {}}
        task = asyncio.create_task(runtime._stage3_event_loop())
        await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 99, "received_at_ms": 1000})
        await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 99, "received_at_ms": 1000})
        try:
            for _ in range(100):
                if runtime._stage3_evaluated_event_count:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(evaluated, ["BTCUSDT"])
            self.assertEqual(runtime._stage3_evaluated_event_count, 1)
        finally:
            runtime._running = False
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await feeder.stop()

    async def test_removing_last_symbol_stops_only_its_group(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        started = asyncio.Event()

        async def fake_group_runner(group, symbols, stop_event, update_queue):
            started.set()
            await stop_event.wait()

        feeder._run_group_forever = fake_group_runner
        await feeder.set_symbols([first])
        task = feeder._group_tasks[group_id]
        await started.wait()
        result = await feeder.set_symbols([])
        self.assertTrue(task.done())
        self.assertEqual(result["stopped"], [first])
        self.assertNotIn(group_id, feeder._group_tasks)
        self.assertNotIn(first, feeder.streams)


    async def test_stage3_queue_overflow_keeps_latest_update_per_symbol(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        feeder._book_update_queue = asyncio.Queue(maxsize=2)
        feeder._handle_book_update({"symbol": "BTCUSDT", "last_update_id": 1, "received_at_ms": 1})
        feeder._handle_book_update({"symbol": "ETHUSDT", "last_update_id": 10, "received_at_ms": 10})
        feeder._handle_book_update({"symbol": "BTCUSDT", "last_update_id": 2, "received_at_ms": 2})
        queued = []
        while not feeder._book_update_queue.empty():
            queued.append(feeder._book_update_queue.get_nowait())
        by_symbol = {item["symbol"]: item["last_update_id"] for item in queued}
        self.assertEqual(by_symbol, {"ETHUSDT": 10, "BTCUSDT": 2})


if __name__ == "__main__":
    unittest.main()
