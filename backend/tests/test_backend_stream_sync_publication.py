import asyncio
import unittest
from unittest.mock import AsyncMock

from app.market_data.backend_stream import (
    BinanceOrderBookStream,
    _discard_depth_events_covered_by_snapshot,
)


class BinanceSnapshotBridgePublicationTests(unittest.TestCase):
    def setUp(self):
        self.published = []
        self.stream = BinanceOrderBookStream(
            symbol="ETHUSDT",
            on_book=self.published.append,
        )

    def test_bridge_publishes_initial_snapshot_immediately(self):
        self.stream._record_connection_success(now=1.0)
        self.stream._load_snapshot({
            "lastUpdateId": 100,
            "bids": [["2000", "2"]],
            "asks": [["2001", "3"]],
        })
        event = {
            "U": 99,
            "u": 101,
            "b": [["2000", "1.5"]],
            "a": [],
        }

        self.assertTrue(self.stream._apply_snapshot_bridge(event))
        self.assertTrue(self.stream.synchronized)
        self.assertEqual(len(self.published), 1)
        self.assertEqual(self.published[0]["symbol"], "ETHUSDT")
        self.assertEqual(self.published[0]["last_update_id"], 101)
        self.assertEqual(self.published[0]["bids"], [[2000.0, 1.5]])
        self.assertEqual(self.published[0]["asks"], [[2001.0, 3.0]])

    def test_invalid_bridge_does_not_publish_or_mark_synchronized(self):
        self.stream._record_connection_success(now=1.0)
        self.stream._load_snapshot({
            "lastUpdateId": 100,
            "bids": [["2000", "2"]],
            "asks": [["2001", "3"]],
        })
        gap_event = {"U": 102, "u": 102, "b": [], "a": []}

        self.assertFalse(self.stream._apply_snapshot_bridge(gap_event))
        self.assertFalse(self.stream.synchronized)
        self.assertEqual(self.published, [])

    def test_futures_bridge_requires_overlap_and_advancement(self):
        self.stream._load_snapshot({
            "lastUpdateId": 100,
            "bids": [["2000", "2"]],
            "asks": [["2001", "3"]],
        })
        self.assertTrue(self.stream._event_bridges_snapshot({"U": 99, "u": 101}))
        self.assertTrue(self.stream._event_bridges_snapshot({"U": 100, "u": 101}))
        self.assertFalse(self.stream._event_bridges_snapshot({"U": 101, "u": 102}))
        self.assertFalse(self.stream._event_bridges_snapshot({"U": 99, "u": 100}))

    def test_futures_bridge_accepts_direct_pu_snapshot_continuation(self):
        self.stream._load_snapshot({
            "lastUpdateId": 100,
            "bids": [["2000", "2"]],
            "asks": [["2001", "3"]],
        })
        self.assertTrue(self.stream._event_bridges_snapshot({"U": 101, "u": 102, "pu": 100}))
        self.assertFalse(self.stream._event_bridges_snapshot({"U": 101, "u": 102, "pu": 99}))

    def test_direct_pu_bridge_applies_and_publishes_book(self):
        self.stream._record_connection_success(now=1.0)
        self.stream._load_snapshot({
            "lastUpdateId": 100,
            "bids": [["2000", "2"]],
            "asks": [["2001", "3"]],
        })
        event = {"U": 101, "u": 102, "pu": 100, "b": [["2000", "1.5"]], "a": []}
        self.assertTrue(self.stream._apply_snapshot_bridge(event))
        self.assertTrue(self.stream.synchronized)
        self.assertEqual(self.stream.last_update_id, 102)
        self.assertEqual(self.stream.bids[2000.0], 1.5)
        self.assertEqual(len(self.published), 1)

    def test_snapshot_filter_discards_covered_events_and_retains_future_order(self):
        queue = asyncio.Queue()
        queue.put_nowait({"U": 90, "u": 99})
        queue.put_nowait({"U": 100, "u": 101})
        queue.put_nowait({"U": 102, "u": 103})
        discarded, retained = _discard_depth_events_covered_by_snapshot(queue, 100)
        self.assertEqual(discarded, 1)
        self.assertEqual(retained, 2)
        self.assertEqual(queue.get_nowait()["u"], 101)
        self.assertEqual(queue.get_nowait()["u"], 103)
        self.assertTrue(queue.empty())

    def test_reconnect_bridge_publishes_and_counts_recovery(self):
        self.stream._record_connection_success(now=1.0)
        self.stream._record_disconnect("test_disconnect")
        self.stream._record_connection_success(now=2.0)
        self.stream._load_snapshot({
            "lastUpdateId": 200,
            "bids": [["2000", "2"]],
            "asks": [["2001", "3"]],
        })
        event = {"U": 199, "u": 201, "b": [], "a": []}

        self.assertTrue(self.stream._apply_snapshot_bridge(event))
        self.assertEqual(self.stream.recovery_count, 1)
        self.assertEqual(len(self.published), 1)
        self.assertEqual(self.published[0]["last_update_id"], 201)



if __name__ == "__main__":
    unittest.main()


class _CountingQueue(asyncio.Queue):
    def __init__(self):
        super().__init__()
        self.get_count = 0
        self.got = []
    async def get(self):
        self.get_count += 1
        event = await super().get()
        self.got.append(event)
        return event

class BinanceExternalConsumerSnapshotBacklogTests(unittest.IsolatedAsyncioTestCase):
    async def test_initial_snapshot_discards_covered_buffered_events_before_bridge(self):
        stream = BinanceOrderBookStream("SOLUSDT")
        stream._fetch_snapshot = AsyncMock(return_value={"lastUpdateId":100,"bids":[["60","2"]],"asks":[["61","3"]]})
        queue = _CountingQueue()
        queue.put_nowait({"U":90,"u":99,"b":[],"a":[]})
        queue.put_nowait({"U":99,"u":101,"b":[["60","1.5"]],"a":[]})
        queue.put_nowait({"U":102,"u":103,"pu":101,"b":[],"a":[]})
        task=asyncio.create_task(stream.consume_external_events(queue))
        try:
            for _ in range(20):
                if stream.synchronized and stream.last_update_id == 103: break
                await asyncio.sleep(0)
            self.assertTrue(stream.synchronized)
            self.assertEqual(stream.last_update_id,103)
            self.assertEqual([event["U"] for event in queue.got], [99,102])
            self.assertEqual(stream._fetch_snapshot.await_count,1)
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
