import unittest

from app.market_data.backend_stream import BinanceOrderBookStream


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
            "U": 101,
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

    def test_reconnect_bridge_publishes_and_counts_recovery(self):
        self.stream._record_connection_success(now=1.0)
        self.stream._record_disconnect("test_disconnect")
        self.stream._record_connection_success(now=2.0)
        self.stream._load_snapshot({
            "lastUpdateId": 200,
            "bids": [["2000", "2"]],
            "asks": [["2001", "3"]],
        })
        event = {"U": 201, "u": 201, "b": [], "a": []}

        self.assertTrue(self.stream._apply_snapshot_bridge(event))
        self.assertEqual(self.stream.recovery_count, 1)
        self.assertEqual(len(self.published), 1)
        self.assertEqual(self.published[0]["last_update_id"], 201)



if __name__ == "__main__":
    unittest.main()
