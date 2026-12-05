import time
import unittest

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


class FakeMarketData:
    def __init__(self, book, trades=None):
        self.book = book
        self.trades = trades or []

    def get_book(self, exchange, symbol):
        assert exchange == "binance"
        return self.book

    def get_recent_trades(self, exchange, symbol, limit):
        assert exchange == "binance"
        return self.trades[-limit:]


class ScanScopedEvidenceTests(unittest.TestCase):
    def test_capture_rejects_book_updated_before_current_market_snapshot(self):
        now_ms = int(time.time() * 1000)
        runtime = object.__new__(AutonomousPaperRuntime)
        runtime.market_data = FakeMarketData({
            "synchronized": True, "stale": False, "integrity_error": None,
            "received_timestamp_ms": now_ms - 100, "sequence": 123,
            "bids": [[100, 1]], "asks": [[101, 1]],
        })

        captured = runtime._capture_cycle_evidence(["BTCUSDT"], "scan-new", now_ms)

        self.assertEqual(captured["snapshots"], {})
        self.assertEqual(captured["rejected"]["BTCUSDT"], "BOOK_FROM_PREVIOUS_SCAN_CYCLE")

    def test_capture_freezes_book_and_only_current_cycle_trades(self):
        now_ms = int(time.time() * 1000) - 1000
        runtime = object.__new__(AutonomousPaperRuntime)
        runtime.market_data = FakeMarketData(
            {
                "synchronized": True, "stale": False, "integrity_error": None,
                "received_timestamp_ms": now_ms + 1, "sequence": 456,
                "bids": [[100, 1]], "asks": [[101, 1]],
            },
            [
                {"price": 100, "quantity": 1, "received_timestamp_ms": now_ms - 10},
                {"price": 101, "quantity": 2, "received_timestamp_ms": now_ms + 2},
            ],
        )

        captured = runtime._capture_cycle_evidence(["BTCUSDT"], "scan-123", now_ms)

        evidence = captured["snapshots"]["BTCUSDT"]
        self.assertEqual(evidence["provenance"]["scan_id"], "scan-123")
        self.assertEqual(evidence["provenance"]["book_update_id"], 456)
        self.assertEqual(len(evidence["trades"]), 1)
        self.assertEqual(evidence["trades"][0]["price"], 101)

    def test_wait_requires_book_update_after_scan_boundary(self):
        now_ms = int(time.time() * 1000)
        runtime = object.__new__(AutonomousPaperRuntime)
        runtime.market_data = FakeMarketData({
            "synchronized": True, "stale": False, "integrity_error": None,
            "received_timestamp_ms": now_ms - 5, "sequence": 1,
        })

        import asyncio
        result = asyncio.run(runtime._wait_for_order_books(
            ["BTCUSDT"], timeout_seconds=0.01, scan_started_at_ms=now_ms
        ))

        self.assertEqual(result["ready"], [])
        self.assertEqual(result["waiting"], ["BTCUSDT"])


if __name__ == "__main__":
    unittest.main()
