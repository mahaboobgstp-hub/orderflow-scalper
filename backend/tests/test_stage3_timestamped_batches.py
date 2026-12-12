import asyncio
import time

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


class TimestampedMarketData:
    def __init__(self, books, trades):
        self.books = books
        self.trades = trades

    def get_book(self, exchange, symbol):
        return self.books.get(symbol)

    def get_recent_trades(self, exchange, symbol, limit):
        return list(self.trades.get(symbol, []))[-limit:]


def _runtime_for_evidence(books, trades, config=None):
    runtime = AutonomousPaperRuntime.__new__(AutonomousPaperRuntime)
    runtime.config = {"stage3_trade_window_seconds": 30, "stage3_max_book_age_seconds": 10, **(config or {})}
    runtime.market_data = TimestampedMarketData(books, trades)
    return runtime


def test_stage3_snapshot_uses_common_cutoff_and_accepts_valid_older_book_state():
    cutoff = int(time.time() * 1000)
    books = {
        "BTCUSDT": {
            "synchronized": True, "stale": False, "integrity_error": False,
            "received_timestamp_ms": cutoff - 2_000, "sequence": 101,
            "bids": [[100, 2]], "asks": [[101, 3]],
        },
        "ETHUSDT": {
            "synchronized": True, "stale": False, "integrity_error": False,
            "received_timestamp_ms": cutoff - 500, "sequence": 202,
            "bids": [[200, 2]], "asks": [[201, 3]],
        },
    }
    trades = {
        "BTCUSDT": [
            {"received_timestamp_ms": cutoff - 31_000, "side": "buy"},
            {"received_timestamp_ms": cutoff - 1_000, "side": "buy"},
            {"received_timestamp_ms": cutoff + 60_000, "side": "sell"},
        ]
    }
    runtime = _runtime_for_evidence(books, trades)
    result = runtime._capture_cycle_evidence(["BTCUSDT", "ETHUSDT"], "batch-1", cutoff)

    assert set(result["snapshots"]) == {"BTCUSDT", "ETHUSDT"}
    btc = result["snapshots"]["BTCUSDT"]
    eth = result["snapshots"]["ETHUSDT"]
    assert btc["provenance"]["batch_id"] == eth["provenance"]["batch_id"] == "batch-1"
    assert btc["provenance"]["batch_started_at_ms"] == eth["provenance"]["batch_started_at_ms"] == cutoff
    assert btc["provenance"]["symbol_cutoff_at_ms"] == cutoff
    assert eth["provenance"]["symbol_cutoff_at_ms"] == cutoff
    assert btc["provenance"]["captured_at_ms"] == eth["provenance"]["captured_at_ms"] == cutoff
    assert btc["provenance"]["trade_window_end_ms"] == eth["provenance"]["trade_window_end_ms"] == cutoff
    assert btc["provenance"]["book_age_at_cutoff_ms"] == 2_000
    assert [trade["received_timestamp_ms"] for trade in btc["trades"]] == [cutoff - 1_000]
    assert btc["provenance"]["trade_window_end_ms"] == btc["provenance"]["symbol_cutoff_at_ms"]
    assert btc["provenance"]["snapshot_policy"] == "COMMON_BATCH_CUTOFF_IMMUTABLE_SNAPSHOT"
    # Snapshot data must remain frozen if the live feed mutates after capture.
    books["BTCUSDT"]["bids"][0][1] = 999
    assert btc["book"]["bids"][0][1] == 2


def test_stage3_snapshot_rejects_stale_future_and_unsynchronized_books():
    cutoff = int(time.time() * 1000)
    books = {
        "STALEUSDT": {"synchronized": True, "stale": False, "integrity_error": False,
                      "received_timestamp_ms": cutoff - 11_000, "sequence": 1},
        "FUTUREUSDT": {"synchronized": True, "stale": False, "integrity_error": False,
                       "received_timestamp_ms": cutoff + 60_000, "sequence": 2},
        "UNSYNCUSDT": {"synchronized": False, "stale": False, "integrity_error": False,
                       "received_timestamp_ms": cutoff - 100, "sequence": 3},
    }
    runtime = _runtime_for_evidence(books, {})
    result = runtime._capture_cycle_evidence(list(books), "batch-2", cutoff)
    assert result["snapshots"] == {}
    assert result["rejected"]["STALEUSDT"] == "BOOK_EXCEEDS_BATCH_FRESHNESS_LIMIT"
    assert result["rejected"]["FUTUREUSDT"] == "BOOK_TIMESTAMP_AFTER_BATCH_CUTOFF"
    assert result["rejected"]["UNSYNCUSDT"] == "BOOK_NOT_SYNCHRONIZED_FRESH"


def test_stage3_batch_snapshot_load_covers_201_symbols_without_feed_resubscription():
    cutoff = int(time.time() * 1000)
    symbols = [f"PAIR{i:03d}USDT" for i in range(201)]
    books = {
        symbol: {"synchronized": True, "stale": False, "integrity_error": False,
                 "received_timestamp_ms": cutoff - (i % 4) * 250, "sequence": i,
                 "bids": [[100, 1]], "asks": [[101, 1]]}
        for i, symbol in enumerate(symbols)
    }
    trades = {symbol: [{"received_timestamp_ms": cutoff - 500, "side": "buy"}] for symbol in symbols}
    runtime = _runtime_for_evidence(books, trades)
    started = time.perf_counter()
    result = runtime._capture_cycle_evidence(symbols, "load-batch", cutoff)
    elapsed = time.perf_counter() - started

    assert len(result["snapshots"]) == 201
    assert not result["rejected"]
    assert {row["provenance"]["batch_id"] for row in result["snapshots"].values()} == {"load-batch"}
    assert all(row["provenance"]["batch_started_at_ms"] == cutoff for row in result["snapshots"].values())
    assert all(row["provenance"]["symbol_cutoff_at_ms"] >= cutoff for row in result["snapshots"].values())
    assert elapsed < 1.0
