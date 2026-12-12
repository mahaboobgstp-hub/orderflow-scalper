import asyncio
import time

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime
from app.services.nine_layer_decision_engine import NineLayerDecisionEngine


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
            {"received_timestamp_ms": cutoff + 1, "side": "sell"},
        ]
    }
    runtime = _runtime_for_evidence(books, trades)
    result = runtime._capture_cycle_evidence(["BTCUSDT", "ETHUSDT"], "batch-1", cutoff)

    assert set(result["snapshots"]) == {"BTCUSDT", "ETHUSDT"}
    btc = result["snapshots"]["BTCUSDT"]
    eth = result["snapshots"]["ETHUSDT"]
    assert btc["provenance"]["batch_id"] == eth["provenance"]["batch_id"] == "batch-1"
    assert btc["provenance"]["batch_started_at_ms"] == eth["provenance"]["batch_started_at_ms"] == cutoff
    assert btc["provenance"]["symbol_cutoff_at_ms"] >= cutoff
    assert eth["provenance"]["symbol_cutoff_at_ms"] >= cutoff
    assert btc["provenance"]["book_age_at_cutoff_ms"] == 2_000
    assert [trade["received_timestamp_ms"] for trade in btc["trades"]] == [cutoff - 1_000]
    assert btc["provenance"]["trade_window_end_ms"] == btc["provenance"]["symbol_cutoff_at_ms"]
    assert btc["provenance"]["snapshot_policy"] == "PER_SYMBOL_TIMESTAMP_ALIGNED_IMMUTABLE_SNAPSHOT"


def test_stage3_snapshot_rejects_stale_future_and_unsynchronized_books():
    cutoff = int(time.time() * 1000)
    books = {
        "STALEUSDT": {"synchronized": True, "stale": False, "integrity_error": False,
                      "received_timestamp_ms": cutoff - 11_000, "sequence": 1},
        "FUTUREUSDT": {"synchronized": True, "stale": False, "integrity_error": False,
                       "received_timestamp_ms": cutoff + 1, "sequence": 2},
        "UNSYNCUSDT": {"synchronized": False, "stale": False, "integrity_error": False,
                       "received_timestamp_ms": cutoff - 100, "sequence": 3},
    }
    runtime = _runtime_for_evidence(books, {})
    result = runtime._capture_cycle_evidence(list(books), "batch-2", cutoff)
    assert result["snapshots"] == {}
    assert result["rejected"]["STALEUSDT"] == "BOOK_EXCEEDS_BATCH_FRESHNESS_LIMIT"
    assert result["rejected"]["FUTUREUSDT"] == "BOOK_TIMESTAMP_IN_FUTURE"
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



def test_stage3_nine_layer_evaluation_load_covers_201_eligible_symbols():
    class RiskEngine:
        def evaluate_runtime_gate(self, **kwargs):
            return {"allowed": True, "blockers": [], "gate_status": "PASS"}

    class SignalEngine:
        def build_candidate(self, result, market, **kwargs):
            return {"status": "NOT_ELIGIBLE", "candidate": None, "blockers": []}

    runtime = AutonomousPaperRuntime.__new__(AutonomousPaperRuntime)
    runtime.config = {
        "strategy_enabled": {
            "order_book_imbalance": False, "absorption": False,
            "liquidity_zones": False, "trade_flow_momentum": False,
        },
        "trading_direction": "BOTH",
    }
    runtime.market_data = object()
    runtime.decision_engine = NineLayerDecisionEngine(runtime.config)
    runtime.risk_engine = RiskEngine()
    runtime.signal_to_trade_engine = SignalEngine()
    runtime.broader_symbol = "BTCUSDT"

    now_ms = int(time.time() * 1000)
    candles = [
        {"open": 100 + i * 0.01, "high": 101 + i * 0.01,
         "low": 99 + i * 0.01, "close": 100.5 + i * 0.01,
         "timestamp_ms": now_ms - (60 - i) * 60_000}
        for i in range(60)
    ]
    symbols = [f"LOAD{i:03d}USDT" for i in range(201)]
    risk_snapshot = {
        "account_equity": 10_000, "risk_limit_basis_equity": 10_000,
        "closed_trades": [], "orders": [], "positions": {}, "fee_rate": 0.0004,
    }
    started = time.perf_counter()
    results = []
    for index, symbol in enumerate(symbols):
        market = {
            "symbol": symbol, "last_price": 100 + index,
            "spread_pct": 0.05, "quote_volume_24h": 10_000_000,
            "range_24h_pct": 5, "price_change_24h_pct": 1,
            "candles_1m": candles,
        }
        snapshot = {
            "book": {
                "synchronized": True, "stale": False, "integrity_error": False,
                "received_timestamp_ms": now_ms, "sequence": index,
                "bids": [[100, 10]], "asks": [[101, 10]],
            },
            "trades": [],
            "provenance": {
                "scan_id": "load-test-batch", "batch_id": "load-test-batch",
                "book_received_at_ms": now_ms,
                "trade_window_start_ms": now_ms - 30_000,
                "trade_window_end_ms": now_ms,
            },
        }
        result = runtime._evaluate_symbol(market, None, snapshot, demo_risk_snapshot=risk_snapshot)
        assert result is not None
        assert set(result["layers"]) == {
            "order_book_imbalance", "absorption", "liquidity_breakout",
            "aggressive_order_flow", "momentum", "spread_liquidity",
            "volatility_regime", "broader_market_context", "risk_execution",
        }
        results.append(result)
    elapsed = time.perf_counter() - started

    assert len(results) == 201
    assert elapsed < 5.0
