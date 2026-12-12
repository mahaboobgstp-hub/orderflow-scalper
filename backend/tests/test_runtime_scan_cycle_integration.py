import asyncio
import time

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime
from app.services.nine_layer_decision_engine import NineLayerDecisionEngine
from app.services.paper_trading import PaperTradingEngine
from app.services.risk_management import RiskManagementEngine


class CycleScanner:
    min_quote_volume_usdt = 0

    async def scan(self, limit=None, include_rejected=False):
        return {
            "markets": [{
                "symbol": "BTCUSDT", "last_price": 100.0,
                "spread_pct": 0.02, "quote_volume_24h": 50_000_000,
                "range_24h_pct": 3.0, "price_change_24h_pct": 1.2,
                "suitability_score": 90,
            }],
            "total_symbols_scanned": 500,
            "candidate_count": 1,
            "selected_count": 1,
            "scanned_at_ms": int(time.time() * 1000),
            "market_breadth": {
                "btc_change_pct": 0.3,
                "coverage_count": 500,
                "market_breadth_pct": 0.55,
                "average_market_return_pct": 0.2,
            },
        }


class CycleMarketData:
    def __init__(self):
        self.book = {
            "synchronized": True, "stale": False, "integrity_error": None,
            "received_timestamp_ms": 0, "sequence": 777,
            "bids": [[99.0, 10.0]], "asks": [[101.0, 10.0]],
        }
        self.trades = []
        self.book_reads = 0
        self.trade_reads = 0

    def get_book(self, exchange, symbol):
        assert exchange == "binance"
        assert symbol == "BTCUSDT"
        self.book_reads += 1
        # If the runtime fetches a second book during layer evaluation instead of
        # using the frozen cycle snapshot, it will see a different sequence.
        if self.book_reads > 2:
            return {**self.book, "sequence": 999}
        return dict(self.book)

    def get_recent_trades(self, exchange, symbol, limit):
        assert exchange == "binance"
        self.trade_reads += 1
        return list(self.trades[-limit:])


class CycleFeeder:
    def __init__(self, market_data):
        self.market_data = market_data
        self.subscriptions = []

    async def set_symbols(self, symbols):
        self.subscriptions.append(list(symbols))
        now_ms = int(time.time() * 1000)
        self.market_data.book["received_timestamp_ms"] = now_ms
        self.market_data.trades = [
            {"price": 100.0 + i * 0.01, "quantity": 1.0, "side": "buy",
             "received_timestamp_ms": now_ms}
            for i in range(20)
        ]
        return {"requested": symbols, "active": symbols}

    def status(self):
        return {"subscription_architecture": "TEST_COMBINED_STREAMS"}


class Detector:
    def __init__(self, output):
        self.output = output

    def analyze(self, *args):
        return self.output


def test_one_scan_uses_one_frozen_binance_demo_book_and_trade_window_for_decision():
    market_data = CycleMarketData()
    flow = {
        "metrics": {"delta_ratio": 0.9, "price_move_pct": 0.5, "momentum_activity": "ACCELERATING"},
        "trade_count": 40,
    }
    runtime = AutonomousPaperRuntime(
        scanner=CycleScanner(),
        paper_engine=PaperTradingEngine(10_000),
        config={
            "min_opportunity_score": 70, "scanner_interval_seconds": 5,
            "max_open_positions": 3, "max_daily_loss_pct": 2,
            "max_consecutive_losses": 3, "risk_per_trade_pct": 0.5,
            "max_total_exposure_pct": 25, "max_leverage": 3,
            "initial_stop_loss_pct": 1, "trailing_stop_enabled": True,
            "trailing_stop_pct": 1, "trailing_take_profit_enabled": True,
            "trailing_take_profit_activation_pct": 1, "trailing_take_profit_pct": 0.5,
        },
        watchlist=["BTCUSDT"],
        market_data=market_data,
        feeder=CycleFeeder(market_data),
        imbalance=Detector({"metrics": {"weighted_imbalance": 0.9}, "quality": {"score": 90}}),
        absorption=Detector({"metrics": {"buy_absorption_score": 0, "sell_absorption_score": 0.8}, "quality": {"score": 90}}),
        zones=Detector({"zones": [{"interaction_state": "BREAKOUT_UP", "zone_price": 100}]}),
        trade_flow=Detector(flow),
        risk_engine=RiskManagementEngine(),
        decision_engine=NineLayerDecisionEngine({"decision_score_threshold": 55}),
        demo_account_provider=lambda: None,
    )

    async def demo_account_snapshot():
        return {
            "account_equity": 5_000, "risk_limit_basis_equity": 5_000,
            "positions": {}, "closed_trades": [], "orders": [], "fee_rate": 0.0004,
        }

    runtime.demo_account_provider = demo_account_snapshot

    async def run_one_cycle():
        # The four-stage runtime consumes the last-known-good Stage 2 snapshot;
        # seed it here because this test isolates one Stage 3 decision cycle.
        runtime._stage2_snapshot = await runtime.scanner.scan()
        runtime._stage2_last_success_at = time.time()
        runtime._running = True
        task = asyncio.create_task(runtime._loop())
        try:
            deadline = time.monotonic() + 3
            while runtime._scan_count < 1 and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            assert runtime._scan_count == 1
        finally:
            runtime._running = False
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run_one_cycle())

    assert runtime._last_scan["scanned"] == 500
    assert runtime._last_scan["scan_duration_seconds"] >= 0
    assert runtime._last_scan["scan_completed_at_ms"] >= runtime._last_scan["scan_started_at_ms"]
    assert runtime._scan_progress["status"] == "COMPLETED"
    assert runtime._scan_progress["duration_seconds"] == runtime._last_scan["scan_duration_seconds"]
    assert runtime._scan_progress["completed_symbols"] == 1
    assert runtime._last_scan["order_book_readiness"]["requested"] == 1
    assert runtime._last_scan["order_book_readiness"]["ready"] == 1
    assert runtime._last_scan["decision_summary"]["evaluated"] == 1
    assert len(runtime._decisions) == 1
    decision = runtime._decisions[0]
    evidence = decision["market_evidence"]
    assert evidence["scan_id"] == runtime._last_scan["scan_id"]
    assert evidence["book_update_id"] == 777
    assert evidence["book_received_at_ms"] >= runtime._last_scan["market_snapshot_at_ms"]
    assert evidence["trade_window_start_ms"] == runtime._last_scan["market_snapshot_at_ms"]
    assert evidence["trade_count"] == 20
    assert decision["signal_to_trade"]["candidate"]["scan_id"] == evidence["scan_id"] if decision["signal_to_trade"].get("candidate") else True
    assert market_data.book_reads == 2
    assert market_data.trade_reads == 1



def test_stage3_event_dispatch_uses_fixed_worker_pool_for_many_symbols():
    class MultiSymbolMarketData:
        def __init__(self, symbols):
            now_ms = int(time.time() * 1000)
            self.books = {
                symbol: {
                    "symbol": symbol, "synchronized": True, "stale": False,
                    "integrity_error": None, "received_timestamp_ms": now_ms,
                    "sequence": index + 1, "bids": [[100.0, 1.0]], "asks": [[101.0, 1.0]],
                }
                for index, symbol in enumerate(symbols)
            }

        def get_book(self, exchange, symbol):
            assert exchange == "binance"
            return dict(self.books[symbol])

    class QueueFeeder:
        def __init__(self):
            self._book_update_queue = asyncio.Queue()

        async def next_book_update(self):
            return await self._book_update_queue.get()

    async def scenario():
        symbols = [f"COIN{index:03d}USDT" for index in range(40)]
        market_data = MultiSymbolMarketData(symbols)
        feeder = QueueFeeder()
        runtime = AutonomousPaperRuntime(
            scanner=CycleScanner(),
            paper_engine=PaperTradingEngine(10_000),
            config={"stage3_max_concurrent_symbols": 4, "stage3_symbol_min_interval_ms": 0},
            watchlist=symbols,
            market_data=market_data,
            feeder=feeder,
            risk_engine=RiskManagementEngine(),
            decision_engine=NineLayerDecisionEngine(),
        )
        runtime._stage2_snapshot = {
            "markets": [{"symbol": symbol, "last_price": 100.0} for symbol in symbols]
        }
        evaluated = []
        runtime._capture_cycle_evidence = lambda requested, scan_id, started: {
            "snapshots": {
                symbol: {
                    "book": market_data.get_book("binance", symbol),
                    "trades": [],
                    "provenance": {
                        "scan_id": scan_id,
                        "book_update_id": market_data.books[symbol]["sequence"],
                        "book_received_at_ms": market_data.books[symbol]["received_timestamp_ms"],
                        "trade_window_start_ms": started,
                        "trade_window_end_ms": int(time.time() * 1000),
                        "trade_count": 0,
                    },
                }
                for symbol in requested
            },
            "rejected": {},
        }
        def evaluate_symbol(market, broader, evidence, demo_risk_snapshot=None):
            evaluated.append(market["symbol"])
            return {
                "symbol": market["symbol"], "decision": "HOLD", "side": "NEUTRAL",
                "signal_to_trade": {},
            }
        runtime._evaluate_symbol = evaluate_symbol
        runtime._queue_decision_persistence = lambda decisions: None
        runtime._running = True
        task = asyncio.create_task(runtime._stage3_event_loop())
        try:
            deadline = time.monotonic() + 1.0
            while runtime._stage3_worker_count != 4 and time.monotonic() < deadline:
                await asyncio.sleep(0.005)
            assert runtime._stage3_worker_count == 4
            for index, symbol in enumerate(symbols):
                await feeder._book_update_queue.put({
                    "symbol": symbol, "last_update_id": index + 1,
                    "received_at_ms": market_data.books[symbol]["received_timestamp_ms"],
                })
            deadline = time.monotonic() + 3.0
            while len(evaluated) < len(symbols) and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            assert set(evaluated) == set(symbols)
            assert runtime._stage3_evaluated_event_count == len(symbols)
            assert runtime._stage3_worker_count == 4
        finally:
            runtime._running = False
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert runtime._stage3_worker_count == 0

    asyncio.run(scenario())



def test_stage3_event_rejects_stale_books_and_suppresses_duplicate_sequences():
    class SingleSymbolMarketData:
        def __init__(self):
            self.book = {
                "symbol": "BTCUSDT", "synchronized": True, "stale": False,
                "integrity_error": None, "received_timestamp_ms": int(time.time() * 1000),
                "sequence": 9001, "bids": [[100.0, 1.0]], "asks": [[101.0, 1.0]],
            }

        def get_book(self, exchange, symbol):
            assert exchange == "binance" and symbol == "BTCUSDT"
            return dict(self.book)

    class QueueFeeder:
        def __init__(self):
            self._book_update_queue = asyncio.Queue()

        async def next_book_update(self):
            return await self._book_update_queue.get()

    async def scenario():
        market_data = SingleSymbolMarketData()
        feeder = QueueFeeder()
        runtime = AutonomousPaperRuntime(
            scanner=CycleScanner(),
            paper_engine=PaperTradingEngine(10_000),
            config={"stage3_max_concurrent_symbols": 1, "stage3_symbol_min_interval_ms": 0},
            watchlist=["BTCUSDT"], market_data=market_data, feeder=feeder,
            risk_engine=RiskManagementEngine(), decision_engine=NineLayerDecisionEngine(),
        )
        runtime._stage2_snapshot = {"markets": [{"symbol": "BTCUSDT", "last_price": 100.0}]}
        evaluated = []
        def capture(requested, scan_id, started):
            book = market_data.get_book("binance", "BTCUSDT")
            return {
                "snapshots": {
                    "BTCUSDT": {
                        "book": book, "trades": [],
                        "provenance": {
                            "scan_id": scan_id, "book_update_id": book["sequence"],
                            "book_received_at_ms": book["received_timestamp_ms"],
                            "trade_window_start_ms": started,
                            "trade_window_end_ms": int(time.time() * 1000), "trade_count": 0,
                        },
                    }
                },
                "rejected": {},
            }
        runtime._capture_cycle_evidence = capture
        def evaluate_symbol(market, broader, evidence, demo_risk_snapshot=None):
            evaluated.append(evidence["provenance"]["book_update_id"])
            return {"symbol": "BTCUSDT", "decision": "HOLD", "side": "NEUTRAL", "signal_to_trade": {}}
        runtime._evaluate_symbol = evaluate_symbol
        runtime._queue_decision_persistence = lambda decisions: None
        runtime._running = True
        task = asyncio.create_task(runtime._stage3_event_loop())
        try:
            await asyncio.sleep(0.05)
            await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 9001})
            deadline = time.monotonic() + 2.0
            while len(evaluated) < 1 and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            assert evaluated == [9001]

            # A duplicate notification for the already-consumed book sequence
            # must not produce a second nine-layer decision.
            await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 9001})
            await asyncio.sleep(0.1)
            assert evaluated == [9001]

            # Stage 2 readiness is authoritative; stale books are never evaluated.
            market_data.book["sequence"] = 9002
            market_data.book["stale"] = True
            await feeder._book_update_queue.put({"symbol": "BTCUSDT", "last_update_id": 9002})
            await asyncio.sleep(0.1)
            assert evaluated == [9001]
            assert runtime._stage3_evaluated_event_count == 1
        finally:
            runtime._running = False
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())
