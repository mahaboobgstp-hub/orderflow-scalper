import time

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime
from app.services.nine_layer_decision_engine import NineLayerDecisionEngine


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
