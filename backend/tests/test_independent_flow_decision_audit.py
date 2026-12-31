import pytest

from app.execution import independent_flow_engine as flow_module
from app.execution.independent_flow_engine import IndependentFlowExecutionEngine
from app.services import decision_history_store


class DummyClient:
    base_url = "https://demo-fapi.binance.com"


class DummyOrderService:
    pass


class HealthyMonitor:
    async def snapshot(self, environment, symbol, *, include_price_samples=False):
        return {
            "symbol": symbol,
            "book_ready": True,
            "feed": {"healthy": True},
            "price": 0.13,
            "captured_at_ms": 1798650000000,
            "trade_flow_15s": {
                "aggressive_buy_usdt": 100.0,
                "aggressive_sell_usdt": 20.0,
                "trade_count": 10,
                "delta_usdt": 80.0,
            },
            "depth": {"10": {"imbalance_pct": 12.0}},
            "spread_bps": 5.0,
        }


@pytest.mark.asyncio
async def test_independent_flow_shadow_decision_is_hidden_until_fill(tmp_path, monkeypatch):
    db_path = tmp_path / "decision-history.sqlite3"
    monkeypatch.setattr(decision_history_store, "DB_PATH", str(db_path))
    monkeypatch.setattr(decision_history_store, "_initialized", False)

    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    engine.monitors["REDUSDT"] = HealthyMonitor()
    engine.shadow_only = True

    await engine._evaluate_symbol("REDUSDT", None)

    # This test runs in shadow-only mode, so the candidate is not an executed fill.
    # It must not appear in the filled-executions-only Decision Snapshot list.
    assert decision_history_store.list_decisions(limit=10) == []


@pytest.mark.asyncio
async def test_independent_flow_does_not_store_hold_decision_when_flow_is_not_aligned(tmp_path, monkeypatch):
    db_path = tmp_path / "decision-history.sqlite3"
    monkeypatch.setattr(decision_history_store, "DB_PATH", str(db_path))
    monkeypatch.setattr(decision_history_store, "_initialized", False)

    class WeakMonitor(HealthyMonitor):
        async def snapshot(self, environment, symbol):
            data = await super().snapshot(environment, symbol)
            data["trade_flow_15s"]["aggressive_buy_usdt"] = 10.0
            data["trade_flow_15s"]["aggressive_sell_usdt"] = 10.0
            data["depth"]["10"]["imbalance_pct"] = 0.0
            return data

    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    engine.monitors["REDUSDT"] = WeakMonitor()
    engine.shadow_only = True

    await engine._evaluate_symbol("REDUSDT", None)

    rows = decision_history_store.list_decisions(limit=10)
    assert rows == []
