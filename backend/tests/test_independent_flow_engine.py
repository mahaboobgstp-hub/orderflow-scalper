import pytest

from app.execution.independent_flow_engine import IndependentFlowExecutionEngine


class DummyClient:
    base_url = "https://demo-fapi.binance.com"


class DummyOrderService:
    pass


def test_watchlist_normalizes_and_deduplicates_symbols():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    assert engine.normalize_symbols([" btcusdt ", "ETHUSDT", "BTCUSDT"]) == ["BTCUSDT", "ETHUSDT"]


def test_watchlist_rejects_more_than_ten_symbols():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    symbols = [f"COIN{i}USDT" for i in range(11)]
    with pytest.raises(ValueError, match="up to 10"):
        engine.normalize_symbols(symbols)


def test_watchlist_rejects_non_usdt_symbols():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    with pytest.raises(ValueError):
        engine.normalize_symbols(["BTCUSDC"])


def test_initial_status_is_stopped_and_demo_only():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    status = engine.status()
    assert status["running"] is False
    assert status["environment"] == "BINANCE_FUTURES_DEMO"
    assert status["position_mode"] == "ONE_WAY"
    assert status["take_profit_enabled"] is True
    assert status["stop_loss_enabled"] is True
    assert status["total_positions"] == 0
    assert status["positions_taken_today"] == 0
    assert status["positions_closed_today"] == 0
    assert status["total_open_positions"] == 0
    assert status["existing_nine_layer_engine_connected"] is False
