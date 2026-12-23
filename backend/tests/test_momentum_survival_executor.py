from app.momentum_survival_executor import IndependentMomentumSurvivalExecutor


class FakeClient:
    pass


def test_executor_starts_disabled_and_reports_demo_scope():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    status = executor.status()
    assert status["enabled"] is False
    assert status["mode"] == "BINANCE_FUTURES_DEMO_ONLY"
    assert status["independent_position_discovery"] is True


def test_market_callbacks_accept_valid_book_and_trade():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    executor.ingest_book({
        "symbol": "BTCUSDT",
        "received_at_ms": 1000,
        "bids": [["100", "2"], ["99", "3"]],
        "asks": [["101", "2"], ["102", "3"]],
    })
    executor.ingest_trade({
        "s": "BTCUSDT", "q": "0.5", "T": 1000, "m": False,
    })
    assert "BTCUSDT" in executor.books
    assert len(executor.trades["BTCUSDT"]) == 1


def test_invalid_or_crossed_book_is_ignored():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    executor.ingest_book({
        "symbol": "BTCUSDT",
        "received_at_ms": 1000,
        "bids": [["101", "2"]],
        "asks": [["100", "2"]],
    })
    assert "BTCUSDT" not in executor.books
