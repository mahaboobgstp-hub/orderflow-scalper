import asyncio

from app.momentum_survival_executor import IndependentMomentumSurvivalExecutor


class FakeClient:
    pass


def test_executor_starts_disabled_and_reports_demo_scope():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    status = executor.status()
    assert status["enabled"] is False
    assert status["mode"] == "BINANCE_FUTURES_DEMO_ONLY"
    assert status["independent_position_discovery"] is True
    assert status["position_discovery_source"] == "BINANCE_USER_DATA_STREAM_WITH_STARTUP_RECONCILIATION"


def test_market_callbacks_accept_valid_book_and_trade():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    executor.ingest_book({
        "symbol": "BTCUSDT", "received_at_ms": 1000,
        "bids": [["100", "2"], ["99", "3"]],
        "asks": [["101", "2"], ["102", "3"]],
    })
    executor.ingest_trade({"s": "BTCUSDT", "q": "0.5", "T": 1000, "m": False})
    assert "BTCUSDT" in executor.books
    assert len(executor.trades["BTCUSDT"]) == 1


def test_invalid_or_crossed_book_is_ignored():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    executor.ingest_book({
        "symbol": "BTCUSDT", "received_at_ms": 1000,
        "bids": [["101", "2"]], "asks": [["100", "2"]],
    })
    assert "BTCUSDT" not in executor.books


class PositionClient:
    async def get_position_risk(self):
        return [
            {"symbol": "BTCUSDT", "positionAmt": "0.01", "entryPrice": "60000"},
            {"symbol": "ETHUSDT", "positionAmt": "0", "entryPrice": "0"},
        ]


class RecordingFeeder:
    def __init__(self):
        self.symbol_sets = []

    async def set_symbols(self, symbols):
        self.symbol_sets.append(list(symbols))


def test_startup_reconciliation_registers_only_active_binance_positions():
    executor = IndependentMomentumSurvivalExecutor(PositionClient())
    feeder = RecordingFeeder()
    executor.feeder = feeder

    asyncio.run(executor.reconcile_positions(reason="TEST"))

    assert feeder.symbol_sets == [["BTCUSDT"]]
    assert set(executor.positions) == {"BTCUSDT"}
    assert executor.positions["BTCUSDT"]["quantity"] == 0.01
    assert executor.positions["BTCUSDT"]["side"] == "BUY"
    assert executor.status()["last_reconcile_ms"] > 0


def test_account_update_registers_new_position_and_removes_flat_position():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    feeder = RecordingFeeder()
    executor.feeder = feeder

    async def run():
        await executor._handle_account_event({
            "e": "ACCOUNT_UPDATE",
            "a": {"P": [{"s": "ETHUSDT", "pa": "0.2", "ep": "3000", "ps": "BOTH"}]},
        })
        assert set(executor.positions) == {"ETHUSDT"}
        await executor._handle_account_event({
            "e": "ACCOUNT_UPDATE",
            "a": {"P": [{"s": "ETHUSDT", "pa": "0", "ep": "0", "ps": "BOTH"}]},
        })

    asyncio.run(run())
    assert executor.positions == {}
    assert feeder.symbol_sets == [["ETHUSDT"], []]


def test_unsupported_hedge_position_update_is_not_registered():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    asyncio.run(executor._handle_account_event({
        "e": "ACCOUNT_UPDATE",
        "a": {"P": [{"s": "ETHUSDT", "pa": "0.2", "ep": "3000", "ps": "LONG"}]},
    }))
    assert executor.positions == {}



def test_repeated_adverse_pressure_is_not_markov_recovery():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    now = 50_000
    executor.pressure_history["BTCUSDT"].extend(
        (now - offset, -0.5, 100.0) for offset in range(700, 0, -100)
    )
    executor.ingest_book({
        "symbol": "BTCUSDT", "received_at_ms": now,
        "bids": [["99", "5"]], "asks": [["101", "5"]],
    })
    executor.ingest_trade({"s": "BTCUSDT", "q": "1.0", "T": now, "m": True})

    evidence = executor._evidence("BTCUSDT", "BUY", now)

    assert evidence is not None
    assert evidence["current_state"] == "ADVERSE"
    assert evidence["transition_rates"]["ADVERSE"]["FAVOURABLE"] == 0.0
    assert evidence["transition_rates"]["ADVERSE"]["NEUTRAL"] == 0.0
    assert evidence["adverse_to_favourable_transitions"] == 0
    assert "NEUTRAL" in evidence["transition_counts"]
