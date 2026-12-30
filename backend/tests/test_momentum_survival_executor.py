import pytest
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
        (now - offset, -0.5, 100.0) for offset in range(1000, 0, -100)
    )
    executor.ingest_book({
        "symbol": "BTCUSDT", "received_at_ms": now,
        "bids": [["99", "5"]], "asks": [["101", "5"]],
    })
    executor.ingest_trade({"s": "BTCUSDT", "q": "5.0", "T": now, "m": True})

    evidence = executor._evidence("BTCUSDT", "BUY", now)

    assert evidence is not None
    assert evidence["current_state"] == "ADVERSE"
    assert evidence["transition_rates"]["ADVERSE"]["FAVOURABLE"] == 0.0
    assert evidence["transition_rates"]["ADVERSE"]["NEUTRAL"] == 0.0
    assert evidence["adverse_to_favourable_transitions"] == 0
    assert "NEUTRAL" in evidence["transition_counts"]


class CloseGuardClient:
    def __init__(self):
        self.position_reads = 0

    async def get_position_risk(self, symbol=None):
        self.position_reads += 1
        raise AssertionError("Disabled executor must not contact Binance for a close")


def test_disabled_executor_blocks_close_before_binance_submission():
    client = CloseGuardClient()
    executor = IndependentMomentumSurvivalExecutor(client)
    executor.configure(enabled=False)

    result = asyncio.run(executor._close(
        {"symbol": "BTCUSDT", "side": "BUY", "entry_price": 60000},
        {"reason": "TEST"},
    ))

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXECUTOR_DISABLED"
    assert client.position_reads == 0


def test_executor_checkbox_configuration_controls_execution_state():
    executor = IndependentMomentumSurvivalExecutor(FakeClient())
    assert executor.configure(enabled=True)["enabled"] is True
    assert executor.configure(enabled=False)["enabled"] is False


def test_symbol_evaluation_failure_does_not_fail_account_wide_monitor():
    class QueueFeeder:
        def __init__(self):
            self.queue = asyncio.Queue()

        async def next_book_update(self):
            return await self.queue.get()

    async def run():
        executor = IndependentMomentumSurvivalExecutor(FakeClient())
        feeder = QueueFeeder()
        executor.feeder = feeder
        executor.positions = {
            "BTCUSDT": {"symbol": "BTCUSDT", "side": "BUY", "entry_price": 60000},
            "ETHUSDT": {"symbol": "ETHUSDT", "side": "BUY", "entry_price": 3000},
        }
        calls = []

        async def evaluate(symbol):
            calls.append(symbol)
            if symbol == "BTCUSDT":
                raise RuntimeError("simulated symbol-local failure")

        executor._evaluate_symbol = evaluate
        await feeder.queue.put({"symbol": "BTCUSDT"})
        await feeder.queue.put({"symbol": "ETHUSDT"})
        task = asyncio.create_task(executor._run())
        for _ in range(100):
            if len(calls) == 2:
                break
            await asyncio.sleep(0.001)
        executor._stopping = True
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert calls == ["BTCUSDT", "ETHUSDT"]
        assert executor._symbol_evaluation_errors == 1
        assert executor._scan_errors == 0
        assert executor._monitor_healthy is True

    asyncio.run(run())


def test_monitor_exception_recovery_restarts_feeder_and_reconciles_immediately():
    class RecoveryFeeder:
        def __init__(self):
            self.calls = 0
            self.symbol_sets = []

        async def next_book_update(self):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("simulated feeder failure")
            await asyncio.sleep(10)

        async def set_symbols(self, symbols):
            self.symbol_sets.append(list(symbols))

    async def run():
        executor = IndependentMomentumSurvivalExecutor(FakeClient())
        feeder = RecoveryFeeder()
        executor.feeder = feeder
        executor.positions = {
            "BTCUSDT": {"symbol": "BTCUSDT", "side": "BUY", "entry_price": 60000}
        }
        reconciliations = []

        async def reconcile(*, reason):
            reconciliations.append(reason)

        executor.reconcile_positions = reconcile
        task = asyncio.create_task(executor._run())
        for _ in range(100):
            if executor._monitor_recovery_count == 1:
                break
            await asyncio.sleep(0.001)
        executor._stopping = True
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert feeder.symbol_sets == [["BTCUSDT"]]
        assert reconciliations == ["MONITOR_EXCEPTION_RECOVERY"]
        assert executor._monitor_recovery_count == 1
        assert executor._last_recovery_duration_ms >= 0

    asyncio.run(run())


def test_environment_variable_cannot_grant_momentum_survival_execution(monkeypatch):
    from app import main

    monkeypatch.setenv("MOMENTUM_SURVIVAL_EXECUTION_ENABLED", "true")
    assert main._momentum_survival_execution_enabled() is False
    monkeypatch.setenv("MOMENTUM_SURVIVAL_EXECUTION_ENABLED", "false")
    assert main._momentum_survival_execution_enabled() is False
    monkeypatch.delenv("MOMENTUM_SURVIVAL_EXECUTION_ENABLED", raising=False)
    assert main._momentum_survival_execution_enabled() is False


def test_monitor_dispatches_other_symbols_while_one_symbol_is_slow():
    async def run():
        executor = IndependentMomentumSurvivalExecutor(FakeClient())
        executor.positions = {
            "BTCUSDT": {"symbol": "BTCUSDT", "side": "BUY", "entry_price": 60000},
            "ETHUSDT": {"symbol": "ETHUSDT", "side": "BUY", "entry_price": 3000},
        }
        started = []

        async def evaluate(symbol):
            started.append(symbol)
            if symbol == "BTCUSDT":
                await asyncio.sleep(0.05)

        executor._evaluate_symbol = evaluate
        executor._dispatch_symbol_evaluation("BTCUSDT")
        executor._dispatch_symbol_evaluation("ETHUSDT")
        await asyncio.sleep(0.01)
        assert started == ["BTCUSDT", "ETHUSDT"]
        await asyncio.gather(*list(executor._evaluation_tasks.values()))
        assert executor._evaluation_tasks == {}

    asyncio.run(run())


def test_reconciliation_updates_all_positions_with_one_market_subscription_sync():
    class MultiPositionClient:
        async def get_position_risk(self):
            return [
                {"symbol": "BTCUSDT", "positionAmt": "0.01", "entryPrice": "60000"},
                {"symbol": "ETHUSDT", "positionAmt": "-0.2", "entryPrice": "3000"},
            ]

    executor = IndependentMomentumSurvivalExecutor(MultiPositionClient())
    feeder = RecordingFeeder()
    executor.feeder = feeder

    asyncio.run(executor.reconcile_positions(reason="BATCH_TEST"))

    assert set(executor.positions) == {"BTCUSDT", "ETHUSDT"}
    assert feeder.symbol_sets == [["BTCUSDT", "ETHUSDT"]]


def test_executor_configure_endpoint_no_longer_rejects_enablement():
    from app.momentum_survival_executor import configure

    class AppState:
        class Executor:
            def configure(self, *, enabled):
                return {"enabled": enabled}

        executor = Executor()

    class App:
        state = AppState()

    import app.momentum_survival_executor as module
    original = module.app
    module.app = App()
    try:
        result = asyncio.run(configure({"enabled": True}))
        assert result["enabled"] is True
    finally:
        module.app = original



@pytest.mark.asyncio
async def test_unchecking_momentum_during_position_read_blocks_close():
    import asyncio

    entered = asyncio.Event()
    release = asyncio.Event()

    class DelayedBinance:
        def __init__(self):
            self.close_calls = []

        async def get_position_risk(self, *, symbol=None):
            entered.set()
            await release.wait()
            return [{"symbol": "BTCUSDT", "positionAmt": "1", "entryPrice": "100"}]

        async def close_position_market_order(self, **kwargs):
            self.close_calls.append(kwargs)
            return {"orderId": "should-not-submit"}

    client = DelayedBinance()
    executor = IndependentMomentumSurvivalExecutor(client)
    executor.configure(enabled=True)
    task = asyncio.create_task(executor._close(
        {"symbol": "BTCUSDT", "side": "BUY", "entry_price": 100},
        {"reason": "race-test"},
    ))
    await entered.wait()
    executor.configure(enabled=False)
    release.set()
    result = await task

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "EXECUTOR_DISABLED"
    assert client.close_calls == []
