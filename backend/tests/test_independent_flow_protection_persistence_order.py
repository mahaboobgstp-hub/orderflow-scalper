import pytest

from app.execution.independent_flow_engine import IndependentFlowExecutionEngine


@pytest.mark.asyncio
async def test_confirmed_flow_fill_is_handed_to_independent_executor_without_ledger_dependency():
    calls = []

    class Client:
        base_url = "https://demo-fapi.binance.com"

        async def get_account(self):
            return {"availableBalance": "1000"}

        async def get_leverage_bracket_for_notional(self, **kwargs):
            return {"max_leverage": 20}

        async def ensure_isolated_margin(self, *, symbol):
            calls.append("isolated")
            return {"symbol": symbol, "margin_type": "ISOLATED", "verified": True}

        async def set_leverage(self, **kwargs):
            calls.append("leverage")

        async def normalize_protective_trigger(self, **kwargs):
            return str(kwargs["stop_price"])

        def validate_protective_order_params(self, **kwargs):
            return kwargs

        async def place_pre_entry_protection_probe_order(self, **kwargs):
            calls.append("stage_sl" if kwargs["order_type"] == "STOP_MARKET" else "stage_tp")
            return {"orderId": "sl-pre" if kwargs["order_type"] == "STOP_MARKET" else "tp-pre",
                    "clientOrderId": kwargs["client_algo_id"]}

        async def place_stop_loss(self, **kwargs):
            calls.append("stage_sl")
            return {"algoId":"sl-pre"}

        async def place_take_profit(self, **kwargs):
            calls.append("stage_tp")
            return {"algoId":"tp-pre"}

        async def verify_protective_algo_order(self, **kwargs):
            calls.append("verify_"+kwargs["expected_type"])
            return {"orderId":"sl-pre" if kwargs["expected_type"]=="STOP_MARKET" else "tp-pre","status":"NEW","verified":True}

        async def get_position_risk(self, *, symbol):
            return [{"symbol": symbol, "positionAmt": "0.5"}]

        async def place_market_order(self, **kwargs):
            calls.append("entry")
            return {"orderId": "entry-1", "status": "FILLED",
                    "executedQty": "0.5", "avgPrice": "101.25"}

    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"quantity_step": 0.001, "min_quantity": 0.001,
                    "min_notional": 5, "price_tick": 0.01}

    class BracketExecutor:
        def __init__(self):
            self.fill = None

        async def register_preverified_pair(self, **kwargs):
            calls.append("pair_registered")
            self.pair = kwargs

        async def on_flow_fill(self, **kwargs):
            calls.append("independent_executor")
            self.fill = kwargs
            return {"status": "PROTECTED", "sl_verified": True,
                    "tp_verified": True, "sl_trigger": 101.0, "tp_trigger": 102.0}

        def status(self):
            return {"recent_results": []}

    executor = BracketExecutor()
    engine = IndependentFlowExecutionEngine(Client(), Filters(),
                                            percentage_bracket_executor=executor)
    engine.margin_usdt = 10
    engine.leverage = 5
    engine.symbol_state["BTCUSDT"] = {}

    await engine._submit_entry(
        "BTCUSDT", "BUY",
        {"best_ask": 100, "price": 100, "trade_flow_15s": {},
         "depth": {"10": {"imbalance_pct": 0}}, "spread_bps": 2},
        opportunity_id="BTCUSDT:BUY:fill-handoff-test",
    )

    assert calls.index("entry") < calls.index("independent_executor")
    assert executor.fill == {
        "symbol": "BTCUSDT", "side": "BUY", "average_fill_price": 101.25,
        "filled_quantity": 0.5, "trade_id": "entry-1",
        "pair_id": executor.pair["pair_id"],
    }
    assert engine.symbol_state["BTCUSDT"]["protection_status"] == "PROTECTED"
    assert engine.symbol_state["BTCUSDT"]["protective_stop_verified"] is True
    assert engine.symbol_state["BTCUSDT"]["take_profit_verified"] is True



def test_flow_has_no_pre_entry_bracket_intent_or_validation():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index("async def _submit_entry")
    end = source.index("async def _submit_and_verify_protective_pair", start)
    entry = source[start:end]
    assert "calculate_momentum_bracket(" not in entry
    assert "FLOW_PROTECTION_INTENT_RETAINED" not in entry
    assert "percentage_bracket_executor.on_flow_fill(" in entry
    assert 'if isinstance(five_decision, dict):' in entry


def test_five_equation_protection_intent_checkpoint_precedes_pair_submission():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    checkpoint_at = source.index("FLOW_PROTECTION_INTENT_CHECKPOINT")
    pair_submit_at = source.index("await self._submit_and_verify_protective_pair", checkpoint_at)

    assert "await self._persist_exit_state_best_effort(symbol, staged_state)" in source[
        checkpoint_at - 500:checkpoint_at + 500
    ]
    assert checkpoint_at < pair_submit_at

def test_recovery_resolves_uncertain_algo_submission_by_stable_client_id_before_retry():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index("async def _ensure_exchange_paired_protection")
    end = source.index("async def _manage_open_position", start)
    recovery = source[start:end]

    assert "await self.client.get_algo_order(" in recovery
    assert "client_algo_id=client_id" in recovery
    assert "Stable ID retained; no replacement ID was generated." in recovery
    assert "await self.client.place_stop_loss(" in recovery
    assert "await self.client.place_take_profit(" in recovery



@pytest.mark.asyncio
async def test_recovery_skips_all_protection_work_when_binance_position_is_flat():
    from types import SimpleNamespace

    calls = []

    class Client:
        async def get_position_risk(self, *, symbol):
            calls.append(("position", symbol))
            return [{"symbol": symbol, "positionAmt": "0"}]

    class OrderService:
        async def get_symbol_filters(self, symbol):
            calls.append(("filters", symbol))
            raise AssertionError("flat position must short-circuit before filter lookup")

    engine = IndependentFlowExecutionEngine(Client(), OrderService())
    state = SimpleNamespace(
        symbol="HOMEUSDT", side="SELL", entry_price=0.007196,
        samples=[], protective_trigger=0.007209, take_profit_trigger=0.007187,
        protective_order_id=None, pending_client_algo_id="flowxslHOMEUSDT123",
        take_profit_order_id=None, pending_take_profit_client_algo_id="flowxtpHOMEUSDT123",
        protection_status="PAIR_RECONCILIATION_REQUIRED", protection_error="stale",
    )

    await engine._ensure_exchange_paired_protection(state)

    assert calls == [("position", "HOMEUSDT")]
    assert state.protection_status == "POSITION_FLAT_NO_PROTECTION_REPAIR"
    assert state.protection_error is None


@pytest.mark.asyncio
async def test_recovery_fails_closed_when_binance_position_state_is_unavailable():
    from types import SimpleNamespace

    calls = []

    class Client:
        async def get_position_risk(self, *, symbol):
            calls.append(("position", symbol))
            raise RuntimeError("Binance position endpoint unavailable")

    class OrderService:
        async def get_symbol_filters(self, symbol):
            calls.append(("filters", symbol))
            raise AssertionError("must not continue after uncertain position state")

    engine = IndependentFlowExecutionEngine(Client(), OrderService())
    state = SimpleNamespace(
        symbol="HOMEUSDT", side="SELL", entry_price=0.007196,
        samples=[], protective_trigger=0.007209, take_profit_trigger=0.007187,
        protective_order_id=None, pending_client_algo_id="flowxslHOMEUSDT123",
        take_profit_order_id=None, pending_take_profit_client_algo_id="flowxtpHOMEUSDT123",
        protection_status="PAIR_RECONCILIATION_REQUIRED", protection_error="stale",
    )

    with pytest.raises(RuntimeError, match="position endpoint unavailable"):
        await engine._ensure_exchange_paired_protection(state)

    assert calls == [("position", "HOMEUSDT")]


def test_recovery_rechecks_position_immediately_before_replacement_submission():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index("async def _ensure_exchange_paired_protection")
    end = source.index("async def _manage_open_position", start)
    recovery = source[start:end]

    preflight = recovery.index("# Recheck immediately before the exchange POST.")
    validation = recovery.index("self.client.validate_protective_order_params(", preflight)
    submit = recovery.index("await self.client.place_stop_loss(", validation)
    assert preflight < validation < submit
    assert "POSITION_FLAT_NO_PROTECTION_REPAIR" in recovery
    assert "_FlowPositionFlatDuringProtectionRecovery" in recovery


@pytest.mark.asyncio
async def test_recovery_adopts_existing_binance_close_position_legs_with_legacy_client_ids():
    from types import SimpleNamespace

    calls = []

    class Client:
        async def get_position_risk(self, *, symbol):
            return [{"symbol": symbol, "positionAmt": "2"}]

        async def get_open_algo_orders(self, *, symbol):
            return [
                {"symbol": symbol, "side": "SELL", "type": "STOP_MARKET",
                 "closePosition": True, "orderId": "sl-existing",
                 "clientOrderId": "legacy-stop", "stopPrice": "99", "status": "NEW"},
                {"symbol": symbol, "side": "SELL", "type": "TAKE_PROFIT_MARKET",
                 "closePosition": True, "orderId": "tp-existing",
                 "clientOrderId": "legacy-target", "stopPrice": "102", "status": "NEW"},
            ]

        async def verify_protective_algo_order(self, **kwargs):
            calls.append(("verify", kwargs["expected_type"], kwargs["client_algo_id"]))
            return {"orderId": "sl-existing" if kwargs["expected_type"] == "STOP_MARKET" else "tp-existing",
                    "status": "NEW", "verified": True}

    class OrderService:
        async def get_symbol_filters(self, symbol):
            return {"price_tick": 0.01}

    class Persistence:
        async def save_independent_flow_exit_state(self, **kwargs):
            return True

    engine = IndependentFlowExecutionEngine(Client(), OrderService(), persistence=Persistence())
    engine.owned_positions["ABCUSDT"] = {"order_id": "entry-1"}
    state = SimpleNamespace(
        symbol="ABCUSDT", side="BUY", entry_price=100.0, quantity=2.0,
        samples=[], peak_price=100.0, trough_price=100.0, target_price=102.0, trailing_armed=False,
        pending_close_client_order_id=None, created_at_ms=0,
        slippage_bps_per_side=2.0, expected_funding_cost_usdt=0.0,
        protective_trigger=99.0, take_profit_trigger=102.0,
        protective_order_id=None, pending_client_algo_id="new-stop-id",
        take_profit_order_id=None, pending_take_profit_client_algo_id="new-target-id",
        protection_status="PAIR_RECONCILIATION_REQUIRED", protection_error="Binance -4130",
    )

    await engine._ensure_exchange_paired_protection(state)

    assert state.protection_status == "PROTECTED"
    assert state.protective_order_id == "sl-existing"
    assert state.take_profit_order_id == "tp-existing"
    assert len(calls) == 2
    assert all(item[0] == "verify" for item in calls)


def test_exchange_verified_pair_is_not_downgraded_by_persistence_failure():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index('state.protection_status = "PROTECTED"', source.index("async def _submit_and_verify_protective_pair"))
    end = source.index("async def _ensure_exchange_paired_protection", start)
    verified_block = source[start:end]

    assert "await self._persist_exit_state_best_effort(symbol, state)" in verified_block
    assert 'state.protection_status = "PAIR_RECONCILIATION_REQUIRED"' not in verified_block
    assert "durable_state=%s" in verified_block


def test_recovery_rotates_client_algo_id_only_after_terminal_exchange_status():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "app/execution/independent_flow_engine.py").read_text()
    start = source.index("async def _ensure_exchange_paired_protection")
    end = source.index("async def _manage_open_position", start)
    recovery = source[start:end]

    terminal = recovery.index('candidate_status in {"FINISHED", "CANCELED", "CANCELLED", "EXPIRED", "REJECTED"}')
    rotate = recovery.index("client_id = (", terminal)
    submit = recovery.index("await self.client.place_stop_loss(", rotate)
    assert terminal < rotate < submit
    assert 'candidate_status in {"TRIGGERING", "TRIGGERED"}' in recovery
    assert "waiting for position/exit reconciliation" in recovery


@pytest.mark.asyncio
async def test_binance_primary_recovery_rebuilds_flow_position_and_both_protective_legs():
    class Client:
        base_url = "https://demo-fapi.binance.com"

        async def get_position_risk(self):
            return [{
                "symbol": "HOMEUSDT", "positionAmt": "1200",
                "entryPrice": "0.0080", "markPrice": "0.0079",
                "updateTime": 1760000000000,
            }]

        async def get_open_algo_orders(self):
            return [
                {"symbol": "HOMEUSDT", "side": "SELL", "type": "STOP_MARKET",
                 "closePosition": True, "stopPrice": "0.0078",
                 "orderId": "sl-1", "clientOrderId": "flowxslHOME123", "status": "NEW"},
                {"symbol": "HOMEUSDT", "side": "SELL", "type": "TAKE_PROFIT_MARKET",
                 "closePosition": True, "stopPrice": "0.0085",
                 "orderId": "tp-1", "clientOrderId": "flowxtpHOME123", "status": "NEW"},
            ]

    engine = IndependentFlowExecutionEngine(Client(), object(), persistence=object())
    engine.watchlist = ["HOMEUSDT"]
    result = await engine.recover_primary_state_from_exchange()

    assert result["ready"] is True
    assert result["recovered_symbols"] == ["HOMEUSDT"]
    assert engine.owned_positions["HOMEUSDT"]["recovered_from_exchange"] is True
    state = engine.exit_states["HOMEUSDT"]
    assert state.protection_status == "PROTECTED_FROM_EXCHANGE"
    assert state.protective_order_id == "sl-1"
    assert state.take_profit_order_id == "tp-1"
    assert engine.open_positions["HOMEUSDT"]["quantity"] == 1200.0


@pytest.mark.asyncio
async def test_binance_primary_recovery_blocks_position_without_complete_protection_pair():
    class Client:
        base_url = "https://demo-fapi.binance.com"

        async def get_position_risk(self):
            return [{"symbol": "HOMEUSDT", "positionAmt": "-100", "entryPrice": "0.01"}]

        async def get_open_algo_orders(self):
            return [{
                "symbol": "HOMEUSDT", "side": "BUY", "type": "STOP_MARKET",
                "closePosition": True, "stopPrice": "0.011",
                "orderId": "sl-1", "clientOrderId": "flowxslHOME123", "status": "NEW",
            }]

    engine = IndependentFlowExecutionEngine(Client(), object(), persistence=object())
    engine.watchlist = ["HOMEUSDT"]
    with pytest.raises(Exception, match="Exchange recovery blocked"):
        await engine.recover_primary_state_from_exchange()
    assert engine.exchange_recovery_status["ready"] is False
    assert engine.exchange_recovery_status["blocked_positions"][0]["missing_or_ambiguous"] == ["TP"]


@pytest.mark.asyncio
async def test_flow_startup_has_no_hardcoded_or_supabase_trading_configuration(monkeypatch):
    class Persistence:
        async def load_independent_flow_config(self):
            raise AssertionError("Flow startup must not read Supabase config")

        async def save_independent_flow_config(self, **kwargs):
            raise AssertionError("Flow startup must not write Supabase config")

        async def load_independent_flow_active_positions(self):
            return []

        async def independent_flow_metrics_24h(self):
            return {"identified": 0, "taken": 0, "closed": 0, "active": 0, "window": "24h"}

    for key in ("FLOW_WATCHLIST", "FLOW_MARGIN_USDT", "FLOW_LEVERAGE"):
        monkeypatch.delenv(key, raising=False)
    engine = IndependentFlowExecutionEngine(object(), object(), persistence=Persistence())

    await engine.initialize_persistence()

    assert engine.watchlist == []
    assert engine.margin_usdt == 0
    assert engine.leverage == 0
    assert engine.config_source == "APP_SELECTION_REQUIRED"


@pytest.mark.asyncio
async def test_flow_startup_ignores_legacy_render_environment_trading_defaults(monkeypatch):
    class Persistence:
        async def load_independent_flow_active_positions(self):
            return []

        async def independent_flow_metrics_24h(self):
            return {"identified": 0, "taken": 0, "closed": 0, "active": 0, "window": "24h"}

    monkeypatch.setenv("FLOW_WATCHLIST", "BTCUSDT")
    monkeypatch.setenv("FLOW_MARGIN_USDT", "10")
    monkeypatch.setenv("FLOW_LEVERAGE", "5")
    engine = IndependentFlowExecutionEngine(object(), object(), persistence=Persistence())

    await engine.initialize_persistence()

    assert engine.watchlist == []
    assert engine.margin_usdt == 0
    assert engine.leverage == 0


@pytest.mark.asyncio
async def test_flow_watchlist_configuration_never_calls_supabase_even_when_legacy_persist_flag_is_true():
    class ForbiddenPersistence:
        async def save_independent_flow_config(self, **kwargs):
            raise AssertionError("Flow watchlist configuration must not write Supabase")

    engine = IndependentFlowExecutionEngine(object(), object(), persistence=ForbiddenPersistence())

    async def no_network_monitor_start(symbol, monitor):
        return None

    engine._start_monitor = no_network_monitor_start
    result = await engine.configure_watchlist(["BTCUSDT"], persist=True)

    assert engine.watchlist == ["BTCUSDT"]
    assert result["watchlist"] == ["BTCUSDT"]


@pytest.mark.asyncio
async def test_exchange_recovery_accepts_unprotected_flow_position_only_when_operator_disabled_sl_tp():
    class Client:
        base_url = "https://demo-fapi.binance.com"

        async def get_position_risk(self):
            return [{
                "symbol": "HOMEUSDT", "positionAmt": "1200",
                "entryPrice": "0.0080", "markPrice": "0.0079",
                "updateTime": 1760000000000,
            }]

        async def get_open_algo_orders(self):
            return []

    engine = IndependentFlowExecutionEngine(Client(), object())
    engine.percentage_bracket_executor.configure(enabled=False)
    engine.watchlist = ["HOMEUSDT"]

    result = await engine.recover_primary_state_from_exchange()

    assert result["ready"] is True
    assert result["recovered_symbols"] == ["HOMEUSDT"]
    assert result["blocked_positions"] == []
    assert engine.exit_states["HOMEUSDT"].protection_status == "DISABLED_BY_OPERATOR"
    assert engine.owned_positions["HOMEUSDT"]["protection_mode"] == "OPERATOR_DISABLED"


@pytest.mark.asyncio
async def test_late_private_stream_fill_reuses_exact_pre_staged_entry_pair():
    calls = []

    class Client:
        async def get_position_risk(self, *, symbol):
            return [{"symbol": symbol, "positionAmt": "0.5", "entryPrice": "101.25"}]

    class BracketExecutor:
        enabled = True
        async def on_flow_fill(self, **kwargs):
            calls.append(kwargs)
            return {"status": "PROTECTED", "sl_verified": True, "tp_verified": True}

    engine = IndependentFlowExecutionEngine(Client(), object(),
                                            percentage_bracket_executor=BracketExecutor())
    engine.symbol_state["BTCUSDT"] = {"strategy_id": "INDEPENDENT_FLOW"}

    await engine._on_private_order_event({
        "e": "ORDER_TRADE_UPDATE",
        "o": {"s": "BTCUSDT", "c": "flowv1-entry-attempt-123", "i": 98765,
              "S": "BUY", "X": "FILLED", "x": "TRADE",
              "z": "0.5", "ap": "101.25"},
    })

    assert len(calls) == 1
    assert calls[0]["pair_id"] == "flowv1-entry-attempt-123"
    assert calls[0]["trade_id"] == "98765"
    assert engine.symbol_state["BTCUSDT"]["protection_status"] == "PROTECTED"


@pytest.mark.asyncio
async def test_triggered_stop_cancels_and_verifies_only_its_recorded_take_profit_sibling():
    from app.execution.independent_percentage_bracket_executor import IndependentPercentageBracketExecutor

    class Client:
        def __init__(self):
            self.cancelled = []
        async def cancel_algo_order(self, *, symbol, client_algo_id):
            self.cancelled.append((symbol, client_algo_id))
            return {"status": "CANCELED"}
        async def get_open_algo_orders(self, *, symbol):
            return []

    client = Client()
    executor = IndependentPercentageBracketExecutor(client)
    executor._results["entry-1"] = {
        "symbol": "BTCUSDT", "sl_client_algo_id": "flowxsl-entry1",
        "tp_client_algo_id": "flowxtp-entry1", "status": "PROTECTED",
    }

    result = await executor.on_algo_event(
        symbol="BTCUSDT", client_algo_id="flowxsl-entry1", status="TRIGGERED",
    )

    assert client.cancelled == [("BTCUSDT", "flowxtp-entry1")]
    assert result["sibling_cancel_verified"] is True
    assert result["triggered_protection_leg"] == "SL"
    assert result["status"] == "EXIT_RECONCILIATION_REQUIRED"


@pytest.mark.asyncio
async def test_triggered_protection_keeps_symbol_locked_when_sibling_remains_open():
    from app.execution.independent_percentage_bracket_executor import IndependentPercentageBracketExecutor

    class Client:
        async def cancel_algo_order(self, *, symbol, client_algo_id):
            return {"status": "CANCEL_REQUESTED"}
        async def get_open_algo_orders(self, *, symbol):
            return [{"clientAlgoId": "flowxtp-entry1", "symbol": symbol}]

    executor = IndependentPercentageBracketExecutor(Client())
    executor._results["entry-1"] = {
        "symbol": "BTCUSDT", "sl_client_algo_id": "flowxsl-entry1",
        "tp_client_algo_id": "flowxtp-entry1", "status": "PROTECTED",
    }

    result = await executor.on_algo_event(
        symbol="BTCUSDT", client_algo_id="flowxsl-entry1", status="FINISHED",
    )

    assert result["sibling_cancel_verified"] is False
    assert result["status"] == "EXIT_RECONCILIATION_REQUIRED"
    assert "remains open" in result["error"]


@pytest.mark.asyncio
async def test_recovered_protection_event_cancels_exact_sibling_after_executor_restart():
    from app.execution.independent_percentage_bracket_executor import IndependentPercentageBracketExecutor

    class Client:
        def __init__(self):
            self.cancelled = []
        async def cancel_algo_order(self, *, symbol, algo_id=None, client_algo_id=None):
            self.cancelled.append((symbol, str(algo_id), client_algo_id))
        async def get_open_algo_orders(self, *, symbol):
            return []

    client = Client()
    executor = IndependentPercentageBracketExecutor(client)
    # No in-memory _results: simulate a fresh backend process.
    result = await executor.on_algo_event(
        symbol="ETHUSDT", client_algo_id="flowxslETHUSDT123",
        status="TRIGGERED", sibling_algo_id="998877",
        triggered_leg_hint="SL",
    )
    assert client.cancelled == [("ETHUSDT", "998877", None)]
    assert result["sibling_cancel_verified"] is True
    assert result["recovered_after_restart"] is True


@pytest.mark.asyncio
async def test_recovered_protection_sibling_still_open_keeps_exit_unresolved():
    from app.execution.independent_percentage_bracket_executor import IndependentPercentageBracketExecutor

    class Client:
        async def cancel_algo_order(self, *, symbol, algo_id=None, client_algo_id=None):
            return {"status": "CANCEL_REQUESTED"}
        async def get_open_algo_orders(self, *, symbol):
            return [{"algoId": 998877, "symbol": symbol}]

    executor = IndependentPercentageBracketExecutor(Client())
    result = await executor.on_algo_event(
        symbol="ETHUSDT", client_algo_id="flowxslETHUSDT123",
        status="FINISHED", sibling_algo_id="998877",
        triggered_leg_hint="SL",
    )
    assert result["sibling_cancel_verified"] is False
    assert result["recovered_after_restart"] is True
    assert result["status"] == "EXIT_RECONCILIATION_REQUIRED"
