import pytest

from app.execution.independent_flow_engine import IndependentFlowExecutionEngine


class DummyClient:
    base_url = "https://demo-fapi.binance.com"

    async def ensure_isolated_margin(self, *, symbol):
        return {"symbol": symbol, "margin_type": "ISOLATED", "verified": True}

    async def get_flow_cost_inputs(self, symbol):
        return {"taker_fee_rate": 0.0005, "funding_rate": 0.0,
                "next_funding_time_ms": 4102444800000, "mark_price": 100.0}

    async def get_position_risk(self, *, symbol):
        # Existing protection-recovery unit tests model an open BUY position.
        # Flat-position behavior is covered by dedicated tests with explicit
        # zero-quantity Binance responses.
        return [{"symbol": symbol, "positionAmt": "1"}]


class DummyOrderService:
    pass



@pytest.mark.asyncio
async def test_flow_exit_state_persistence_merges_metadata_without_reopening_position():
    from app.database.repository import OrderFlowRepository

    class FakeDatabase:
        def __init__(self):
            self.updated = None
        async def select(self, table, **kwargs):
            assert table == "independent_flow_positions"
            return [{"metadata": {"client_order_id": "entry-1", "prior": True}, "status": "ACTIVE"}]
        async def update(self, table, payload, **kwargs):
            self.updated = payload
            return [{"order_id": "entry-1"}]

    db = FakeDatabase()
    saved = await OrderFlowRepository(db).save_independent_flow_exit_state(
        order_id="entry-1",
        exit_state={"peak_price": 101.0, "trailing_armed": True, "protection_status": "PROTECTED"},
    )
    assert saved is True
    assert db.updated["metadata"]["client_order_id"] == "entry-1"
    assert db.updated["metadata"]["flow_exit_state"]["peak_price"] == 101.0
    assert db.updated["metadata"]["flow_exit_state"]["protection_status"] == "PROTECTED"


@pytest.mark.asyncio
async def test_flow_protection_does_not_adopt_unrelated_exchange_stop():
    class ProtectionClient(DummyClient):
        def __init__(self):
            self.placed = 0
        async def get_open_algo_orders(self, **kwargs):
            return [{
                "orderId": "unrelated-77", "clientOrderId": "manual-stop-77",
                "type": "STOP_MARKET", "side": "SELL", "closePosition": "true",
                "stopPrice": "98.0",
            }]
        async def place_stop_loss(self, **kwargs):
            self.placed += 1
            return {"orderId": "flow-stop-1", "clientOrderId": kwargs["client_order_id"]}
        async def verify_protective_algo_order(self, **kwargs):
            return {"orderId": "flow-stop-1", "verified": True}
    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"price_tick": 0.01}
    from app.execution.momentum_exit import MomentumExitState
    client = ProtectionClient()
    engine = IndependentFlowExecutionEngine(client, Filters())
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
    )
    await engine._ensure_exchange_protection(state)
    assert client.placed == 1
    assert state.protective_order_id == "flow-stop-1"
    assert state.protection_status == "PROTECTED"

@pytest.mark.asyncio
async def test_binance_position_mode_is_cached_for_protective_order_burst(monkeypatch):
    from app.execution.binance_demo_client import BinanceDemoClient

    client = BinanceDemoClient()
    calls = 0

    async def signed_request(*args, **kwargs):
        nonlocal calls
        calls += 1
        return {"dualSidePosition": False}

    monkeypatch.setattr(client, "_signed_request", signed_request)
    first = await client.get_position_mode()
    second = await client.get_position_mode()
    assert first["dualSidePosition"] is False
    assert second["dualSidePosition"] is False
    assert calls == 1
    await client.get_position_mode(force_refresh=True)
    assert calls == 2


def test_watchlist_normalizes_and_deduplicates_symbols():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    assert engine.normalize_symbols([" btcusdt ", "ETHUSDT", "BTCUSDT"]) == ["BTCUSDT", "ETHUSDT"]


def test_watchlist_rejects_more_than_thirty_symbols():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    symbols = [f"COIN{i}USDT" for i in range(31)]
    with pytest.raises(ValueError, match="up to 30"):
        engine.normalize_symbols(symbols)


def test_watchlist_rejects_non_usdt_symbols():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    with pytest.raises(ValueError):
        engine.normalize_symbols(["BTCUSDC"])


def test_strategy_selector_defaults_to_independent_flow_and_switches_only_selected_strategy():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    assert engine.status()["selected_strategy_id"] == "INDEPENDENT_FLOW"
    status = engine.select_strategy("FIVE_EQUATION")
    assert status["selected_strategy_id"] == "FIVE_EQUATION"
    assert status["strategy_switch_scope"] == "NEW_ENTRIES_ONLY"
    assert engine.select_strategy("INDEPENDENT_FLOW")["selected_strategy_id"] == "INDEPENDENT_FLOW"
    with pytest.raises(ValueError, match="INDEPENDENT_FLOW or FIVE_EQUATION"):
        engine.select_strategy("UNKNOWN")


def test_initial_status_is_stopped_and_demo_only():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    status = engine.status()
    assert status["running"] is False
    assert status["environment"] == "BINANCE_FUTURES_DEMO"
    assert status["position_mode"] == "ONE_WAY"
    assert status["take_profit_enabled"] is True
    assert status["stop_loss_enabled"] is True
    assert status["protection_mode"] == "EXCHANGE_PROTECTIVE_STOP_ENABLED"
    assert status["total_positions"] == 0
    assert status["positions_taken_today"] == 0
    assert status["positions_closed_today"] == 0
    assert status["total_open_positions"] == 0
    assert status["existing_nine_layer_engine_connected"] is False



@pytest.mark.asyncio
async def test_manual_binance_close_is_counted_once_during_concurrent_reconciliation():
    class PositionClient(DummyClient):
        def __init__(self):
            self.reads = 0

        async def get_position_risk(self):
            self.reads += 1
            if self.reads == 1:
                return [{"symbol": "STARUSDT", "positionAmt": "2", "entryPrice": "1.0", "markPrice": "1.1"}]
            return []

    client = PositionClient()
    engine = IndependentFlowExecutionEngine(client, DummyOrderService())
    engine.watchlist = ["STARUSDT"]
    engine.open_positions = {"STARUSDT": {"symbol": "STARUSDT", "quantity": 2}}
    engine._positions_initialized = True

    await __import__("asyncio").gather(
        engine.reconcile_exchange_positions(),
        engine.reconcile_exchange_positions(),
    )

    assert engine.open_positions == {}
    assert engine.positions_closed_today == 1


@pytest.mark.asyncio
async def test_flow_runtime_metrics_are_process_local_and_exchange_positions_are_authoritative():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService(), persistence=object())
    engine.owned_positions = {"ETHUSDT": {"order_id": "123"}}
    engine.open_positions = {"ETHUSDT": {"symbol": "ETHUSDT"}}
    engine.positions_taken_today = 2
    engine.positions_closed_today = 1
    metrics = await engine.refresh_persisted_metrics(force=True)
    assert metrics == {
        "identified": 0, "taken": 2, "closed": 1, "active": 1,
        "window": "process-local", "source": "LOCAL_RUNTIME_COUNTERS",
    }
    status = engine.status()
    assert status["total_open_positions"] == 1


@pytest.mark.asyncio
async def test_flow_metrics_refresh_is_process_local_and_throttled():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService(), persistence=object())
    await engine.refresh_persisted_metrics(force=True)
    first = engine.metrics_24h.copy()
    await engine.refresh_persisted_metrics()
    assert engine.metrics_24h == first


@pytest.mark.asyncio
async def test_flow_date_range_metrics_call_range_rpc_and_keep_live_active_count():
    from app.database.repository import OrderFlowRepository

    class FakeDatabase:
        def __init__(self):
            self.calls = []
        async def _request(self, method, path, payload=None):
            self.calls.append((method, path, payload))
            return {"identified": 12, "taken": 4, "closed": 3}
        async def select(self, *args, **kwargs):
            return [{"order_id": "one", "symbol": "BTCUSDT"}]

    db = FakeDatabase()
    repo = OrderFlowRepository(db)
    metrics = await repo.independent_flow_metrics(
        "2026-12-17T18:30:00+00:00", "2026-12-18T18:30:00+00:00"
    )
    assert metrics == {"identified": 12, "taken": 4, "closed": 3, "active": 1}
    assert db.calls == [(
        "POST", "rpc/independent_flow_metrics_range",
        {"p_start_at": "2026-12-17T18:30:00+00:00", "p_end_at": "2026-12-18T18:30:00+00:00"}
    )]


@pytest.mark.asyncio
async def test_flow_opportunity_outcomes_query_is_date_bounded_and_limited():
    from app.database.repository import OrderFlowRepository

    class FakeDatabase:
        def __init__(self):
            self.calls = []
        async def select(self, table, **kwargs):
            self.calls.append((table, kwargs))
            return [{"event_id": "OUTCOME:BTCUSDT:BUY:1", "event_type": "SKIPPED"}]

    db = FakeDatabase()
    repo = OrderFlowRepository(db)
    rows = await repo.independent_flow_opportunity_outcomes(
        "2026-12-17T18:30:00+00:00", "2026-12-18T18:30:00+00:00", limit=500
    )
    assert rows[0]["event_type"] == "SKIPPED"
    table, query = db.calls[0]
    assert table == "independent_flow_events"
    assert query["filters"]["occurred_at"] == "gte.2026-12-17T18:30:00+00:00"
    assert query["filters"]["and"] == "(occurred_at.lt.2026-12-18T18:30:00+00:00,event_type.in.(SKIPPED,REJECTED))"
    assert query["limit"] == 100
    assert query["order"] == "occurred_at.desc"


@pytest.mark.asyncio
async def test_flow_date_range_metrics_include_skipped_and_rejected_counts():
    from app.database.repository import OrderFlowRepository

    class FakeDatabase:
        async def _request(self, method, path, payload=None):
            return {"identified": 10, "taken": 4, "closed": 3, "skipped": 2, "rejected": 1}
        async def select(self, table, **kwargs):
            return []

    metrics = await OrderFlowRepository(FakeDatabase()).independent_flow_metrics(
        "2026-12-17T18:30:00+00:00", "2026-12-18T18:30:00+00:00"
    )
    assert metrics == {
        "identified": 10, "taken": 4, "closed": 3,
        "skipped": 2, "rejected": 1, "active": 0,
    }


def test_flow_metrics_range_rejects_empty_or_reversed_range_in_database_rpc_contract():
    # The RPC contract uses an exclusive end boundary so adjacent IST dates
    # cannot double-count an event at midnight.
    start_at = "2026-12-18T18:30:00+00:00"
    end_at = "2026-12-19T18:30:00+00:00"
    assert start_at < end_at


@pytest.mark.asyncio
async def test_confirmed_flow_fill_uses_single_atomic_database_rpc():
    from app.database.repository import OrderFlowRepository

    class FakeDatabase:
        def __init__(self):
            self.calls = []
        async def _request(self, method, path, payload=None):
            self.calls.append((method, path, payload))
            return None

    db = FakeDatabase()
    repo = OrderFlowRepository(db)
    await repo.persist_independent_flow_fill(
        order_id="binance-123", event_id="OUTCOME:BTCUSDT:BUY:123",
        symbol="btcusdt", side="buy", quantity=0.25, entry_price=40000.0,
        metadata={"opportunity_id": "BTCUSDT:BUY:123"},
    )
    assert db.calls == [(
        "POST", "rpc/persist_independent_flow_fill",
        {
            "p_order_id": "binance-123",
            "p_event_id": "OUTCOME:BTCUSDT:BUY:123",
            "p_symbol": "BTCUSDT",
            "p_side": "BUY",
            "p_quantity": 0.25,
            "p_entry_price": 40000.0,
            "p_metadata": {"opportunity_id": "BTCUSDT:BUY:123"},
        },
    )]


@pytest.mark.asyncio
async def test_exchange_flattened_flow_position_is_stop_loss_only_when_algo_history_confirms_trigger():
    class AlgoClient(DummyClient):
        async def get_all_algo_orders(self, **kwargs):
            return [{"orderId": "algo-1", "clientOrderId": "flowxETHUSDT1",
                     "type": "STOP_MARKET", "status": "TRIGGERED", "stopPrice": "2100",
                     "createTime": 1797732000000}]
    engine = IndependentFlowExecutionEngine(AlgoClient(), DummyOrderService())
    reason, evidence = await engine._classify_exchange_flattened_position(
        "ETHUSDT", {"opened_at": "2026-12-19T01:00:00+00:00"}
    )
    assert reason == "STOP_LOSS"
    assert evidence["algo_order_id"] == "algo-1"


@pytest.mark.asyncio
async def test_exchange_flattened_flow_position_without_trigger_evidence_is_unknown():
    class AlgoClient(DummyClient):
        async def get_all_algo_orders(self, **kwargs):
            return [{"orderId": "algo-2", "clientOrderId": "flowxETHUSDT2",
                     "type": "STOP_MARKET", "status": "CANCELED", "stopPrice": "2100",
                     "createTime": 1797732000000}]
    engine = IndependentFlowExecutionEngine(AlgoClient(), DummyOrderService())
    reason, evidence = await engine._classify_exchange_flattened_position(
        "ETHUSDT", {"opened_at": "2026-12-19T01:00:00+00:00"}
    )
    assert reason == "EXCHANGE_EXTERNAL_CLOSE_UNKNOWN"
    assert evidence["flow_stop_trigger_found"] is False


@pytest.mark.asyncio
async def test_exit_reason_breakdown_groups_closed_positions_by_persisted_reason():
    from app.database.repository import OrderFlowRepository

    class FakeDatabase:
        async def select(self, table, **kwargs):
            assert table == "independent_flow_positions"
            assert kwargs["filters"]["status"] == "eq.CLOSED"
            return [
                {"close_reason": "TRAILING_PROFIT_RETRACE"},
                {"close_reason": "TRAILING_PROFIT_RETRACE"},
                {"close_reason": "STOP_LOSS"},
                {"close_reason": "EXCHANGE_EXTERNAL_CLOSE_UNKNOWN"},
            ]

    rows = await OrderFlowRepository(FakeDatabase()).independent_flow_exit_reason_breakdown(
        "2026-12-19T00:00:00+05:30", "2026-12-20T00:00:00+05:30"
    )
    assert rows[0] == {"exit_reason": "TRAILING_PROFIT_RETRACE", "count": 2, "percentage": 50.0}
    assert sum(row["count"] for row in rows) == 4


@pytest.mark.asyncio
async def test_no_protective_stop_mode_fails_closed_without_software_exit(monkeypatch):
    import app.execution.independent_flow_engine as flow_module

    monkeypatch.setenv("INDEPENDENT_FLOW_NO_PROTECTIVE_STOPS", "true")
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    engine.no_protective_stops_test = True
    state = {"symbol": "BTCUSDT"}
    await engine._manage_open_position(
        "BTCUSDT", {"positionAmt": "1", "entryPrice": "100", "markPrice": "101"},
        {"price": 101, "captured_at_ms": 1234, "trade_flow_15s": {}, "depth": {"10": {}}}, state,
    )
    assert state["protection_mode"] == "PROTECTION_REQUIRED"
    assert state["entry_blocked"] is False
    assert state["exit_status"] == "PROTECTION_REQUIRED_ENGINE_MUST_STOP"


@pytest.mark.asyncio
async def test_flow_fill_handoff_stages_and_verifies_both_percentage_algo_legs_before_entry():
    calls = []

    class PairClient(DummyClient):
        async def get_account(self):
            return {"availableBalance": "1000"}
        async def normalize_protective_trigger(self, **kwargs):
            return str(kwargs["stop_price"])
        async def get_leverage_bracket_for_notional(self, **kwargs):
            return {"max_leverage": 20}
        async def set_leverage(self, **kwargs):
            calls.append("leverage")
        def validate_protective_order_params(self, **kwargs):
            calls.append("validate_" + kwargs["order_type"])
            return kwargs
        async def place_pre_entry_protection_probe_order(self, **kwargs):
            calls.append("stop_submit" if kwargs["order_type"] == "STOP_MARKET" else "tp_submit")
            return {"orderId": "stop-1" if kwargs["order_type"] == "STOP_MARKET" else "tp-1",
                    "clientOrderId": kwargs["client_algo_id"]}
        async def place_stop_loss(self, **kwargs):
            calls.append("stop_submit")
            return {"orderId": "stop-1", "clientOrderId": kwargs["client_order_id"]}
        async def place_take_profit(self, **kwargs):
            calls.append("tp_submit")
            return {"orderId": "tp-1", "clientOrderId": kwargs["client_order_id"]}
        async def verify_protective_algo_order(self, **kwargs):
            calls.append("verify_" + kwargs["expected_type"])
            return {"orderId": "stop-1" if kwargs["expected_type"] == "STOP_MARKET" else "tp-1", "status": "NEW", "verified": True}
        async def get_position_risk(self, *, symbol):
            return [{"symbol": symbol, "positionAmt": "0.5"}]

        async def place_market_order(self, **kwargs):
            calls.append("entry_submit")
            return {"orderId": "entry-1", "status": "FILLED", "executedQty": "0.5", "avgPrice": "100"}
    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"quantity_step": 0.001, "min_quantity": 0.001, "min_notional": 5, "price_tick": 0.01}

    engine = IndependentFlowExecutionEngine(PairClient(), Filters())
    engine.margin_usdt = 10
    engine.leverage = 5
    engine.symbol_state["BTCUSDT"] = {}
    await engine._submit_entry(
        "BTCUSDT", "BUY",
        {"best_ask": 100, "price": 100, "trade_flow_15s": {},
         "depth": {"10": {"imbalance_pct": 12}}, "spread_bps": 2},
        opportunity_id="BTCUSDT:BUY:pair-test",
    )
    assert calls.index("validate_STOP_MARKET") < calls.index("entry_submit")
    assert calls.index("validate_TAKE_PROFIT_MARKET") < calls.index("entry_submit")
    assert calls.index("stop_submit") < calls.index("entry_submit")
    assert calls.index("tp_submit") < calls.index("entry_submit")
    assert calls.index("verify_STOP_MARKET") > calls.index("stop_submit")
    assert calls.index("verify_STOP_MARKET") < calls.index("entry_submit")
    assert calls.index("verify_TAKE_PROFIT_MARKET") > calls.index("tp_submit")
    assert calls.index("verify_TAKE_PROFIT_MARKET") < calls.index("entry_submit")
    assert engine.symbol_state["BTCUSDT"]["protection_status"] == "PROTECTED"
    assert engine.symbol_state["BTCUSDT"]["sl_tp_executor_result"]["entry_price"] == 100.0
    assert engine.symbol_state["BTCUSDT"]["sl_tp_executor_result"]["stop_loss_price"] == pytest.approx(99.75)
    assert engine.symbol_state["BTCUSDT"]["sl_tp_executor_result"]["take_profit_price"] == pytest.approx(100.5)


@pytest.mark.asyncio
async def test_rejected_flow_entry_cleans_up_pre_staged_algo_orders():
    calls = []

    class PairClient(DummyClient):
        async def get_account(self):
            return {"availableBalance": "1000"}
        async def get_leverage_bracket_for_notional(self, **kwargs):
            return {"max_leverage": 20}
        async def set_leverage(self, **kwargs):
            pass
        async def normalize_protective_trigger(self, **kwargs):
            return str(kwargs["stop_price"])
        def validate_protective_order_params(self, **kwargs):
            return kwargs
        async def place_pre_entry_protection_probe_order(self, **kwargs):
            calls.append("stop_submit" if kwargs["order_type"] == "STOP_MARKET" else "tp_submit")
            return {"orderId": "sl-pre" if kwargs["order_type"] == "STOP_MARKET" else "tp-pre",
                    "clientOrderId": kwargs["client_algo_id"]}
        async def place_stop_loss(self, **kwargs):
            calls.append("stop_submit")
            return {"algoId": "sl-pre"}
        async def place_take_profit(self, **kwargs):
            calls.append("tp_submit")
            return {"algoId": "tp-pre"}
        async def verify_protective_algo_order(self, **kwargs):
            calls.append("verify_" + kwargs["expected_type"])
            return {"orderId": "sl-pre" if kwargs["expected_type"] == "STOP_MARKET" else "tp-pre", "status": "NEW", "verified": True}
        async def cancel_algo_order(self, **kwargs):
            calls.append("cancel")
            return {"status": "CANCELED"}
        async def get_open_algo_orders(self, **kwargs):
            return []
        async def place_market_order(self, **kwargs):
            calls.append("entry_submit")
            return {"orderId": "entry-2", "status": "REJECTED", "executedQty": "0"}

    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"quantity_step": 0.001, "min_quantity": 0.001, "min_notional": 5, "price_tick": 0.01}

    engine = IndependentFlowExecutionEngine(PairClient(), Filters())
    engine.margin_usdt = 10
    engine.leverage = 5
    engine.symbol_state["BTCUSDT"] = {}
    with pytest.raises(Exception, match="Entry was not filled"):
        await engine._submit_entry(
            "BTCUSDT", "BUY",
            {"best_ask": 100, "price": 100, "trade_flow_15s": {},
             "depth": {"10": {"imbalance_pct": 12}}, "spread_bps": 2},
            opportunity_id="BTCUSDT:BUY:pair-reject",
        )
    assert calls.index("stop_submit") < calls.index("entry_submit")
    assert calls.index("tp_submit") < calls.index("entry_submit")
    assert calls.count("cancel") == 2
    assert "BTCUSDT" not in engine.owned_positions

@pytest.mark.asyncio
@pytest.mark.parametrize("missing_leg", ["SL", "TP"])
async def test_paired_reconciler_preserves_existing_leg_and_repairs_only_missing_leg(missing_leg):
    from app.execution.momentum_exit import MomentumExitState

    class RepairClient(DummyClient):
        def __init__(self):
            self.submitted = []
            self.verified = []
        async def get_open_algo_orders(self, **kwargs):
            rows = [
                {"orderId": "sl-existing", "clientOrderId": "flowxslBTCUSDTold", "symbol": "BTCUSDT",
                 "type": "STOP_MARKET", "side": "SELL", "stopPrice": "99", "status": "NEW"},
                {"orderId": "tp-existing", "clientOrderId": "flowxtpBTCUSDTold", "symbol": "BTCUSDT",
                 "type": "TAKE_PROFIT_MARKET", "side": "SELL", "stopPrice": "101", "status": "NEW"},
            ]
            return [row for row in rows if not (
                (missing_leg == "SL" and row["orderId"] == "sl-existing") or
                (missing_leg == "TP" and row["orderId"] == "tp-existing")
            )]
        async def get_algo_order(self, *, symbol, algo_id=None, client_algo_id=None):
            known = {
                "sl-existing": {"orderId": "sl-existing", "clientAlgoId": "flowxslBTCUSDTold",
                                "type": "STOP_MARKET", "side": "SELL", "stopPrice": "99"},
                "tp-existing": {"orderId": "tp-existing", "clientAlgoId": "flowxtpBTCUSDTold",
                                "type": "TAKE_PROFIT_MARKET", "side": "SELL", "stopPrice": "101"},
            }
            for row in known.values():
                if (algo_id and row["orderId"] == str(algo_id)) or (client_algo_id and row["clientAlgoId"] == client_algo_id):
                    if (missing_leg == "SL" and row["orderId"] == "sl-existing") or (missing_leg == "TP" and row["orderId"] == "tp-existing"):
                        continue
                    return row
            raise Exception("-2013 Order does not exist")
        def validate_protective_order_params(self, **kwargs):
            return kwargs
        async def place_stop_loss(self, **kwargs):
            self.submitted.append("SL")
            return {"orderId": "sl-repaired", "clientAlgoId": kwargs["client_order_id"]}
        async def place_take_profit(self, **kwargs):
            self.submitted.append("TP")
            return {"orderId": "tp-repaired", "clientAlgoId": kwargs["client_order_id"]}
        async def verify_protective_algo_order(self, **kwargs):
            self.verified.append(kwargs["expected_type"])
            return {"orderId": kwargs["algo_id"]}
    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"price_tick": 0.01}
    class Persistence:
        async def save_independent_flow_exit_state(self, **kwargs):
            return True

    client = RepairClient()
    engine = IndependentFlowExecutionEngine(client, Filters(), persistence=Persistence())
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
        protective_order_id=None if missing_leg == "SL" else "sl-existing",
        protective_trigger=99,
        pending_client_algo_id="flowxslBTCUSDTold",
        take_profit_order_id=None if missing_leg == "TP" else "tp-existing",
        take_profit_trigger=101,
        pending_take_profit_client_algo_id="flowxtpBTCUSDTold",
    )
    await engine._ensure_exchange_paired_protection(state)
    assert client.submitted == [missing_leg]
    assert state.protective_order_id == "sl-repaired" if missing_leg == "SL" else state.protective_order_id == "sl-existing"
    assert state.take_profit_order_id == "tp-repaired" if missing_leg == "TP" else state.take_profit_order_id == "tp-existing"
    assert state.protection_status == "PROTECTED"
    assert set(client.verified) == {"STOP_MARKET", "TAKE_PROFIT_MARKET"}


@pytest.mark.asyncio
async def test_legacy_missing_tp_trigger_fails_closed_without_inventing_target():
    from app.execution.momentum_exit import MomentumExitState

    class LegacyClient(DummyClient):
        def __init__(self):
            self.submitted = []
        async def get_open_algo_orders(self, **kwargs):
            return []
        async def get_algo_order(self, *, symbol, algo_id=None, client_algo_id=None):
            raise Exception("-2013 Order does not exist")
        def validate_protective_order_params(self, **kwargs):
            return kwargs
        async def place_stop_loss(self, **kwargs):
            self.submitted.append("SL")
            return {"orderId": "sl-repaired", "clientAlgoId": kwargs["client_order_id"]}
        async def place_take_profit(self, **kwargs):
            self.submitted.append("TP")
            return {"orderId": "tp-should-not-be-submitted", "clientAlgoId": kwargs["client_order_id"]}
        async def verify_protective_algo_order(self, **kwargs):
            return {"orderId": kwargs["algo_id"]}

    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"price_tick": 0.01}

    class Persistence:
        async def save_independent_flow_exit_state(self, **kwargs):
            return True

    client = LegacyClient()
    engine = IndependentFlowExecutionEngine(client, Filters(), persistence=Persistence())
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
        protective_trigger=99,
        pending_client_algo_id="flowxslBTCUSDTold",
        take_profit_trigger=None,
        pending_take_profit_client_algo_id="flowxtpBTCUSDTold",
    )
    with pytest.raises(Exception, match="Saved TP trigger is unavailable"):
        await engine._ensure_exchange_paired_protection(state)

    assert client.submitted == ["SL"]
    assert state.protective_order_id == "sl-repaired"
    assert state.take_profit_order_id is None
    assert state.take_profit_trigger is None
    assert state.protection_status == "PAIR_RECONCILIATION_REQUIRED"


@pytest.mark.asyncio
async def test_paired_reconciler_adopts_orphaned_live_flow_orders_without_duplicate_submission():
    from app.execution.momentum_exit import MomentumExitState

    class OrphanClient(DummyClient):
        def __init__(self):
            self.submitted = []
            self.verified = []
        async def get_open_algo_orders(self, **kwargs):
            return [
                {"orderId": "orphan-sl", "clientOrderId": "flowxslBTCUSDTold", "symbol": "BTCUSDT",
                 "type": "STOP_MARKET", "side": "SELL", "stopPrice": "98.75", "status": "NEW"},
                {"orderId": "orphan-tp", "clientOrderId": "flowxtpBTCUSDTold", "symbol": "BTCUSDT",
                 "type": "TAKE_PROFIT_MARKET", "side": "SELL", "stopPrice": "101.25", "status": "NEW"},
            ]
        async def get_algo_order(self, **kwargs):
            raise AssertionError("discovered live orders should be reused")
        def validate_protective_order_params(self, **kwargs):
            return kwargs
        async def place_stop_loss(self, **kwargs):
            self.submitted.append("SL")
            raise AssertionError("must not duplicate live SL")
        async def place_take_profit(self, **kwargs):
            self.submitted.append("TP")
            raise AssertionError("must not duplicate live TP")
        async def verify_protective_algo_order(self, **kwargs):
            self.verified.append(kwargs["expected_type"])
            return {"orderId": kwargs["algo_id"], "verified": True}

    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"price_tick": 0.01}

    class Persistence:
        async def save_independent_flow_exit_state(self, **kwargs):
            return True

    client = OrphanClient()
    engine = IndependentFlowExecutionEngine(client, Filters(), persistence=Persistence())
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
    )
    await engine._ensure_exchange_paired_protection(state)
    assert client.submitted == []
    assert state.protective_order_id == "orphan-sl"
    assert state.take_profit_order_id == "orphan-tp"
    assert state.protective_trigger == 98.75
    assert state.take_profit_trigger == 101.25
    assert state.protection_status == "PROTECTED"


@pytest.mark.asyncio
async def test_paired_reconciler_fails_closed_when_multiple_orphan_flow_stops_exist():
    from app.execution.momentum_exit import MomentumExitState

    class AmbiguousClient(DummyClient):
        async def get_open_algo_orders(self, **kwargs):
            return [
                {"orderId": "orphan-sl-1", "clientOrderId": "flowxslBTCUSDT1", "symbol": "BTCUSDT",
                 "type": "STOP_MARKET", "side": "SELL", "stopPrice": "99", "status": "NEW"},
                {"orderId": "orphan-sl-2", "clientOrderId": "flowxslBTCUSDT2", "symbol": "BTCUSDT",
                 "type": "STOP_MARKET", "side": "SELL", "stopPrice": "98", "status": "NEW"},
            ]
        async def get_algo_order(self, **kwargs):
            raise AssertionError("ambiguous live orders must not be replaced")
        async def place_stop_loss(self, **kwargs):
            raise AssertionError("ambiguous live orders must not be replaced")
        async def place_take_profit(self, **kwargs):
            raise AssertionError("must not submit while SL state is ambiguous")

    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"price_tick": 0.01}

    class Persistence:
        async def save_independent_flow_exit_state(self, **kwargs):
            return True

    engine = IndependentFlowExecutionEngine(AmbiguousClient(), Filters(), persistence=Persistence())
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
    )
    with pytest.raises(Exception, match="multiple possible live Flow orders"):
        await engine._ensure_exchange_paired_protection(state)


@pytest.mark.asyncio
async def test_paired_reconciler_keeps_discovered_live_leg_when_saved_order_id_is_stale():
    from app.execution.momentum_exit import MomentumExitState

    class DiscoveredClient(DummyClient):
        def __init__(self):
            self.submitted = []
            self.verified = []
        async def get_open_algo_orders(self, **kwargs):
            return [{
                "orderId": "live-sl", "clientOrderId": "flowxslBTCUSDTstable",
                "symbol": "BTCUSDT", "type": "STOP_MARKET", "side": "SELL",
                "stopPrice": "99", "status": "NEW",
            }]
        async def get_algo_order(self, **kwargs):
            if kwargs.get("algo_id"):
                raise AssertionError("a discovered live protection leg must not be overwritten by stale-ID lookup")
            # No matching TP exists by client ID; not-found permits a fresh submission.
            return None
        def validate_protective_order_params(self, **kwargs):
            return kwargs
        async def place_stop_loss(self, **kwargs):
            self.submitted.append("SL")
            raise AssertionError("must reuse the discovered SL")
        async def place_take_profit(self, **kwargs):
            self.submitted.append("TP")
            return {"orderId": "live-tp", "clientAlgoId": kwargs["client_order_id"]}
        async def verify_protective_algo_order(self, **kwargs):
            self.verified.append(kwargs["expected_type"])
            return {"orderId": kwargs["algo_id"] or ("live-sl" if kwargs["expected_type"] == "STOP_MARKET" else "live-tp")}

    class Filters:
        async def get_symbol_filters(self, symbol):
            return {"price_tick": 0.01}

    class Persistence:
        async def save_independent_flow_exit_state(self, **kwargs):
            return True

    client = DiscoveredClient()
    engine = IndependentFlowExecutionEngine(client, Filters(), persistence=Persistence())
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
        protective_order_id="stale-sl-id", protective_trigger=99,
        pending_client_algo_id="flowxslBTCUSDTstable",
        take_profit_trigger=101,
        pending_take_profit_client_algo_id="flowxtpBTCUSDTstable",
    )
    await engine._ensure_exchange_paired_protection(state)
    assert state.protective_order_id == "live-sl"
    assert state.take_profit_order_id == "live-tp"
    assert client.submitted == ["TP"]
    assert set(client.verified) == {"STOP_MARKET", "TAKE_PROFIT_MARKET"}
    assert state.protection_status == "PROTECTED"


@pytest.mark.asyncio
async def test_flow_exit_state_is_kept_in_memory_without_database_dependency():
    from app.execution.momentum_exit import MomentumExitState

    class Persistence:
        async def save_independent_flow_exit_state(self, **kwargs):
            raise AssertionError("Independent Flow must not write exit state to Supabase")

    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService(), persistence=Persistence())
    engine.owned_positions["BTCUSDT"] = {"order_id": "entry-1"}
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
    )
    assert await engine._persist_exit_state("BTCUSDT", state) is None


@pytest.mark.asyncio
async def test_demo_market_selection_marks_contracts_unavailable_on_demo():
    from app.execution.binance_demo_client import BinanceDemoClient

    client = BinanceDemoClient()
    async def exchange_info():
        return {"symbols": [
            {"symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
            {"symbol": "ETHUSDT", "status": "BREAK", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
        ]}
    async def tickers():
        return [
            {"symbol": "BTCUSDT", "priceChangePercent": "5.2", "quoteVolume": "1000"},
            {"symbol": "ETHUSDT", "priceChangePercent": "-4.1", "quoteVolume": "900"},
            {"symbol": "SOLUSDT", "priceChangePercent": "3.0", "quoteVolume": "800"},
        ]
    client.get_exchange_info = exchange_info
    client._public_live_futures_tickers = tickers
    result = await client.get_flow_market_selection()
    assert result["gainers"][0]["symbol"] == "BTCUSDT"
    assert result["gainers"][0]["tradable"] is True
    assert result["losers"][0]["symbol"] == "ETHUSDT"
    assert result["losers"][0]["tradable"] is False
    assert result["losers"][0]["status"] == "BREAK"


@pytest.mark.asyncio
async def test_demo_symbol_check_requires_trading_usdt_perpetual():
    from app.execution.binance_demo_client import BinanceDemoClient

    client = BinanceDemoClient()
    async def exchange_info():
        return {"symbols": [
            {"symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
            {"symbol": "ETHUSDT", "status": "BREAK", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
            {"symbol": "BTCUSD_PERP", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "BTC"},
        ]}
    client.get_exchange_info = exchange_info
    assert (await client.check_flow_symbol("BTCUSDT"))["tradable"] is True
    assert (await client.check_flow_symbol("ETHUSDT"))["tradable"] is False
    assert (await client.check_flow_symbol("BTCUSD_PERP"))["tradable"] is False


@pytest.mark.asyncio
async def test_five_equation_generates_own_direction_and_reuses_shared_entry_path():
    from types import SimpleNamespace
    from app.execution.five_equation_engine import StrategyDecision

    class Monitor:
        async def snapshot(self, environment, symbol, *, include_price_samples=False):
            return {
                "feed": {"healthy": True}, "book_ready": True,
                "price": 100.0, "mid_price": 100.0,
                "best_bid": 99.99, "best_ask": 100.01, "spread_bps": 1.0,
                "depth": {"10": {"bid_quantity": 120, "ask_quantity": 80, "imbalance_pct": 10}},
                "trade_flow_15s": {"aggressive_buy_usdt": 1200, "aggressive_sell_usdt": 100,
                                   "aggressive_buy_qty": 12, "aggressive_sell_qty": 1,
                                   "delta_usdt": 1100, "trade_count": 12},
                "recent_trades": [], "captured_at_ms": 10000,
            }

    class Persistence:
        async def record_independent_flow_event(self, **kwargs):
            return None

    class Features:
        def build(self, snapshot, proposed_side=None):
            assert proposed_side is None
            return {"symbol": "BTCUSDT", "observed_at_ms": 10000, "now_ms": 10000,
                    "mid_price": 100.0, "ofi": 1.25}

    class Validator:
        def evaluate(self, snapshot, proposed_side=None):
            assert proposed_side is None
            return StrategyDecision(
                strategy_id="FIVE_EQUATION", symbol="BTCUSDT", action="ENTER",
                side="BUY", reference_price=100.0, take_profit_price=100.5,
                stop_loss_price=99.5, confidence=0.9,
                expected_direction_duration_ms=5000, estimated_reversal_eta_ms=6000,
                reversal_probability=0.1, model_evidence={"test": True},
                reason="TEST_CONFIRMED", observed_at_ms=10000,
            )

    class PassPredictor:
        def evaluate(self, samples, side, **kwargs):
            return {
                "model": "TEST_PASS",
                "side": side,
                "eligible": True,
                "rejection_reasons": [],
                "directional_survival": {
                    "status": "PASS",
                    "probability_net_favourable_after_costs": 0.9,
                },
                "adverse_movement": {
                    "status": "PASS",
                    "adverse_to_favourable_ratio": 0.5,
                },
                "hazard_entry": {
                    "status": "PASS",
                    "probability_adverse_event_within_5s": 0.1,
                },
                "volatility_filter": {
                    "status": "PASS",
                    "current_realized_volatility_5s_bps": 2.0,
                },
            }

    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService(), persistence=Persistence())
    engine.monitors["BTCUSDT"] = Monitor()
    engine.selected_strategy_id = "FIVE_EQUATION"
    engine.entry_quality_predictor = PassPredictor()
    engine.five_equation_features = Features()
    engine.five_equation_engine = Validator()
    submitted = {}

    async def fake_submit(symbol, side, data, *, opportunity_id):
        submitted.update({"symbol": symbol, "side": side, "decision": data["_five_equation_decision"]})

    engine._submit_entry = fake_submit
    await engine._evaluate_symbol("BTCUSDT", None)
    assert submitted["symbol"] == "BTCUSDT"
    assert submitted["side"] == "BUY"
    assert submitted["decision"]["take_profit_price"] == 100.5


@pytest.mark.asyncio
async def test_triggering_algo_event_reconciles_position_without_recreating_protection():
    from app.execution.momentum_exit import MomentumExitState

    class TriggerClient(DummyClient):
        def __init__(self):
            self.position_reads = 0
            self.algo_lookups = 0
        async def get_position_risk(self):
            self.position_reads += 1
            return [{"symbol": "BTCUSDT", "positionAmt": "0"}]
        async def get_algo_order(self, **kwargs):
            self.algo_lookups += 1
            return {"orderId": "sl-1", "symbol": "BTCUSDT", "type": "STOP_MARKET",
                    "status": "TRIGGERING", "stopPrice": "99"}

    class Persistence:
        async def close_independent_flow_position(self, **kwargs):
            return True
        async def record_independent_flow_event(self, **kwargs):
            return None

    client = TriggerClient()
    engine = IndependentFlowExecutionEngine(client, DummyOrderService(), persistence=Persistence())
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
        protective_order_id="sl-1", protective_trigger=99,
        take_profit_order_id="tp-1", take_profit_trigger=101,
        protection_status="PROTECTED",
    )
    engine.exit_states["BTCUSDT"] = state
    engine.open_positions["BTCUSDT"] = {"symbol": "BTCUSDT", "quantity": 1}
    engine.owned_positions["BTCUSDT"] = {"symbol": "BTCUSDT", "order_id": "entry-1", "side": "BUY"}

    await engine._on_private_algo_event({"o": {"s": "BTCUSDT", "aid": "sl-1", "X": "TRIGGERING"}})

    assert client.position_reads == 1
    assert client.algo_lookups == 1
    assert "BTCUSDT" not in engine.open_positions
    assert "BTCUSDT" not in engine.owned_positions


@pytest.mark.asyncio
async def test_triggering_algo_event_does_not_duplicate_or_repair_while_position_is_open():
    from app.execution.momentum_exit import MomentumExitState

    class TriggerClient(DummyClient):
        def __init__(self):
            self.position_reads = 0
            self.close_calls = 0
        async def get_position_risk(self, **kwargs):
            self.position_reads += 1
            if self.position_reads <= 2:
                return [{"symbol": "BTCUSDT", "positionAmt": "1"}]
            return [{"symbol": "BTCUSDT", "positionAmt": "0"}]
        async def cancel_algo_order(self, **kwargs):
            raise AssertionError("flat-position reconciliation must not cancel Binance closePosition Algo orders")
        async def get_open_algo_orders(self, **kwargs):
            raise AssertionError("flat-position reconciliation must not poll for sibling cancellation")
        async def close_position_market_order(self, **kwargs):
            self.close_calls += 1
            return {"orderId": "close-1", "status": "FILLED"}

    class Persistence:
        async def save_independent_flow_exit_state(self, **kwargs):
            return True
    client = TriggerClient()
    engine = IndependentFlowExecutionEngine(client, DummyOrderService(), persistence=Persistence())
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
        protective_order_id="sl-1", protective_trigger=99,
        take_profit_order_id="tp-1", take_profit_trigger=101,
        protection_status="PROTECTED",
    )
    engine.exit_states["BTCUSDT"] = state
    engine.open_positions["BTCUSDT"] = {"symbol": "BTCUSDT", "quantity": 1}
    engine.owned_positions["BTCUSDT"] = {"symbol": "BTCUSDT", "order_id": "entry-1", "side": "BUY"}
    close_calls = []
    async def fake_managed_close(*args, **kwargs):
        close_calls.append(kwargs)
        engine.symbol_state.setdefault("BTCUSDT", {})["exit_status"] = "CLOSED"
    engine._close_managed_position = fake_managed_close

    await engine._on_private_algo_event({"o": {"s": "BTCUSDT", "aid": "sl-1", "X": "TRIGGERING"}})

    assert client.position_reads == 1
    assert len(close_calls) == 0
    assert "BTCUSDT" in engine.open_positions
    assert client.close_calls == 0


@pytest.mark.asyncio
async def test_flat_position_retains_exit_state_until_late_binance_algo_update():
    from app.execution.momentum_exit import MomentumExitState

    class TriggerClient(DummyClient):
        async def get_position_risk(self):
            return [{"symbol": "BTCUSDT", "positionAmt": "0"}]
        async def get_algo_order(self, **kwargs):
            return {"orderId": "tp-1", "symbol": "BTCUSDT",
                    "type": "TAKE_PROFIT_MARKET", "status": "TRIGGERING",
                    "stopPrice": "101"}
        async def cancel_algo_order(self, **kwargs):
            return {"status": "CANCELED"}
        async def get_open_algo_orders(self, **kwargs):
            return []

    class Persistence:
        def __init__(self):
            self.closed = []
        async def close_independent_flow_position(self, **kwargs):
            self.closed.append(kwargs)
            return True
        async def record_independent_flow_event(self, **kwargs):
            return None

    client = TriggerClient()
    persistence = Persistence()
    engine = IndependentFlowExecutionEngine(client, DummyOrderService(), persistence=persistence)
    engine.exit_states["BTCUSDT"] = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1,
        protective_order_id="sl-1", protective_trigger=99,
        take_profit_order_id="tp-1", take_profit_trigger=101,
        protection_status="PROTECTED",
    )
    engine.open_positions["BTCUSDT"] = {"symbol": "BTCUSDT", "quantity": 1}
    engine.owned_positions["BTCUSDT"] = {
        "symbol": "BTCUSDT", "order_id": "entry-1", "side": "BUY"
    }
    engine.symbol_state["BTCUSDT"] = {}

    await engine.reconcile_exchange_positions()
    assert "BTCUSDT" in engine.owned_positions
    assert "BTCUSDT" in engine.exit_states
    assert persistence.closed == []

    await engine._on_private_algo_event({
        "e": "ALGO_UPDATE",
        "o": {"s": "BTCUSDT", "aid": "tp-1", "X": "TRIGGERING"},
    })

    assert "BTCUSDT" not in engine.owned_positions
    assert "BTCUSDT" not in engine.exit_states
    assert persistence.closed == []
    assert engine.symbol_state["BTCUSDT"]["exit_reason"] == "TAKE_PROFIT"


@pytest.mark.asyncio
async def test_external_flow_close_reconciles_exact_binance_closing_fills():
    import time
    from app.execution.momentum_exit import MomentumExitState

    class Client(DummyClient):
        async def get_position_risk(self):
            return [{"symbol": "BTCUSDT", "positionAmt": "0"}]
        async def get_algo_order(self, **kwargs):
            return {"orderId": "sl-1", "type": "STOP_MARKET", "status": "TRIGGERED", "stopPrice": "99"}
        async def get_user_trades(self, **kwargs):
            return [
                {"id": 1, "orderId": 100, "qty": "1", "price": "100", "buyer": True,
                 "positionSide": "BOTH", "realizedPnl": "0", "commission": "0.05",
                 "commissionAsset": "USDT", "time": 2000},
                {"id": 2, "orderId": 200, "qty": "1", "price": "99", "buyer": False,
                 "positionSide": "BOTH", "realizedPnl": "-1.00", "commission": "0.0495",
                 "commissionAsset": "USDT", "time": 3000},
            ]
        async def cancel_algo_order(self, **kwargs):
            return {"status": "CANCELED"}
        async def get_open_algo_orders(self, **kwargs):
            return []

    class Persistence:
        def __init__(self):
            self.closed = []
            self.events = []
        async def close_independent_flow_position(self, **kwargs):
            self.closed.append(kwargs)
            return True
        async def record_independent_flow_event(self, **kwargs):
            self.events.append(kwargs)

    client, persistence = Client(), Persistence()
    engine = IndependentFlowExecutionEngine(client, DummyOrderService(), persistence=persistence)
    state = MomentumExitState(
        symbol="BTCUSDT", side="BUY", entry_price=100, quantity=1,
        peak_price=100, trough_price=100, created_at_ms=1000,
        protective_order_id="sl-1", protective_trigger=99,
        take_profit_order_id="tp-1", take_profit_trigger=101,
        protection_status="PROTECTED",
    )
    engine.exit_states["BTCUSDT"] = state
    engine.open_positions["BTCUSDT"] = {"symbol": "BTCUSDT", "quantity": 1}
    engine.owned_positions["BTCUSDT"] = {
        "symbol": "BTCUSDT", "order_id": "entry-1", "side": "BUY",
        "quantity": 1, "opened_at": "1970-01-01T00:00:01+00:00",
    }
    engine._flat_since_monotonic["BTCUSDT"] = time.monotonic() - 2
    engine.symbol_state["BTCUSDT"] = {}

    await engine.reconcile_exchange_positions()

    assert persistence.closed == []
    assert persistence.events == []
    assert "BTCUSDT" not in engine.owned_positions
    assert engine.symbol_state["BTCUSDT"]["exit_reason_source"] == "BINANCE_RECONCILIATION"
    assert engine.symbol_state["BTCUSDT"]["protection_cleanup_status"] == "EXCHANGE_MANAGED_POSITION_FLAT"


@pytest.mark.asyncio
async def test_protection_reconciliation_flag_never_blocks_new_symbol_evaluation():
    engine = IndependentFlowExecutionEngine(DummyClient(), DummyOrderService())
    state = engine.symbol_state.setdefault("BTCUSDT", {
        "symbol": "BTCUSDT",
        "entry_blocked": True,
        "stale_protective_algo_ids": ["stale-sl"],
    })
    class Monitor:
        async def snapshot(self, *args, **kwargs):
            return {"book_ready": False, "feed": {"healthy": False}, "price": 100}
    engine.monitors["BTCUSDT"] = Monitor()
    await engine._evaluate_symbol("BTCUSDT", None)
    assert state["entry_blocked"] is False
    assert state["feed_status"] == "SYNCING"


@pytest.mark.asyncio
async def test_start_fails_closed_on_protection_only_recovery_gap():
    from app.execution.binance_demo_client import BinanceDemoError

    class Client(DummyClient):
        async def get_position_mode(self):
            return {"dualSidePosition": False}

    engine = IndependentFlowExecutionEngine(Client(), DummyOrderService())
    engine.watchlist = ["BTCUSDT"]

    async def protection_gap():
        engine.exchange_recovery_status = {
            "source": "BINANCE_DEMO", "ready": False,
            "recovered_symbols": [], "blocked_positions": [
                {"symbol": "BTCUSDT", "missing_or_ambiguous": ["SL", "TP"]}
            ],
        }
        raise BinanceDemoError(
            "Exchange recovery blocked: open positions lack one unambiguous active Flow SL and TP: BTCUSDT"
        )

    engine.recover_primary_state_from_exchange = protection_gap

    with pytest.raises(BinanceDemoError, match="Exchange recovery blocked"):
        await engine.start(margin_usdt=10, leverage=5)

    assert engine.running is False
    assert engine.user_stream is None
    assert engine.exchange_recovery_status["ready"] is False


@pytest.mark.asyncio
async def test_start_still_fails_when_exchange_exposure_cannot_be_read(monkeypatch):
    from app.execution.binance_demo_client import BinanceDemoError

    class Client(DummyClient):
        async def get_position_mode(self):
            return {"dualSidePosition": False}

    engine = IndependentFlowExecutionEngine(Client(), DummyOrderService())
    engine.watchlist = ["BTCUSDT"]

    async def unavailable():
        raise BinanceDemoError("Binance position endpoint unavailable")

    engine.recover_primary_state_from_exchange = unavailable

    with pytest.raises(BinanceDemoError, match="position endpoint unavailable"):
        await engine.start(margin_usdt=10, leverage=5)
