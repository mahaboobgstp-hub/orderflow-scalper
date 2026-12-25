import pytest

from app.database.in_memory_strategy_store import InMemoryStrategyStore


@pytest.mark.asyncio
async def test_memory_store_atomically_records_fill_and_event():
    store = InMemoryStrategyStore()
    await store.persist_independent_flow_fill(
        order_id="demo-1", event_id="fill-1", symbol="btcusdt",
        side="buy", quantity=0.01, entry_price=100000,
        metadata={"strategy_id": "FIVE_EQUATION"},
    )
    rows = await store.load_independent_flow_active_positions()
    assert len(rows) == 1
    assert rows[0]["symbol"] == "BTCUSDT"
    assert rows[0]["metadata"]["strategy_id"] == "FIVE_EQUATION"
    metrics = await store.independent_flow_metrics_24h()
    assert metrics["taken"] == 1
    assert metrics["active"] == 1


@pytest.mark.asyncio
async def test_memory_store_merges_exit_state_and_closes_once():
    store = InMemoryStrategyStore()
    await store.persist_independent_flow_fill(
        order_id="demo-2", event_id="fill-2", symbol="ETHUSDT",
        side="SELL", quantity=0.1, entry_price=3000,
        metadata={"entry_tag": "kept"},
    )
    assert await store.save_independent_flow_exit_state(
        order_id="demo-2", exit_state={"protection_status": "PROTECTED"}
    )
    assert await store.close_independent_flow_position(
        order_id="demo-2", reason="TAKE_PROFIT",
        exit_metadata={"exit_price": 2990},
    )
    assert not await store.close_independent_flow_position(order_id="demo-2")
    assert await store.load_independent_flow_active_positions() == []
    row = store._positions["demo-2"]
    assert row["metadata"]["entry_tag"] == "kept"
    assert row["metadata"]["flow_exit_state"]["protection_status"] == "PROTECTED"
    assert row["metadata"]["exit_price"] == 2990


@pytest.mark.asyncio
async def test_memory_store_returns_defensive_copies():
    store = InMemoryStrategyStore()
    await store.save_independent_flow_config(
        watchlist=["BTCUSDT"], margin_usdt=10, leverage=5
    )
    config = await store.load_independent_flow_config()
    config["watchlist"].append("ETHUSDT")
    assert (await store.load_independent_flow_config())["watchlist"] == ["BTCUSDT"]


@pytest.mark.asyncio
async def test_memory_store_marks_itself_volatile_and_clears_process_state():
    store = InMemoryStrategyStore()
    await store.save_independent_flow_config(
        watchlist=["BTCUSDT"], margin_usdt=10, leverage=5
    )
    assert store.volatile is True
    await store.clear()
    assert await store.load_independent_flow_config() is None
    assert await store.load_independent_flow_active_positions() == []


@pytest.mark.asyncio
async def test_resilient_repository_switches_to_memory_on_supabase_outage():
    from app.database.repository import ResilientIndependentFlowRepository

    class BrokenDatabase:
        connected = True
        last_error = None

    class BrokenRepository:
        db = BrokenDatabase()

        async def load_independent_flow_config(self):
            self.db.connected = False
            raise RuntimeError("Supabase 503")

    adapter = ResilientIndependentFlowRepository(BrokenRepository())
    config = await adapter.load_independent_flow_config()
    assert config is None
    assert adapter.persistence_status == "VOLATILE_MEMORY"
    await adapter.save_independent_flow_config(
        watchlist=["BTCUSDT"], margin_usdt=10, leverage=5
    )
    assert (await adapter.load_independent_flow_config())["watchlist"] == ["BTCUSDT"]


@pytest.mark.asyncio
async def test_resilient_repository_keeps_flow_metrics_available_in_memory():
    from app.database.repository import ResilientIndependentFlowRepository

    class BrokenDatabase:
        connected = True
        last_error = None

    class BrokenRepository:
        db = BrokenDatabase()

        async def independent_flow_metrics_24h(self):
            self.db.connected = False
            raise RuntimeError("Supabase 503")

    adapter = ResilientIndependentFlowRepository(BrokenRepository())
    metrics = await adapter.independent_flow_metrics_24h()
    assert metrics["identified"] == 0
    assert metrics["storage"] == "VOLATILE_PROCESS_MEMORY"
    assert adapter.persistence_status == "VOLATILE_MEMORY"


@pytest.mark.asyncio
async def test_flow_scorecard_rows_include_opened_and_closed_records_in_window():
    from datetime import datetime, timedelta, timezone
    from app.database.in_memory_strategy_store import InMemoryStrategyStore

    store = InMemoryStrategyStore()
    now = datetime.now(timezone.utc)
    start = (now - timedelta(hours=1)).isoformat()
    end = (now + timedelta(seconds=1)).isoformat()
    await store.persist_independent_flow_fill(
        order_id="score-open", event_id="event-open", symbol="BTCUSDT",
        side="BUY", quantity=0.01, entry_price=100000,
        metadata={"entry_client_order_id": "entry-open"},
    )
    await store.persist_independent_flow_fill(
        order_id="score-closed", event_id="event-closed", symbol="ETHUSDT",
        side="SELL", quantity=0.1, entry_price=3000,
        metadata={"entry_client_order_id": "entry-closed"},
    )
    await store.close_independent_flow_position(
        order_id="score-closed", reason="TAKE_PROFIT",
        exit_metadata={
            "exit_price": 2950,
            "actual_exit_realized_pnl_usdt": 5.0,
            "actual_exit_commission_usdt": 0.15,
        },
    )

    rows = await store.independent_flow_scorecard_rows(start, end)
    assert [row["order_id"] for row in rows["opened"]] == ["score-closed", "score-open"] or {
        row["order_id"] for row in rows["opened"]
    } == {"score-open", "score-closed"}
    assert len(rows["closed"]) == 1
    assert rows["closed"][0]["metadata"]["actual_exit_realized_pnl_usdt"] == 5.0
    assert rows["closed"][0]["metadata"]["actual_exit_commission_usdt"] == 0.15
