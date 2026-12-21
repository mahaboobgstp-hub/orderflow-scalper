import pytest

from app.database.in_memory_strategy_store import InMemoryStrategyStore


@pytest.mark.asyncio
async def test_store_atomically_persists_fill_and_event_and_returns_defensive_copy():
    store = InMemoryStrategyStore()
    await store.persist_independent_flow_fill(
        order_id="o-1", event_id="e-1", symbol="BTCUSDT", side="BUY",
        quantity=0.01, entry_price=100000, metadata={"source": "test"},
    )
    rows = await store.load_independent_flow_active_positions()
    assert len(rows) == 1
    assert rows[0]["order_id"] == "o-1"
    rows[0]["metadata"]["source"] = "mutated"
    assert (await store.load_independent_flow_active_positions())[0]["metadata"]["source"] == "test"
    outcomes = await store.independent_flow_opportunity_outcomes(
        "2000-01-01T00:00:00+00:00", "2999-01-01T00:00:00+00:00"
    )
    assert outcomes == []


@pytest.mark.asyncio
async def test_store_exit_state_and_close_are_atomic_and_idempotent():
    store = InMemoryStrategyStore()
    await store.save_independent_flow_position(
        order_id="o-2", symbol="ETHUSDT", side="SELL", quantity=1,
        entry_price=3000,
    )
    assert await store.save_independent_flow_exit_state(
        order_id="o-2", exit_state={"peak_price": 2990}
    )
    assert await store.close_independent_flow_position(
        order_id="o-2", reason="TEST_EXIT", exit_metadata={"exit_price": 2980}
    )
    assert not await store.close_independent_flow_position(order_id="o-2")
    assert await store.load_independent_flow_active_positions() == []


@pytest.mark.asyncio
async def test_store_config_round_trip_and_clear_are_volatile():
    store = InMemoryStrategyStore()
    await store.save_independent_flow_config(
        watchlist=["BTCUSDT", "ETHUSDT"], margin_usdt=10, leverage=5
    )
    config = await store.load_independent_flow_config()
    assert config["watchlist"] == ["BTCUSDT", "ETHUSDT"]
    assert config["leverage"] == 5
    await store.clear()
    assert await store.load_independent_flow_config() is None
    assert await store.load_independent_flow_active_positions() == []
