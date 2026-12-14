import pytest

from app.database.repository import OrderFlowRepository


class FakeDatabase:
    def __init__(self):
        self.inserted = []
        self.updated = []
        self.selected = []

    async def insert(self, table, payload, **kwargs):
        self.inserted.append((table, payload, kwargs))
        return None

    async def update(self, table, payload, *, filters, **kwargs):
        self.updated.append((table, payload, filters, kwargs))
        return [{"id": filters.get("id", "sample-1")} ] if kwargs.get("returning") else None

    async def select(self, table, **kwargs):
        self.selected.append((table, kwargs))
        return [{
            "id": "sample-1", "symbol": "SOLUSDT", "observed_at_ms": 1000,
            "feature_vector": {"price_move_pct": 0.1}, "labels": {},
            "label_status": "COMPLETE",
        }]


@pytest.mark.asyncio
async def test_save_momentum_sample_persists_origin_without_order_side_effects():
    db = FakeDatabase()
    repo = OrderFlowRepository(db)
    ok = await repo.save_momentum_survival_sample({
        "id": "sample-1", "symbol": "solusdt", "side": "BUY",
        "observed_at_ms": 1000, "origin_price": 100,
        "feature_vector": {"price_move_pct": 0.1},
        "decision_snapshot": {"score": 80}, "market_evidence": {"scan_id": "batch-1"},
    })
    assert ok is True
    assert db.inserted[0][0] == "momentum_survival_samples"
    assert db.inserted[0][1]["symbol"] == "SOLUSDT"
    assert db.inserted[0][1]["label_status"] == "PENDING"


@pytest.mark.asyncio
async def test_complete_momentum_sample_is_idempotently_scoped_to_pending_row():
    db = FakeDatabase()
    repo = OrderFlowRepository(db)
    ok = await repo.complete_momentum_survival_sample({
        "id": "sample-1", "label_status": "COMPLETE",
        "labels": {"5": {"up_survived": True}}, "labelled_at_ms": 61000,
    })
    assert ok is True
    table, payload, filters, _ = db.updated[0]
    assert table == "momentum_survival_samples"
    assert filters == {"id": "eq.sample-1", "label_status": "eq.PENDING"}
    assert payload["label_status"] == "COMPLETE"
    assert payload["labelled_at_ms"] == 61000


@pytest.mark.asyncio
async def test_load_momentum_samples_is_limited_to_completed_same_symbol_rows():
    db = FakeDatabase()
    repo = OrderFlowRepository(db)
    rows = await repo.load_momentum_survival_samples("solusdt", limit=900)
    assert len(rows) == 1
    table, args = db.selected[0]
    assert table == "momentum_survival_samples"
    assert args["filters"] == {"symbol": "eq.SOLUSDT", "label_status": "eq.COMPLETE"}
    assert args["limit"] == 500


@pytest.mark.asyncio
async def test_history_load_failure_is_not_reported_as_empty_history():
    class FailingDatabase(FakeDatabase):
        async def select(self, table, **kwargs):
            raise RuntimeError("database unavailable")

    repo = OrderFlowRepository(FailingDatabase())
    assert await repo.load_momentum_survival_samples("SOLUSDT") is None


@pytest.mark.asyncio
async def test_stage4_outcome_is_saved_without_touching_order_records():
    db = FakeDatabase()
    repo = OrderFlowRepository(db)
    ok = await repo.update_momentum_survival_stage4_outcome(
        "sample-1", "REJECTED", {"reason": "candidate expired"},
    )
    assert ok is True
    table, payload, filters, _ = db.updated[0]
    assert table == "momentum_survival_samples"
    assert filters == {"id": "eq.sample-1"}
    assert payload["stage4_status"] == "REJECTED"
    assert payload["stage4_outcome"]["reason"] == "candidate expired"


@pytest.mark.asyncio
async def test_load_recent_completed_pool_is_bounded_and_cross_symbol():
    db = FakeDatabase()
    repo = OrderFlowRepository(db)
    rows = await repo.load_recent_momentum_survival_samples(limit=900)
    assert len(rows) == 1
    table, args = db.selected[0]
    assert table == "momentum_survival_samples"
    assert args["filters"] == {"label_status": "eq.COMPLETE"}
    assert args["limit"] == 500
