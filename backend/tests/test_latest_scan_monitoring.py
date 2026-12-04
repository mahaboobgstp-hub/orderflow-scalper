import asyncio
from app.database.repository import OrderFlowRepository


class FakeDatabase:
    def __init__(self):
        self.rows = {}

    async def upsert(self, table, payload, *, on_conflict=None, returning=False):
        self.rows[(table, on_conflict)] = payload
        return [payload] if returning else None

    async def select(self, table, *, columns="*", filters=None, limit=100, order=None):
        if table == "engine_monitoring_state":
            row = self.rows.get((table, None)) or self.rows.get((table, "singleton_id"))
            return [row] if row else []
        return []


def test_latest_scan_snapshot_is_a_single_replaceable_row():
    db = FakeDatabase()
    repo = OrderFlowRepository(db=db)

    async def run():
        assert await repo.save_monitoring_snapshot({"scan": 1}, 1, "2026-12-04T00:00:00+00:00")
        assert await repo.save_monitoring_snapshot({"scan": 2}, 2, "2026-12-04T00:01:00+00:00")
        saved = await repo.latest_monitoring_snapshot()
        assert saved["snapshot"] == {"scan": 2}
        assert saved["scan_count"] == 2

    asyncio.run(run())


def test_demo_trade_audit_is_idempotently_upserted():
    db = FakeDatabase()
    repo = OrderFlowRepository(db=db)

    async def run():
        assert await repo.demo_trade_audit(
            idempotency_key="demo-entry-1", symbol="BTCUSDT", side="BUY",
            candidate_id="candidate-1", execution_status="PROTECTED",
            config_version=4, decision_snapshot={"layers": {"risk_execution": {"direction": "PASS"}}},
        )
        assert await repo.demo_trade_audit(
            idempotency_key="demo-entry-1", symbol="BTCUSDT", side="BUY",
            candidate_id="candidate-1", execution_status="PROTECTED",
            config_version=4, decision_snapshot={"layers": {"risk_execution": {"direction": "PASS"}}},
        )
        assert db.rows[("demo_trade_audit", "idempotency_key")]["symbol"] == "BTCUSDT"

    asyncio.run(run())
