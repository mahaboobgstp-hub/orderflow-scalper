import asyncio
import unittest

from app.database.repository import OrderFlowRepository


class FakeDatabase:
    def __init__(self):
        self.inserted = []

    async def select(self, *args, **kwargs):
        return []

    async def insert(self, table, payload):
        self.inserted.append((table, payload))
        return True


class EngineStatePersistenceTests(unittest.TestCase):
    def test_legacy_demo_mode_is_normalized_to_constraint_value(self):
        db = FakeDatabase()
        repository = OrderFlowRepository(db)
        result = asyncio.run(repository.engine_state(
            mode="DEMO_PAPER_ONLY", status="running", execution_enabled=False,
            state={"paper_only": True},
        ))
        self.assertTrue(result)
        table, payload = db.inserted[0]
        self.assertEqual(table, "engine_state")
        self.assertEqual(payload["mode"], "demo")
        self.assertEqual(payload["status"], "running")
        self.assertFalse(payload["execution_enabled"])

    def test_live_mode_and_execution_flag_are_forced_paper_only(self):
        db = FakeDatabase()
        repository = OrderFlowRepository(db)
        result = asyncio.run(repository.engine_state(
            mode="live", status="stopped", execution_enabled=True,
        ))
        self.assertTrue(result)
        _, payload = db.inserted[0]
        self.assertEqual(payload["mode"], "demo")
        self.assertFalse(payload["execution_enabled"])


if __name__ == "__main__":
    unittest.main()
