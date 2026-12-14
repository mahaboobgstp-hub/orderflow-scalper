import copy
import os
import unittest
from unittest.mock import patch

from app.services import operator_control as controls


class FakeConfigStore:
    def __init__(self):
        self.rows = []

    async def select(self, table, *, columns="*", filters=None, limit=100, order=None):
        rows = list(self.rows)
        if filters and filters.get("is_active") == "eq.true":
            rows = [row for row in rows if row.get("is_active") is True]
        rows.sort(key=lambda row: row.get("created_at", ""), reverse=True)
        return rows[:limit]

    async def insert(self, table, payload, *, returning=False):
        row = dict(payload)
        row["id"] = f"config-{len(self.rows) + 1}"
        row["created_at"] = f"2026-12-04T00:00:{len(self.rows):02d}Z"
        self.rows.append(row)
        return [row] if returning else None

    async def update(self, table, payload, *, filters, returning=False):
        record_id = filters.get("id", "").removeprefix("eq.")
        for row in self.rows:
            if row.get("id") == record_id:
                row.update(payload)
        return None


class FakeRuntime:
    def __init__(self):
        self.applied = None

    def apply_config(self, config):
        self.applied = copy.deepcopy(config)


class OperatorConfigPersistenceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.original_config = copy.deepcopy(controls.state["config"])
        self.original_version = controls.config_version
        self.original_store = controls.config_store
        self.original_runtime = controls.runtime
        controls.state["config"] = copy.deepcopy(self.original_config)
        controls.config_version = None
        self.store = FakeConfigStore()
        self.runtime = FakeRuntime()
        controls.set_config_store(self.store)
        controls.set_runtime(self.runtime)

    def tearDown(self):
        controls.state["config"] = self.original_config
        controls.config_version = self.original_version
        controls.set_config_store(self.original_store)
        controls.set_runtime(self.original_runtime)

    async def test_operator_config_is_versioned_and_applied(self):
        request = controls.ConfigRequest(config={
            "initial_stop_loss_pct": 1.25,
            "min_risk_reward": 1.8,
            "demo_auto_execution_enabled": True,
            "entry_mode": "AUTONOMOUS_DEMO",
            "exchange_enabled": {"binance": True},
        })
        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            result = await controls.update_config(request, "test-control-token")

        self.assertTrue(result["persisted"])
        self.assertEqual(result["config_version"], 1)
        self.assertEqual(self.store.rows[0]["version"], 1)
        self.assertTrue(self.store.rows[0]["is_active"])
        self.assertEqual(self.runtime.applied["initial_stop_loss_pct"], 1.25)
        self.assertTrue(self.runtime.applied["demo_auto_execution_enabled"])
        self.assertTrue(self.runtime.applied["exchange_enabled"]["binance"])

    async def test_autonomous_optional_notional_guards_default_unchecked_and_persist_independently(self):
        self.assertFalse(controls.state["config"]["enforce_single_position_notional"])
        self.assertFalse(controls.state["config"]["enforce_total_exposure"])
        self.assertEqual(controls.state["config"]["max_total_exposure_pct"], 100.0)
        self.assertEqual(controls.state["config"]["max_position_notional_pct"], 10.0)
        request = controls.ConfigRequest(config={
            "enforce_single_position_notional": True,
            "enforce_total_exposure": False,
        })
        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            result = await controls.update_config(request, "test-control-token")
        self.assertTrue(result["persisted"])
        self.assertTrue(result["config"]["enforce_single_position_notional"])
        self.assertFalse(result["config"]["enforce_total_exposure"])
        self.assertTrue(self.runtime.applied["enforce_single_position_notional"])
        self.assertFalse(self.runtime.applied["enforce_total_exposure"])
        self.assertEqual(self.store.rows[0]["config"]["enforce_single_position_notional"], True)
        self.assertEqual(self.store.rows[0]["config"]["enforce_total_exposure"], False)

    async def test_optional_notional_guard_rejects_non_boolean_values(self):
        from fastapi import HTTPException
        request = controls.ConfigRequest(config={"enforce_total_exposure": 1})
        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            with self.assertRaises(HTTPException) as raised:
                await controls.update_config(request, "test-control-token")
        self.assertEqual(raised.exception.status_code, 422)

    async def test_requested_leverage_is_persisted_as_operator_preference(self):
        request = controls.ConfigRequest(config={"requested_leverage": 20})
        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            result = await controls.update_config(request, "test-control-token")
        self.assertTrue(result["persisted"])
        self.assertEqual(result["config"]["requested_leverage"], 20)
        self.assertEqual(self.store.rows[0]["config"]["requested_leverage"], 20)

    async def test_legacy_mobile_max_leverage_updates_demo_requested_leverage(self):
        request = controls.ConfigRequest(config={"max_leverage": 3})
        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            result = await controls.update_config(request, "test-control-token")
        self.assertEqual(result["config"]["max_leverage"], 3)
        self.assertEqual(result["config"]["requested_leverage"], 3)
        self.assertEqual(self.store.rows[0]["config"]["requested_leverage"], 3)

    async def test_first_boot_seeds_durable_safe_configuration(self):
        result = await controls.load_persisted_config()
        self.assertTrue(result["loaded"])
        self.assertEqual(result["version"], 1)
        self.assertEqual(len(self.store.rows), 1)
        seeded = self.store.rows[0]["config"]
        self.assertEqual(seeded["max_daily_loss_pct"], 1.0)
        self.assertEqual(seeded["max_open_positions"], 10)
        self.assertEqual(seeded["requested_leverage"], 3)
        self.assertEqual(seeded["max_trades_per_day"], 3)
        self.assertFalse(seeded["demo_auto_execution_enabled"])

    async def test_requested_leverage_rejects_fractional_multiplier(self):
        from fastapi import HTTPException
        request = controls.ConfigRequest(config={"requested_leverage": 20.5})
        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            with self.assertRaises(HTTPException) as raised:
                await controls.update_config(request, "test-control-token")
        self.assertEqual(raised.exception.status_code, 422)

    async def test_latest_active_configuration_is_loaded_before_runtime(self):
        self.store.rows = [
            {
                "id": "old", "version": 1, "is_active": False,
                "config": {"initial_stop_loss_pct": 0.8},
                "created_at": "2026-12-03T00:00:00Z",
            },
            {
                "id": "new", "version": 2, "is_active": True,
                "config": {"initial_stop_loss_pct": 1.4, "entry_mode": "AUTONOMOUS_DEMO"},
                "created_at": "2026-12-04T00:00:00Z",
            },
        ]
        result = await controls.load_persisted_config()
        self.assertTrue(result["loaded"])
        self.assertEqual(result["version"], 2)
        self.assertEqual(controls.state["config"]["initial_stop_loss_pct"], 1.4)
        self.assertFalse(controls.state["config"]["enforce_single_position_notional"])
        self.assertFalse(controls.state["config"]["enforce_total_exposure"])
        self.assertEqual(self.runtime.applied["entry_mode"], "AUTONOMOUS_DEMO")


    async def test_partial_saved_strategy_switches_keep_explicit_disabled_values(self):
        self.store.rows = [{
            "id": "partial", "version": 9, "is_active": True,
            "config": {
                "entry_mode": "AUTONOMOUS_DEMO",
                "strategy_enabled": {"absorption": False, "liquidity_zones": False},
            },
            "created_at": "2026-12-05T00:00:00Z",
        }]
        result = await controls.load_persisted_config()
        self.assertTrue(result["loaded"])
        enabled = controls.state["config"]["strategy_enabled"]
        self.assertFalse(enabled["absorption"])
        self.assertFalse(enabled["liquidity_zones"])
        self.assertTrue(enabled["order_book_imbalance"])
        self.assertTrue(enabled["trade_flow_momentum"])
        self.assertEqual(result["config"]["run_duration_seconds"], 604800)

    async def test_run_duration_options_are_persistable(self):
        for duration in (3600, 7200, 86400, 604800):
            request = controls.ConfigRequest(config={"run_duration_seconds": duration})
            with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
                result = await controls.update_config(request, "test-control-token")
            self.assertEqual(result["config"]["run_duration_seconds"], duration)


    async def test_config_update_supports_runtime_without_status_diagnostics(self):
        """Config persistence must not require optional runtime status methods."""
        request = controls.ConfigRequest(config={"initial_stop_loss_pct": 1.35})
        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            result = await controls.update_config(request, "test-control-token")

        self.assertTrue(result["persisted"])
        self.assertEqual(result["config"]["initial_stop_loss_pct"], 1.35)
        self.assertEqual(self.runtime.applied["initial_stop_loss_pct"], 1.35)
        self.assertEqual(self.store.rows[0]["version"], 1)


    async def test_daily_loss_and_per_trade_limits_accept_100_percent(self):
        request = controls.ConfigRequest(config={"max_daily_loss_pct": 100, "risk_per_trade_pct": 100})
        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            result = await controls.update_config(request, "test-control-token")
        self.assertTrue(result["persisted"])
        self.assertEqual(result["config"]["max_daily_loss_pct"], 100)
        self.assertEqual(result["config"]["risk_per_trade_pct"], 100)
        self.assertEqual(self.store.rows[0]["config"]["max_daily_loss_pct"], 100)
        self.assertEqual(self.store.rows[0]["config"]["risk_per_trade_pct"], 100)

    async def test_daily_loss_and_per_trade_limits_reject_values_above_100(self):
        from fastapi import HTTPException
        for key in ("max_daily_loss_pct", "risk_per_trade_pct"):
            request = controls.ConfigRequest(config={key: 100.1})
            with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
                with self.assertRaises(HTTPException) as raised:
                    await controls.update_config(request, "test-control-token")
            self.assertEqual(raised.exception.status_code, 422)

    async def test_total_open_risk_cap_accepts_100_percent_and_rejects_above_100(self):
        from fastapi import HTTPException

        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            result = await controls.update_config(
                controls.ConfigRequest(config={"max_total_open_risk_pct": 100}),
                "test-control-token",
            )
        self.assertTrue(result["persisted"])
        self.assertEqual(result["config"]["max_total_open_risk_pct"], 100)
        self.assertEqual(self.store.rows[0]["config"]["max_total_open_risk_pct"], 100)

        with patch.dict(os.environ, {"CONTROL_API_TOKEN": "test-control-token"}):
            with self.assertRaises(HTTPException) as raised:
                await controls.update_config(
                    controls.ConfigRequest(config={"max_total_open_risk_pct": 100.1}),
                    "test-control-token",
                )
        self.assertEqual(raised.exception.status_code, 422)


if __name__ == "__main__":
    unittest.main()
