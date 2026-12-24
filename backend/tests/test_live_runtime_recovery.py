import time

import pytest

from app.execution.order_service import DemoOrderService
from app.execution.risk_ledger import SQLiteRiskLedger
from app.services.live_runtime_recovery import reconcile_live_runtime, rebuild_empty_live_ledger_from_exchange


class FakeLedger:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def set_kill_switch(self, active, reason):
        if self.fail:
            raise RuntimeError("storage unavailable")
        self.calls.append((active, reason))


class Reconciler:
    def __init__(self, result=None, error=None, ledger=None):
        self.result = result
        self.error = error
        self.risk_ledger = ledger
        self.calls = 0

    async def reconcile_persisted_state(self):
        self.calls += 1
        if self.error:
            raise self.error
        return self.result


@pytest.mark.asyncio
async def test_live_reconciliation_complete_never_enables_submission():
    service = Reconciler({"complete": True, "reconciled": 0, "failures": []})
    result = await reconcile_live_runtime(service)
    assert service.calls == 1
    assert result["status"] == "COMPLETE"
    assert result["complete"] is True
    assert result["live_order_submission_allowed"] is False


@pytest.mark.asyncio
async def test_live_reconciliation_incomplete_fails_closed():
    ledger = FakeLedger()
    service = Reconciler({"complete": False, "failures": ["ACCOUNT_SNAPSHOT_FAILED"]}, ledger=ledger)
    result = await reconcile_live_runtime(service)
    assert result["status"] == "INCOMPLETE"
    assert result["complete"] is False
    assert result["live_order_submission_allowed"] is False
    assert result["failures"] == ["ACCOUNT_SNAPSHOT_FAILED"]
    assert result["kill_switch_latch_persisted"] is True
    assert ledger.calls == [(True, "RESTART_RECONCILIATION_INCOMPLETE")]


@pytest.mark.asyncio
async def test_live_reconciliation_exception_fails_closed():
    ledger = FakeLedger()
    service = Reconciler(error=RuntimeError("private details must not leak"), ledger=ledger)
    result = await reconcile_live_runtime(service)
    assert result["status"] == "INCOMPLETE"
    assert result["complete"] is False
    assert result["live_order_submission_allowed"] is False
    assert result["failures"] == ["LIVE_RECONCILIATION_FAILED:RuntimeError"]
    assert result["kill_switch_latch_persisted"] is True
    assert ledger.calls == [(True, "RESTART_RECONCILIATION_INCOMPLETE")]


@pytest.mark.asyncio
async def test_missing_live_reconciliation_service_fails_closed():
    result = await reconcile_live_runtime(object())
    assert result["status"] == "INCOMPLETE"
    assert result["attempted"] is False
    assert result["live_order_submission_allowed"] is False


class RebuildClient:
    environment = "live"
    api_key = "test-key"
    api_secret = "test-secret"

    async def get_position_risk(self):
        return [{"symbol": "BTCUSDT", "positionAmt": "0.5", "entryPrice": "100", "leverage": "2", "positionSide": "BOTH"}]

    async def get_open_algo_orders(self):
        return [
            {"symbol": "BTCUSDT", "orderId": "900", "clientOrderId": "rebuildStop1", "type": "STOP_MARKET", "side": "SELL", "stopPrice": "95", "status": "NEW", "closePosition": "true"},
            {"symbol": "BTCUSDT", "orderId": "901", "clientOrderId": "rebuildTake1", "type": "TAKE_PROFIT_MARKET", "side": "SELL", "stopPrice": "110", "status": "NEW", "closePosition": "true"},
        ]

    async def get_all_open_orders(self):
        return []

    async def get_position_mode(self):
        return {"dualSidePosition": False}

    async def get_account(self):
        return {"totalWalletBalance": "10000"}

    async def get_user_trades(self, **kwargs):
        return [
            {"id": 1, "orderId": 100, "buyer": True, "qty": "1", "price": "100", "time": int(time.time() * 1000) - 10000, "commission": "0.04", "realizedPnl": "0", "positionSide": "BOTH"},
            {"id": 2, "orderId": 200, "buyer": False, "qty": "0.5", "price": "110", "time": int(time.time() * 1000) - 9000, "commission": "0.01", "realizedPnl": "5", "positionSide": "BOTH"},
        ]

    async def get_order(self, **kwargs):
        return {"orderId": 100, "clientOrderId": "entryClient1", "status": "FILLED"}

    async def verify_protective_algo_order(self, **kwargs):
        return {
            "status": "NEW",
            "verified_values": {
                "symbol": kwargs["symbol"], "side": kwargs["expected_side"],
                "type": kwargs["expected_type"], "trigger_price": kwargs["expected_trigger"],
                "status": "NEW", "algo_id": str(kwargs["algo_id"]),
            },
        }


@pytest.mark.asyncio
async def test_rebuilds_empty_live_ledger_from_exchange_and_keeps_review_halt(tmp_path):
    ledger = SQLiteRiskLedger(tmp_path / "live.sqlite3")
    service = DemoOrderService(client=RebuildClient(), risk_ledger=ledger)

    result = await rebuild_empty_live_ledger_from_exchange(service)

    assert result["status"] == "REBUILT_OPERATOR_REVIEW_REQUIRED"
    assert result["complete"] is True
    assert result["rebuilt"] == 1
    rows = ledger.get_open_positions()
    assert len(rows) == 1
    assert rows[0]["execution_mode"] == "RECOVERED_LIVE"
    assert rows[0]["remaining_quantity"] == pytest.approx(0.5)
    allocations = ledger.get_exit_allocations()
    assert allocations
    assert allocations[0]["commission"] == pytest.approx(0.01)
    assert ledger.kill_switch_status()["active"] is True
    assert ledger.kill_switch_status()["reason"] == "LIVE_LEDGER_REBUILT_OPERATOR_REVIEW_REQUIRED"


class UnprotectedClient(RebuildClient):
    async def get_open_algo_orders(self):
        return []


@pytest.mark.asyncio
async def test_rebuild_refuses_unprotected_live_position_and_latches_halt(tmp_path):
    ledger = SQLiteRiskLedger(tmp_path / "live.sqlite3")
    service = DemoOrderService(client=UnprotectedClient(), risk_ledger=ledger)

    result = await rebuild_empty_live_ledger_from_exchange(service)

    assert result["complete"] is False
    assert "LIVE_POSITION_PROTECTION_MISSING_OR_AMBIGUOUS" in result["failures"][0]
    assert ledger.kill_switch_status()["active"] is True
