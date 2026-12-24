import pytest

from app.services.live_runtime_recovery import reconcile_live_runtime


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
