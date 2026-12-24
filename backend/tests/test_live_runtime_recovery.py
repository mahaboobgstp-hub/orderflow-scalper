import pytest

from app.services.live_runtime_recovery import reconcile_live_runtime


class Reconciler:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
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
    service = Reconciler({"complete": False, "failures": ["ACCOUNT_SNAPSHOT_FAILED"]})
    result = await reconcile_live_runtime(service)
    assert result["status"] == "INCOMPLETE"
    assert result["complete"] is False
    assert result["live_order_submission_allowed"] is False
    assert result["failures"] == ["ACCOUNT_SNAPSHOT_FAILED"]


@pytest.mark.asyncio
async def test_live_reconciliation_exception_fails_closed():
    service = Reconciler(error=RuntimeError("private details must not leak"))
    result = await reconcile_live_runtime(service)
    assert result["status"] == "INCOMPLETE"
    assert result["complete"] is False
    assert result["live_order_submission_allowed"] is False
    assert result["failures"] == ["LIVE_RECONCILIATION_FAILED:RuntimeError"]


@pytest.mark.asyncio
async def test_missing_live_reconciliation_service_fails_closed():
    result = await reconcile_live_runtime(object())
    assert result["status"] == "INCOMPLETE"
    assert result["attempted"] is False
    assert result["live_order_submission_allowed"] is False
