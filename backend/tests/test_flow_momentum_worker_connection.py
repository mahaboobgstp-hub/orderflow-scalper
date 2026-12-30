import asyncio

from app.execution.independent_flow_engine import IndependentFlowExecutionEngine


class _Response:
    def raise_for_status(self):
        return None

    def json(self):
        return {"engine": "momentum_survival", "status": "RESEARCH_READY",
                "predictions": {"10": {"continuation_probability": 0.9}}}


class _AsyncClient:
    def __init__(self, **kwargs):
        self.kwargs = kwargs

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def post(self, *args, **kwargs):
        await asyncio.sleep(0)
        return _Response()


def test_momentum_worker_assessment_is_cached_without_execution_gate(monkeypatch):
    monkeypatch.setenv("MOMENTUM_SURVIVAL_WORKER_URL", "http://momentum-worker")
    monkeypatch.setenv("MOMENTUM_SURVIVAL_WORKER_TOKEN", "x" * 40)
    monkeypatch.setenv("FLOW_MOMENTUM_SURVIVAL_GATE_ENABLED", "false")
    engine = IndependentFlowExecutionEngine(object(), object())
    monkeypatch.setattr("app.execution.independent_flow_engine.httpx.AsyncClient", _AsyncClient)

    engine._schedule_momentum_refresh("BTCUSDT", "BUY")
    assert ("BTCUSDT", "BUY") in engine.momentum_refresh_pending
    assert engine._momentum_cached_assessment("BTCUSDT", "BUY") is None

    async def settle():
        await asyncio.gather(*list(engine.momentum_refresh_tasks))

    asyncio.run(settle())
    cached = engine._momentum_cached_assessment("BTCUSDT", "BUY")
    assert cached["status"] == "RESEARCH_READY"
    assert cached["predictions"]["10"]["continuation_probability"] == 0.9
    assert engine.momentum_worker_requests == 1
    assert engine.momentum_worker_successes == 1
    assert engine.momentum_gate_enabled is False


def test_momentum_worker_missing_configuration_does_not_schedule(monkeypatch):
    monkeypatch.delenv("MOMENTUM_SURVIVAL_WORKER_URL", raising=False)
    monkeypatch.delenv("MOMENTUM_SURVIVAL_WORKER_TOKEN", raising=False)
    engine = IndependentFlowExecutionEngine(object(), object())
    engine._schedule_momentum_refresh("BTCUSDT", "BUY")
    assert not engine.momentum_refresh_pending
    assert not engine.momentum_refresh_tasks
