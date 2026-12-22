import asyncio

from app.services import operator_control


def test_shadow_start_is_explicit_and_not_persisted(monkeypatch):
    calls = {}

    class FakeRuntime:
        repository = type("Repository", (), {"save_runtime_session": staticmethod(lambda *args, **kwargs: calls.update(persisted=True))})()

        async def start(self, *, shadow_only=None):
            calls["shadow_only"] = shadow_only

        def status(self):
            return {
                "state": "RUNNING",
                "runtime_mode": "SHADOW_ONLY",
                "order_submission_enabled": False,
                "stage4_worker_count": 0,
                "stage4_queue_depth": 0,
            }

        def session_snapshot(self):
            return {"active": True, "runtime_mode": "SHADOW_ONLY"}

    monkeypatch.setenv("CONTROL_API_TOKEN", "test-token")
    monkeypatch.setattr(operator_control, "runtime", FakeRuntime())

    result = asyncio.run(
        operator_control.engine_command(
            operator_control.EngineCommandRequest(command="START_SHADOW_ONLY"),
            x_control_token="test-token",
        )
    )

    assert calls["shadow_only"] is True
    assert "persisted" not in calls
    assert result["runtime"]["runtime_mode"] == "SHADOW_ONLY"
    assert result["runtime"]["order_submission_enabled"] is False
