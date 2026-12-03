import asyncio

from app import main


def test_autonomous_demo_candidate_requires_operator_switch():
    result = asyncio.run(main.execute_autonomous_demo_candidate(
        {},
        {"entry_mode": "AUTONOMOUS_DEMO", "demo_auto_execution_enabled": False},
    ))
    assert result["status"] == "BLOCKED"
    assert result["reason"] == "OPERATOR_DEMO_EXECUTION_SWITCH_OFF"


def test_autonomous_demo_candidate_requires_server_feature_flag(monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(main, "settings", SimpleNamespace(execution_enabled=False))
    result = asyncio.run(main.execute_autonomous_demo_candidate(
        {},
        {"entry_mode": "AUTONOMOUS_DEMO", "demo_auto_execution_enabled": True},
    ))
    assert result["status"] == "BLOCKED"
    assert result["reason"] == "SERVER_DEMO_EXECUTION_FEATURE_FLAG_OFF"
