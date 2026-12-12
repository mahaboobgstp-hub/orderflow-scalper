from app.services.risk_management import RiskManagementEngine


def test_demo_and_live_risk_management_instances_share_rules_but_not_kill_switch_state():
    demo = RiskManagementEngine()
    live = RiskManagementEngine(defaults=demo.defaults.copy())

    assert live.defaults == demo.defaults
    demo.set_kill_switch(True, "DEMO_ONLY_TEST_HALT")

    assert demo.kill_switch_status()["active"] is True
    assert live.kill_switch_status()["active"] is False

    live.set_kill_switch(True, "LIVE_ONLY_TEST_HALT")
    assert demo.kill_switch_status()["reason"] == "DEMO_ONLY_TEST_HALT"
    assert live.kill_switch_status()["reason"] == "LIVE_ONLY_TEST_HALT"
