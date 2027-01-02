from app.execution.independent_flow_engine import _flow_quality_decision_layers


def test_demo_bypass_quality_marker_does_not_require_predictor_substructures():
    bypass = {
        "model": "FLOW_ENTRY_QUALITY_V1",
        "eligible": True,
        "status": "BYPASSED",
        "rejection_reasons": [],
        "bypass_reason": "FLOW_FIVE_SECOND_QUALITY_GATE_DISABLED_FOR_DEMO_TEST",
    }

    assert _flow_quality_decision_layers(bypass) == {}


def test_evaluated_quality_result_keeps_all_decision_snapshot_layers():
    quality = {
        "directional_survival": {"status": "PASS", "probability_net_favourable_after_costs": 0.8},
        "adverse_movement": {"status": "PASS", "adverse_to_favourable_ratio": 0.2},
        "hazard_entry": {"status": "PASS", "probability_adverse_event_within_5s": 0.1},
        "volatility_filter": {"status": "PASS", "current_realized_volatility_5s_bps": 4.0},
    }

    layers = _flow_quality_decision_layers(quality)

    assert set(layers) == {
        "five_second_directional_survival",
        "adverse_movement_prediction",
        "hazard_entry_prediction",
        "high_volatility_no_entry",
    }
    assert layers["five_second_directional_survival"]["score"] == 0.8
