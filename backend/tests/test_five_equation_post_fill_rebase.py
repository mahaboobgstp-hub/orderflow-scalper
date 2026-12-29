from pathlib import Path


def test_five_equation_post_fill_rebase_remains_model_owned_and_cost_independent():
    source = (
        Path(__file__).resolve().parents[1]
        / "app/execution/independent_flow_engine.py"
    ).read_text()
    start = source.index("if isinstance(five_decision, dict):\n            # Preserve the Five-Equation model's existing bracket distances")
    end = source.index("staged_state.entry_price = entry_price", start)
    five_equation_rebase = source[start:end]

    assert "projected_reference" in five_equation_rebase
    assert "projected_target" in five_equation_rebase
    assert "projected_stop" in five_equation_rebase
    assert "calculate_momentum_bracket" not in five_equation_rebase
    assert "cost_inputs[" not in five_equation_rebase
    assert "FIVE_EQUATION_MODEL" in five_equation_rebase
