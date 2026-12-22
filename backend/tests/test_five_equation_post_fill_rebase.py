from pathlib import Path


def test_five_equation_post_fill_rebase_does_not_require_flow_cost_inputs():
    """Five-Equation has its own frozen bracket and must work with cost_inputs=None."""
    source = (
        Path(__file__).resolve().parents[1]
        / "app/execution/independent_flow_engine.py"
    ).read_text()
    start = source.index("# Five-Equation deliberately does not request account commission/funding")
    end = source.index("staged_state.expected_funding_cost_usdt", start)
    five_equation_funding = source[start:end]

    assert "if not isinstance(five_decision, dict)" in five_equation_funding
    assert "else 0.0" in five_equation_funding
    assert "cost_inputs.get(" not in five_equation_funding
