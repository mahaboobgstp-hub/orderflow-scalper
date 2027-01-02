from app.execution.flow_entry_quality import FlowEntryQualityPredictor


def samples(*, adverse_bps=0.0, volatile_current=False, weak_survival=False, hazard_reversal=False, move_bps=5.0):
    rows = []
    price = 100.0
    start = 1_800_000_000_000
    for index in range(1200):
        bucket = index // 20
        within = index % 20
        if weak_survival and bucket % 2:
            direction = -1.0
        elif hazard_reversal and within >= 15:
            direction = -1.0
        else:
            direction = 1.0
        open_price = price
        step = 0.001 if hazard_reversal and within >= 15 else move_bps / 10_000.0
        close_price = price * (1.0 + direction * step)
        high = max(open_price, close_price) * (1.0 + 0.000005)
        low = min(open_price, close_price) * (1.0 - adverse_bps / 10_000.0)
        if volatile_current and index >= 1180:
            close_price = price * (1.0 + (0.003 if index % 2 else -0.003))
            high = max(open_price, close_price)
            low = min(open_price, close_price)
        rows.append({
            "timestamp_ms": start + index * 250,
            "open": open_price,
            "high": high,
            "low": low,
            "close": close_price,
            "buy_quote_usdt": 80.0,
            "sell_quote_usdt": 20.0,
            "trade_count": 4,
        })
        price = close_price
    return rows


def evaluate(rows):
    return FlowEntryQualityPredictor().evaluate(
        rows, "BUY", spread_bps=2.0, taker_fee_rate=0.001,
        now_ms=rows[-1]["timestamp_ms"] + 250,
        current_price_observed_at_ms=rows[-1]["timestamp_ms"] + 250,
    )


def test_opportunity_profile_keeps_all_four_gates_but_uses_looser_thresholds():
    predictor = FlowEntryQualityPredictor()
    assert predictor.MIN_HISTORY_MS == 35_000
    assert predictor.MIN_VALID_WINDOWS == 6
    assert predictor.MIN_SURVIVAL_PROBABILITY == 0.55
    assert predictor.MAX_HAZARD_PROBABILITY == 0.55
    assert predictor.MAX_ADVERSE_TO_FAVOURABLE_RATIO == 1.75
    assert predictor.COST_ADJUSTED_PROFITABILITY_ENABLED is False


def test_flow_quality_passes_when_gross_directional_survival_clears_threshold():
    result = evaluate(samples(move_bps=40.0))
    assert result["eligible"] is True
    assert result["directional_survival"]["status"] == "PASS"
    assert result["directional_survival"]["probability_directionally_positive"] >= 0.55
    assert result["directional_survival"]["admission_probability"] == "probability_directionally_positive"
    assert result["directional_survival"]["cost_adjusted_profitability_enabled"] is False
    assert result["hazard_entry"]["status"] == "PASS"
    assert result["volatility_filter"]["status"] == "PASS"


def test_flow_quality_does_not_block_directional_survival_for_costs_alone():
    result = evaluate(samples(move_bps=0.1))
    directional = result["directional_survival"]
    assert directional["probability_directionally_positive"] >= 0.55
    assert directional["probability_net_favourable_after_costs"] < 0.55
    assert directional["status"] == "PASS"
    assert "FIVE_SECOND_DIRECTIONAL_SURVIVAL_BELOW_THRESHOLD" not in result["rejection_reasons"]


def test_flow_quality_fails_closed_during_history_warmup():
    result = evaluate(samples()[-100:])
    assert result["eligible"] is False
    assert result["data_quality"]["status"] == "INSUFFICIENT"
    assert result["rejection_reasons"] == ["PRICE_HISTORY_WARMING_UP"]


def test_flow_quality_blocks_high_realized_volatility_using_per_symbol_p95_baseline():
    result = evaluate(samples(volatile_current=True))
    assert result["eligible"] is False
    assert result["volatility_filter"]["status"] == "BLOCK"
    assert "HIGH_REALIZED_VOLATILITY" in result["rejection_reasons"]


def test_flow_quality_blocks_when_p90_adverse_excursion_exceeds_median_favourable_excursion():
    result = evaluate(samples(adverse_bps=250.0))
    assert result["adverse_movement"]["status"] == "BLOCK"
    assert result["adverse_movement"]["adverse_to_favourable_ratio"] > 1.75


def test_flow_quality_blocks_low_five_second_survival_probability():
    result = evaluate(samples(weak_survival=True))
    assert result["directional_survival"]["status"] == "BLOCK"
    assert result["directional_survival"]["probability_directionally_positive"] < 0.55


def test_flow_quality_blocks_persistent_pullback_from_favourable_extreme():
    result = evaluate(samples(hazard_reversal=True))
    assert result["hazard_entry"]["status"] == "BLOCK"
    assert result["hazard_entry"]["observed_hazard_windows"] >= 12
    assert result["hazard_entry"]["probability_adverse_event_within_5s"] > 0.55


def test_flow_quality_exposes_round_trip_cost_model():
    result = evaluate(samples())
    costs = result["cost_model"]
    assert costs["taker_fee_bps_each_side"] == 10.0
    assert costs["observed_spread_bps"] == 2.0
    assert costs["estimated_round_trip_cost_bps"] == 24.0


def test_fresh_order_book_timestamp_prevents_quiet_trade_tape_false_staleness():
    rows = samples()
    result = FlowEntryQualityPredictor().evaluate(
        rows, "BUY", spread_bps=2.0, taker_fee_rate=0.001,
        now_ms=rows[-1]["timestamp_ms"] + 5000,
        current_price_observed_at_ms=rows[-1]["timestamp_ms"] + 4500,
    )
    assert result["data_quality"]["latest_market_price_age_ms"] == 500
    assert result["data_quality"]["latest_trade_tape_age_ms"] == 5000
    assert result["data_quality"]["market_price_timestamp_source"] == "fresh_order_book_snapshot"
    assert result["data_quality"]["status"] == "READY"


def test_zero_median_favourable_excursion_is_explicitly_blocked_not_infinite_ratio():
    rows = samples()
    for row in rows:
        row["open"] = row["high"] = row["low"] = row["close"] = 100.0
    result = evaluate(rows)
    assert result["adverse_movement"]["zero_favourable_excursion"] is True
    assert result["adverse_movement"]["adverse_to_favourable_ratio"] is None
    assert result["adverse_movement"]["status"] == "BLOCK"
    assert "NO_FAVOURABLE_EXCURSION" in result["rejection_reasons"]


def test_five_second_quality_gate_is_enabled_by_default(monkeypatch):
    from app.execution.flow_entry_quality import flow_five_second_quality_gate_enabled
    monkeypatch.delenv("FLOW_FIVE_SECOND_QUALITY_GATE_ENABLED", raising=False)
    assert flow_five_second_quality_gate_enabled() is True


@pytest.mark.parametrize("value", ["0", "false", "no", "off", "disabled"])
def test_five_second_quality_gate_can_be_temporarily_disabled(value, monkeypatch):
    from app.execution.flow_entry_quality import flow_five_second_quality_gate_enabled
    monkeypatch.setenv("FLOW_FIVE_SECOND_QUALITY_GATE_ENABLED", value)
    assert flow_five_second_quality_gate_enabled() is False


def test_five_second_quality_gate_can_be_reenabled(value="true", monkeypatch=None):
    # Kept as a direct explicit test of the production re-enable setting.
    from app.execution.flow_entry_quality import flow_five_second_quality_gate_enabled
    import os
    previous = os.environ.get("FLOW_FIVE_SECOND_QUALITY_GATE_ENABLED")
    try:
        os.environ["FLOW_FIVE_SECOND_QUALITY_GATE_ENABLED"] = value
        assert flow_five_second_quality_gate_enabled() is True
    finally:
        if previous is None:
            os.environ.pop("FLOW_FIVE_SECOND_QUALITY_GATE_ENABLED", None)
        else:
            os.environ["FLOW_FIVE_SECOND_QUALITY_GATE_ENABLED"] = previous
