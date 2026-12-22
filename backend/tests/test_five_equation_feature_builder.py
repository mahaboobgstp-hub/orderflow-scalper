from app.execution.five_equation_engine import FiveEquationFeatureBuilder


def test_feature_builder_estimates_ofi_price_impact_from_sequential_snapshots():
    builder = FiveEquationFeatureBuilder()
    result = None
    for index in range(8):
        result = builder.build({
            "symbol": "BTCUSDT",
            "captured_at_ms": 1000 + index * 1000,
            "mid_price": 100.0 + (index ** 2) * 0.001,
            "depth": {"10": {
                "bid_quantity": 100 + index,
                "ask_quantity": 80,
                "imbalance_pct": 10,
            }},
            "trade_flow_15s": {
                "aggressive_buy_qty": 30 + (index ** 2),
                "aggressive_sell_qty": 5,
            },
            "recent_trades": [
                {"aggressor": "BUY", "timestamp_ms": 1000 + index * 1000, "quantity": 10}
            ],
        })
    assert result is not None
    assert result["ofi_beta_price_per_unit"] > 0
    assert result["expected_move_bps"] > 0
    assert result["queue_consumption_rate"] > 0


def test_feature_builder_deduplicates_overlapping_recent_trade_windows():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "ETHUSDT",
        "mid_price": 3000,
        "depth": {"10": {"bid_quantity": 100, "ask_quantity": 90, "imbalance_pct": 5}},
        "trade_flow_15s": {"aggressive_buy_qty": 20, "aggressive_sell_qty": 2},
        "recent_trades": [{"aggressor": "BUY", "timestamp_ms": 1000, "quantity": 10}],
    }
    first = builder.build({**base, "captured_at_ms": 1000})
    second = builder.build({**base, "captured_at_ms": 2000})
    assert len(first["signed_events"]) == 1
    assert len(second["signed_events"]) == 1


def test_feature_builder_rejects_out_of_order_snapshots():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "ETHUSDT", "captured_at_ms": 2000, "mid_price": 3000,
        "depth": {"10": {"bid_quantity": 100, "ask_quantity": 90}},
        "trade_flow_15s": {},
    }
    builder.build(base)
    with __import__("pytest").raises(ValueError, match="strictly increasing"):
        builder.build({**base, "captured_at_ms": 1500})


def test_feature_builder_ignores_upstream_side_and_uses_its_own_ofi_for_queue():
    builder = FiveEquationFeatureBuilder()
    base = {
        "symbol": "SOLUSDT",
        "mid_price": 150.0,
        "depth": {"10": {"bid_quantity": 120, "ask_quantity": 80, "imbalance_pct": 2}},
        "trade_flow_15s": {"aggressive_buy_qty": 18, "aggressive_sell_qty": 2},
    }
    # Positive raw OFI means Five-Equation BUY: consume asks, regardless of
    # a conflicting upstream SELL hint.
    builder.build({**base, "captured_at_ms": 1000}, proposed_side="SELL")
    result = builder.build({
        **base, "captured_at_ms": 2000,
        "recent_trades": [{"aggressor": "BUY", "timestamp_ms": 1500, "quantity": 30}],
    }, proposed_side="SELL")
    assert result["queue_ahead"] == 80
    assert result["queue_direction"] == "BUY"
    assert result["queue_direction_source"] == "FIVE_EQUATION_OFI"
    assert result["upstream_proposed_side_ignored"] is True
    assert result["queue_consumption_rate"] == 30
