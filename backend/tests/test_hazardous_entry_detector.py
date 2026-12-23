from app.execution.hazardous_entry_detector import HazardousEntryDetector


def market(side="BUY", shock=True):
    now = 40_000
    history = []
    for ts in range(10_000, 40_000, 1_000):
        mid = 100.0
        spread = 1.0
        depth = 100.0
        if ts == 39_000 and shock:
            mid = 99.90 if side == "BUY" else 100.10
            spread = 2.5
            depth = 40.0
        history.append({
            "ts": ts, "mid": mid, "spread_bps": spread,
            "bids": [[mid - 0.01, depth / 5]] * 5,
            "asks": [[mid + 0.01, depth / 5]] * 5,
        })
    # A 1.5-second opposing burst against a modest 25-second baseline.
    trades = [(t, 1.0, side == "BUY") for t in range(10_000, 38_000, 2_000)]
    trades += [(39_000, 20.0, side == "BUY"), (39_500, 20.0, side == "BUY")]
    return now, history, trades


def test_confirmed_hazard_overrides_markov_ready_state_for_buy_and_sell():
    detector = HazardousEntryDetector()
    for side in ("BUY", "SELL"):
        now, history, trades = market(side)
        result = detector.evaluate(
            side=side, book_history=history, trades=trades, now_ms=now
        )
        assert result["confirmed"] is True
        assert result["opposing_burst"] is True
        assert result["adverse_price_shock"] is True


def test_trade_burst_without_adverse_price_or_liquidity_shock_is_not_confirmed():
    detector = HazardousEntryDetector()
    now, history, trades = market("BUY", shock=False)
    result = detector.evaluate(
        side="BUY", book_history=history, trades=trades, now_ms=now
    )
    assert result["confirmed"] is False
    assert result["opposing_burst"] is True


def test_stale_book_is_never_an_emergency_signal():
    detector = HazardousEntryDetector()
    now, history, trades = market("BUY")
    history[-1]["ts"] = now - 5_000
    result = detector.evaluate(
        side="BUY", book_history=history, trades=trades, now_ms=now
    )
    assert result["confirmed"] is False
    assert result["reason"] == "HAZARD_BOOK_STALE"


def test_liquidity_withdrawal_and_spread_shock_confirm_without_price_shock():
    detector = HazardousEntryDetector()
    now, history, trades = market("BUY", shock=False)
    latest = history[-1]
    latest["spread_bps"] = 2.5
    latest["bids"] = [[99.99, 8.0]] * 5
    result = detector.evaluate(
        side="BUY", book_history=history, trades=trades, now_ms=now
    )
    assert result["confirmed"] is True
    assert result["adverse_price_shock"] is False
    assert result["liquidity_spread_shock"] is True
