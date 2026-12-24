from app.services.flow_trade_reporting import calculate_profit_loss_turnover


def test_profit_and_loss_turnover_include_entry_and_exit_quote_value():
    trades = [
        {"Symbol": "BTCUSDT", "Side": "BUY", "Quantity": 2, "Quote Quantity (USDT)": 100,
         "Realized P&L (USDT)": 0, "Execution Time (UTC)": "2026-12-24T10:00:00+00:00"},
        {"Symbol": "BTCUSDT", "Side": "SELL", "Quantity": 2, "Quote Quantity (USDT)": 110,
         "Realized P&L (USDT)": 10, "Execution Time (UTC)": "2026-12-24T10:01:00+00:00"},
        {"Symbol": "ETHUSDT", "Side": "SELL", "Quantity": 1, "Quote Quantity (USDT)": 50,
         "Realized P&L (USDT)": 0, "Execution Time (UTC)": "2026-12-24T10:02:00+00:00"},
        {"Symbol": "ETHUSDT", "Side": "BUY", "Quantity": 1, "Quote Quantity (USDT)": 45,
         "Realized P&L (USDT)": -5, "Execution Time (UTC)": "2026-12-24T10:03:00+00:00"},
    ]

    result = calculate_profit_loss_turnover(trades)

    assert result["profit_turnover"] == 210
    assert result["loss_turnover"] == 95
    assert result["profit_unmatched_close_qty"] == 0
    assert result["loss_unmatched_close_qty"] == 0


def test_partial_close_allocates_only_matched_entry_turnover():
    trades = [
        {"Symbol": "BTCUSDT", "Side": "BUY", "Quantity": 4, "Quote Quantity (USDT)": 200,
         "Realized P&L (USDT)": 0, "Execution Time (UTC)": "2026-12-24T10:00:00+00:00"},
        {"Symbol": "BTCUSDT", "Side": "SELL", "Quantity": 1, "Quote Quantity (USDT)": 55,
         "Realized P&L (USDT)": 5, "Execution Time (UTC)": "2026-12-24T10:01:00+00:00"},
    ]

    result = calculate_profit_loss_turnover(trades)

    assert result["profit_turnover"] == 105
    assert result["profit_unmatched_close_qty"] == 0
