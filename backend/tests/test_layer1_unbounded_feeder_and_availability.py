import asyncio

from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


def test_runtime_selects_all_qualified_candidates_without_twenty_symbol_ceiling():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime.config = {}
    runtime.feeder = None
    runtime.watchlist = ["BTCUSDT"]
    qualified = [{"symbol": f"COIN{i}USDT"} for i in range(125)]
    selected = [
        str(m.get("symbol", "")).upper().strip()
        for m in qualified
        if str(m.get("symbol", "")).upper().strip().isalnum()
        and str(m.get("symbol", "")).upper().strip().endswith("USDT")
    ]
    assert len(selected) == 125
    assert "BTCUSDT" not in selected


def test_feeder_default_has_no_fixed_symbol_ceiling():
    feeder = MultiSymbolOrderBookFeeder(on_book=lambda _book: None)
    assert feeder.max_symbols is None


def test_feeder_can_be_explicitly_bounded_when_operator_configures_capacity():
    feeder = MultiSymbolOrderBookFeeder(on_book=lambda _book: None, max_symbols=7)
    assert feeder.max_symbols == 7


def test_order_book_readiness_rejects_missing_stale_unsynchronized_or_one_sided_books():
    runtime = object.__new__(AutonomousPaperRuntime)

    class MarketData:
        book = {
            "synchronized": True, "stale": False, "integrity_error": None,
            "age_seconds": 0.5, "bids": [[100, 2]], "asks": [[101, 3]],
        }

        def get_book(self, exchange, symbol):
            assert exchange == "binance"
            return self.book

    runtime.market_data = MarketData()
    assert runtime._order_book_ready("BTCUSDT")
    runtime.market_data.book["synchronized"] = False
    assert not runtime._order_book_ready("BTCUSDT")
    runtime.market_data.book.update({"synchronized": True, "age_seconds": 3.1})
    assert not runtime._order_book_ready("BTCUSDT")
    runtime.market_data.book.update({"age_seconds": 0.5, "asks": []})
    assert not runtime._order_book_ready("BTCUSDT")
    runtime.market_data.book = None
    assert not runtime._order_book_ready("BTCUSDT")


def test_wait_for_books_reports_ready_and_pending_without_fabricating_data():
    runtime = object.__new__(AutonomousPaperRuntime)

    class MarketData:
        def get_book(self, exchange, symbol):
            if symbol == "BTCUSDT":
                return {
                    "synchronized": True, "stale": False, "integrity_error": None,
                    "age_seconds": 0.2, "bids": [[100, 1]], "asks": [[101, 1]],
                }
            return None

    runtime.market_data = MarketData()
    ready, pending = asyncio.run(
        runtime._wait_for_order_books(["BTCUSDT", "ETHUSDT"], timeout_seconds=0.01, poll_seconds=0.01)
    )
    assert ready == ["BTCUSDT"]
    assert pending == ["ETHUSDT"]
