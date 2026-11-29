import unittest
from types import SimpleNamespace

from app.services.monitoring import MonitoringService


class MonitoringDiagnosticsTests(unittest.TestCase):
    def test_diagnostics_recognizes_multi_symbol_feeder(self):
        state = SimpleNamespace(
            multi_symbol_feeder=object(),
            unified_market_data=object(),
            exchange_manager=object(),
            paper_trading_engine=object(),
            backtesting_engine=object(),
            coin_scanner=object(),
            risk_management_engine=object(),
            database=SimpleNamespace(configured=True, connected=True, last_error=None),
        )
        app = SimpleNamespace(state=state)

        diagnostics = MonitoringService().diagnostics(app)

        self.assertEqual(diagnostics["status"], "ok")
        self.assertTrue(diagnostics["initialized_components"]["multi_symbol_feeder"])
        self.assertNotIn("market_stream", diagnostics["initialized_components"])
        self.assertFalse(diagnostics["live_execution_enabled"])


if __name__ == "__main__":
    unittest.main()
