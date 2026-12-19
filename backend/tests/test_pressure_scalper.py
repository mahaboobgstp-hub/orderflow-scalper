import unittest
from unittest.mock import AsyncMock

from app.execution.binance_demo_client import BinanceDemoClient, BinanceDemoError
from app.services.pressure_scalper import (
    PressureScalperService, PressureSettings, calculate_book_imbalance, evaluate_position_exit, roi_to_price_move_pct, trade_delta,
)


class PressureScalperMathTests(unittest.TestCase):
    def test_book_imbalance_uses_quote_notional(self):
        result = calculate_book_imbalance([[10, 10]], [[10, 2]])
        self.assertAlmostEqual(result["bid_share"], 100 / 120)
        self.assertAlmostEqual(result["imbalance"], 80 / 120)

    def test_agg_trade_maker_flag_maps_to_aggressor_side(self):
        result = trade_delta([
            {"p": "10", "q": "2", "m": False},
            {"p": "10", "q": "1", "m": True},
        ])
        self.assertEqual(result["buy_quote"], 20)
        self.assertEqual(result["sell_quote"], 10)
        self.assertEqual(result["delta_quote"], 10)

    def test_empty_book_and_flow_are_neutral(self):
        self.assertEqual(calculate_book_imbalance([], [])["imbalance"], 0)
        self.assertEqual(trade_delta([])["delta_ratio"], 0)

    def test_leveraged_roi_converts_to_underlying_price_move(self):
        self.assertAlmostEqual(roi_to_price_move_pct(1.0, 5), 0.2)
        self.assertAlmostEqual(roi_to_price_move_pct(2.0, 10), 0.2)
        with self.assertRaises(ValueError):
            roi_to_price_move_pct(1.0, 0)

    def test_pressure_requires_time_persistence_and_resets_on_reversal(self):
        service = PressureScalperService()
        service.settings = PressureSettings(
            imbalance_threshold=0.2, delta_threshold=0.2,
            min_trade_quote_usdt=0, persistence_samples=2,
            persistence_seconds=0.5,
        )
        service.books["TESTUSDT"] = {
            "received_at_ms": 1000,
            "bids": [[100, 20]], "asks": [[100, 1]],
        }
        service.trades["TESTUSDT"] = __import__("collections").deque([
            {"p": 100.0, "q": 2.0, "m": False, "time_ms": 1000},
        ])
        first = service._evaluate_symbol("TESTUSDT", 1000)
        self.assertFalse(first["confirmed"])
        second = service._evaluate_symbol("TESTUSDT", 1300)
        self.assertFalse(second["confirmed"])
        third = service._evaluate_symbol("TESTUSDT", 1600)
        self.assertTrue(third["confirmed"])
        self.assertEqual(third["side"], "BUY")

        # A direction change must start a fresh persistence clock.
        service.books["TESTUSDT"] = {
            "received_at_ms": 1700,
            "bids": [[100, 1]], "asks": [[100, 20]],
        }
        service.trades["TESTUSDT"] = __import__("collections").deque([
            {"p": 100.0, "q": 2.0, "m": True, "time_ms": 1700},
        ])
        reversed_first = service._evaluate_symbol("TESTUSDT", 1700)
        self.assertFalse(reversed_first["confirmed"])
        self.assertEqual(reversed_first["side"], "SELL")


class PressureExecutionGateTests(unittest.TestCase):
    class Client:
        base_url = "https://demo-fapi.binance.com"

    class OrderService:
        def __init__(self):
            self.client = PressureExecutionGateTests.Client()

    class Ledger:
        pass

    def test_closed_pressure_rows_do_not_keep_position_manager_alive(self):
        class HistoricalLedger:
            def get_open_positions(self):
                return [{"execution_mode": "PRESSURE_SCALPER_DEMO", "status": "CLOSED"}]
        service = PressureScalperService()
        service.risk_ledger = HistoricalLedger()
        self.assertFalse(service._has_open_positions())
        class ActiveLedger:
            def get_open_positions(self):
                return [{"execution_mode": "PRESSURE_SCALPER_DEMO", "status": "OPEN"}]
        service.risk_ledger = ActiveLedger()
        self.assertTrue(service._has_open_positions())

    def test_execution_stays_blocked_without_verified_storage_and_exit_geometry(self):
        service = PressureScalperService()
        service.configure_execution(order_service=self.OrderService(), risk_ledger=self.Ledger(),
                                    storage_ready=False, server_execution_enabled=True)
        service.settings.auto_execution_enabled = True
        service.settings.stop_loss_roi_pct = 1.0
        service.settings.take_profit_roi_pct = 2.0
        self.assertFalse(service._execution_ready())

    def test_execution_requires_tp_and_sl_and_server_demo_flag(self):
        service = PressureScalperService()
        service.configure_execution(order_service=self.OrderService(), risk_ledger=self.Ledger(),
                                    storage_ready=True, server_execution_enabled=False)
        service.settings.auto_execution_enabled = True
        self.assertFalse(service._execution_ready())
        service.configure_execution(order_service=self.OrderService(), risk_ledger=self.Ledger(),
                                    storage_ready=True, server_execution_enabled=True)
        self.assertFalse(service._execution_ready())
        service.settings.stop_loss_roi_pct = 1.0
        service.settings.take_profit_roi_pct = 2.0
        self.assertTrue(service._execution_ready())


class PressureExitTests(unittest.TestCase):
    def test_pressure_reversal_closes_opposite_position(self):
        result = evaluate_position_exit("SELL", 0.4, 0.8, "BUY", True, PressureSettings())
        self.assertTrue(result["exit"])
        self.assertEqual(result["reason"], "CONFIRMED_PRESSURE_REVERSAL")

    def test_trailing_stop_tracks_peak_and_exits_after_retracement(self):
        settings = PressureSettings(trailing_activation_roi_pct=1.0, trailing_stop_roi_pct=0.4)
        result = evaluate_position_exit("BUY", 1.2, 1.2, "BUY", False, settings)
        self.assertFalse(result["exit"])
        exit_result = evaluate_position_exit("BUY", 0.7, result["peak_roi_pct"], "BUY", False, settings)
        self.assertTrue(exit_result["exit"])
        self.assertEqual(exit_result["reason"], "TRAILING_STOP")

    def test_stop_loss_and_take_profit_are_roi_based(self):
        settings = PressureSettings(stop_loss_roi_pct=1.0, take_profit_roi_pct=2.0)
        stop = evaluate_position_exit("BUY", -1.1, 0.2, "NONE", False, settings)
        take = evaluate_position_exit("SELL", 2.1, 2.1, "NONE", False, settings)
        self.assertEqual(stop["reason"], "STOP_LOSS")
        self.assertEqual(take["reason"], "TAKE_PROFIT")



class PressureEntryIntegrationTests(unittest.IsolatedAsyncioTestCase):
    class FakeClient:
        base_url = "https://demo-fapi.binance.com"

        async def get_book_ticker(self, symbol, timeout_seconds=1.5):
            return {"bidPrice": "100.0", "askPrice": "100.2"}

        async def get_account(self):
            return {"totalWalletBalance": "1000", "availableBalance": "1000"}

        async def get_leverage_bracket_for_notional(self, *, symbol, notional):
            return {"max_leverage": 20}

    class FakeOrderService:
        def __init__(self):
            self.client = PressureEntryIntegrationTests.FakeClient()
            self.execution = None

        async def get_symbol_filters(self, symbol):
            return {"quantity_step": 0.001, "min_quantity": 0.001,
                    "min_notional": 5, "price_tick": 0.01}

        async def execute_protected_demo_order(self, **kwargs):
            self.execution = kwargs
            return {"status": "PROTECTED"}

    class FakeLedger:
        def kill_switch_status(self):
            return {"active": False}

        def get_reservation(self, key):
            return {"idempotency_key": key, "symbol": "TESTUSDT", "side": "BUY",
                    "leverage": 5, "entry_price": 100.2, "filled_quantity": 0.5,
                    "remaining_quantity": 0.5}

    async def test_confirmed_pressure_uses_protected_demo_entry_and_leveraged_roi_geometry(self):
        service = PressureScalperService()
        service.settings = PressureSettings(
            auto_execution_enabled=True, leverage=5, margin_allocation_pct=1,
            stop_loss_roi_pct=1, take_profit_roi_pct=2,
        )
        order_service, ledger = self.FakeOrderService(), self.FakeLedger()
        service.configure_execution(order_service=order_service, risk_ledger=ledger,
                                    storage_ready=True, server_execution_enabled=True)
        await service._enter_position(
            {"symbol": "TESTUSDT", "side": "BUY", "confirmed": True, "observed_at_ms": 1000},
            [],
        )
        call = order_service.execution
        self.assertEqual(call["execution_mode"], "PRESSURE_SCALPER_DEMO")
        self.assertAlmostEqual(call["quantity"], 0.499)
        self.assertAlmostEqual(call["stop_loss_pct"], 0.2)
        self.assertAlmostEqual(call["take_profit_pct"], 0.4)
        self.assertEqual(call["leverage"], 5)
        self.assertEqual(call["limits"].max_risk_per_trade_pct, 0.25)


class BinanceTrailingStopClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_trailing_stop_is_reduce_only_and_verified_acknowledged(self):
        client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
        client.get_position_mode = AsyncMock(return_value={"dualSidePosition": False})
        client._signed_request = AsyncMock(return_value={
            "algoId": 987, "algoType": "CONDITIONAL", "symbol": "BTCUSDT",
            "side": "SELL", "orderType": "TRAILING_STOP_MARKET",
            "algoStatus": "NEW", "clientAlgoId": "pst_test", "reduceOnly": True,
        })
        result = await client.place_trailing_stop_algo(
            symbol="BTCUSDT", side="SELL", quantity=0.01,
            activation_price=101000, callback_rate=0.2, client_algo_id="pst_test",
        )
        self.assertEqual(result["orderId"], 987)
        params = client._signed_request.await_args.args[2]
        self.assertEqual(params["type"], "TRAILING_STOP_MARKET")
        self.assertEqual(params["reduceOnly"], "true")
        self.assertEqual(params["workingType"], "MARK_PRICE")
        self.assertEqual(params["callbackRate"], 0.2)

    async def test_native_trailing_stop_rejects_invalid_callback_rate(self):
        client = BinanceDemoClient(base_url="https://demo-fapi.binance.com")
        client.get_position_mode = AsyncMock(return_value={"dualSidePosition": False})
        with self.assertRaises(BinanceDemoError):
            await client.place_trailing_stop_algo(
                symbol="BTCUSDT", side="SELL", quantity=0.01,
                activation_price=101000, callback_rate=0.05, client_algo_id="pst_test",
            )


if __name__ == "__main__":
    unittest.main()
