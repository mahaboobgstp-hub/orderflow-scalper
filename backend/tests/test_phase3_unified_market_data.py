import asyncio
import pytest
from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder
import unittest
from app.market_data.unified_engine import UnifiedMarketDataEngine
class Tests(unittest.TestCase):
 def setUp(self): self.e=UnifiedMarketDataEngine()
 def test_bybit_snapshot_delta(self):
  s={"topic":"orderbook.50.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT","b":[["100","2"]],"a":[["101","3"]],"u":1}}
  self.e.process("bybit",s); self.assertTrue(self.e.get_book("bybit","BTCUSDT")["synchronized"])
  d={"topic":"orderbook.50.BTCUSDT","type":"delta","data":{"s":"BTCUSDT","b":[["100","0"],["99","4"]],"a":[],"u":2}}
  self.e.process("bybit",d); self.assertEqual(self.e.get_book("bybit","BTCUSDT")["best_bid"],99.0)
 def test_book_storage_is_bounded_to_best_levels(self):
  self.e=UnifiedMarketDataEngine(max_levels=5)
  bids=[[str(price),"1"] for price in range(100,90,-1)]
  asks=[[str(price),"1"] for price in range(101,111)]
  self.e.process("bybit",{"topic":"orderbook.50.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT","b":bids,"a":asks,"u":1}})
  book=self.e.books["bybit:BTCUSDT"]
  self.assertEqual(len(book.bids),5)
  self.assertEqual(len(book.asks),5)
  self.assertEqual(book.best_bid(),100.0)
  self.assertEqual(book.best_ask(),101.0)
 def test_trade(self):
  x=self.e.process("bybit",{"topic":"publicTrade.BTCUSDT","data":[{"s":"BTCUSDT","p":"101","v":"2","S":"Buy"}]})
  self.assertEqual(x["side"],"buy")

 def test_trade_buffer_is_bounded_to_stage3_snapshot_read_limit(self):
  events=[{"s":"BTCUSDT","p":str(100+i/100),"q":"1","S":"Buy","T":1700000000000+i} for i in range(1200)]
  self.e.process("bybit",{"topic":"publicTrade.BTCUSDT","data":events})
  retained=self.e.trades["bybit:BTCUSDT"]
  self.assertEqual(len(retained),self.e.TRADE_BUFFER_LIMIT)
  self.assertEqual(len(self.e.get_recent_trades("bybit","BTCUSDT",5000)),self.e.TRADE_BUFFER_LIMIT)
  self.assertEqual(retained[0].price,100+700/100)

 def test_trade_activity_does_not_refresh_stale_order_book(self):
  snapshot={"topic":"orderbook.50.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT","b":[["100","2"]],"a":[["101","3"]],"u":1}}
  self.e.process("bybit",snapshot)
  book=self.e.books["bybit:BTCUSDT"]
  original_received=book.received_ts
  self.e.process("bybit",{"topic":"publicTrade.BTCUSDT","data":[{"s":"BTCUSDT","p":"101","v":"2","S":"Buy"}]})
  self.assertEqual(book.received_ts,original_received)
  self.assertEqual(len(self.e.get_recent_trades("bybit","BTCUSDT")),1)
 def test_binance_diff_unsynced(self):
  x=self.e.process("binance",{"e":"depthUpdate","s":"BTCUSDT","U":1,"u":2,"b":[["10","1"]],"a":[["11","2"]]})
  self.assertFalse(x["synchronized"])
 def test_status_exposes_live_book_diagnostics(self):
  s={"topic":"orderbook.50.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT","b":[["100","2"],["99","1"]],"a":[["101","3"],["102","2"]],"u":7}}
  self.e.process("bybit",s)
  status=self.e.get_status()
  book=status["books"]["bybit:BTCUSDT"]
  self.assertTrue(book["synchronized"])
  self.assertEqual(book["sequence"],7)
  self.assertEqual(book["best_bid"],100.0)
  self.assertEqual(book["best_ask"],101.0)
  self.assertEqual(book["spread"],1.0)
  self.assertEqual(book["bid_depth_top10"],3.0)
  self.assertEqual(book["ask_depth_top10"],5.0)
  self.assertAlmostEqual(book["imbalance_top10"],-0.25)
  self.assertIsNotNone(book["age_seconds"])
  self.assertEqual(status["exchanges"]["bybit"]["messages_received"],1)
 def test_status_marks_stale_book(self):
  s={"topic":"orderbook.50.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT","b":[["100","1"]],"a":[["101","1"]],"u":1}}
  self.e.process("bybit",s)
  self.e.stale_after_seconds=0
  self.assertTrue(self.e.get_status()["books"]["bybit:BTCUSDT"]["stale"])
 def test_stale(self):
  self.e.process("bybit",{"topic":"orderbook.50.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT","b":[["10","1"]],"a":[["11","1"]]}})
  self.e.stale_after_seconds=0; self.assertTrue(self.e.get_book("bybit","BTCUSDT")["stale"])
 def test_binance_normalized_snapshot_is_synchronized(self):
  s={"topic":"orderbook.BTCUSDT","type":"snapshot","data":{"s":"BTCUSDT","b":[["100","2"],["99","1"]],"a":[["101","3"],["102","2"]],"u":7}}
  self.e.process("binance",s)
  book=self.e.get_book("binance","BTCUSDT")
  self.assertTrue(book["synchronized"])
  self.assertEqual(book["best_bid"],100.0)
  self.assertEqual(book["best_ask"],101.0)
  self.assertEqual(book["spread"],1.0)
  self.assertEqual(book["sequence"],7)
if __name__=="__main__":unittest.main()


def test_depth_event_queue_overflow_fails_closed_for_resynchronization():
    queue = asyncio.Queue(maxsize=1)
    feeder = MultiSymbolOrderBookFeeder(on_book=lambda _book: None)
    feeder._enqueue_depth_event(queue, {"u": 1}, "BTCUSDT")
    with pytest.raises(RuntimeError, match="Depth event backlog exceeded for BTCUSDT; forcing safe resynchronization"):
        feeder._enqueue_depth_event(queue, {"u": 2}, "BTCUSDT")
    assert queue.qsize() == 1
    assert queue.get_nowait() == {"u": 1}
    assert feeder._depth_queue_overflow_count == 1
    assert feeder._last_depth_queue_overflow["symbol"] == "BTCUSDT"
    assert feeder._last_depth_queue_overflow["queue_depth"] == 1
    assert feeder._last_depth_queue_overflow["queue_capacity"] == 1


def test_status_reports_active_depth_queue_pressure():
    feeder = MultiSymbolOrderBookFeeder(on_book=lambda _book: None)
    queue = asyncio.Queue(maxsize=128)
    queue.put_nowait({"u": 1})
    feeder._depth_queues["BTCUSDT"] = queue

    diagnostics = feeder.status()["depth_queue_diagnostics"]
    assert diagnostics["active_queue_count"] == 1
    assert diagnostics["total_depth"] == 1
    assert diagnostics["total_capacity"] == 128
    assert diagnostics["max_queue_depth"] == 1
    assert diagnostics["overflow_count"] == 0


def test_binance_stream_exposes_sequence_verified_readiness_event():
    from app.market_data.backend_stream import BinanceOrderBookStream

    stream = BinanceOrderBookStream(symbol="BTCUSDT")
    assert not stream._synchronized_event.is_set()

    stream._record_connection_success()
    # The readiness waiter validates that a real REST snapshot supplied an ID.
    stream.last_update_id = 100
    stream._record_synchronized()
    assert stream._synchronized_event.is_set()

    async def wait_for_ready():
        await stream.wait_until_synchronized(timeout=0.1)

    asyncio.run(wait_for_ready())
    stream._record_disconnect("test_disconnect")
    assert not stream._synchronized_event.is_set()

    async def wait_after_disconnect():
        with pytest.raises(asyncio.TimeoutError):
            await stream.wait_until_synchronized(timeout=0.01)

    asyncio.run(wait_after_disconnect())


def test_binance_stream_readiness_rejects_missing_snapshot_update_id():
    from app.market_data.backend_stream import BinanceOrderBookStream

    stream = BinanceOrderBookStream(symbol="XRPUSDT")
    stream._record_connection_success()
    stream._record_synchronized()
    assert stream._synchronized_event.is_set()

    async def wait_for_invalid_ready_state():
        with pytest.raises(RuntimeError, match="lost synchronization during bootstrap"):
            await stream.wait_until_synchronized(timeout=0.1)

    asyncio.run(wait_for_invalid_ready_state())


def test_binance_stream_subscription_resets_previous_readiness():
    from app.market_data.backend_stream import BinanceOrderBookStream

    stream = BinanceOrderBookStream(symbol="ETHUSDT")
    stream._record_connection_success()
    stream._record_synchronized()
    assert stream._synchronized_event.is_set()

    connection_count = stream.successful_connection_count
    reconnect_count = stream.reconnect_count
    stream._record_subscription_success()
    assert stream.connected
    assert not stream.synchronized
    assert not stream._synchronized_event.is_set()
    assert stream.last_book_update_at is None
    assert stream.last_event_at is None
    assert stream.last_depth_event_at is None
    assert stream.last_depth_final_update_id is None
    # A SUBSCRIBE acknowledgement does not represent a new WebSocket connection.
    assert stream.successful_connection_count == connection_count
    assert stream.reconnect_count == reconnect_count


def test_bootstrap_batches_are_sorted_unique_and_bounded():
    symbols = ["XRPUSDT", "BTCUSDT", "ETHUSDT", "BTCUSDT", "SOLUSDT"]
    batches = list(MultiSymbolOrderBookFeeder._bootstrap_batches(symbols, batch_size=1))
    assert batches == [["BTCUSDT"], ["ETHUSDT"], ["SOLUSDT"], ["XRPUSDT"]]
    assert all(len(batch) == 1 for batch in batches)
    assert list(MultiSymbolOrderBookFeeder._bootstrap_batches(symbols, batch_size=2)) == [
        ["BTCUSDT", "ETHUSDT"], ["SOLUSDT", "XRPUSDT"]
    ]
    assert list(MultiSymbolOrderBookFeeder._bootstrap_batches(symbols)) == [
        ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"]
    ]


def test_set_symbols_preserves_full_742_symbol_universe_and_queues_membership_delta():
    async def scenario():
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda _book: None)

        async def hold_group(_group_id, _symbols, stop_event, _update_queue):
            await stop_event.wait()

        feeder._run_group_forever = hold_group
        symbols = [f"COIN{i:03d}USDT" for i in range(742)]

        first = await feeder.set_symbols(symbols)
        assert len(first["requested"]) == 742
        assert len(first["active"]) == 742
        assert feeder.max_symbols is None
        assert len(feeder.streams) == 742

        reduced = symbols[:-1]
        second = await feeder.set_symbols(reduced)
        assert len(second["requested"]) == 741
        assert symbols[-1] in second["stopped"]
        assert symbols[-1] not in feeder.streams

        await feeder.stop()

    asyncio.run(scenario())



def test_external_depth_consumer_bridges_snapshot_before_publishing_fresh_book():
    from app.market_data.backend_stream import BinanceOrderBookStream

    async def scenario():
        published = []
        stream = BinanceOrderBookStream(symbol="BTCUSDT", on_book=published.append)
        stream._record_connection_success()
        async def snapshot():
            return {
                "lastUpdateId": 100,
                "bids": [["100", "2"]],
                "asks": [["101", "3"]],
            }
        stream._fetch_snapshot = snapshot
        queue = asyncio.Queue(maxsize=8)
        # The first event overlaps the REST snapshot and advances its sequence.
        queue.put_nowait({
            "U": 99, "u": 101, "pu": 100,
            "b": [["100", "4"]], "a": [],
        })
        consumer = asyncio.create_task(stream.consume_external_events(queue))
        try:
            await asyncio.wait_for(stream._synchronized_event.wait(), timeout=1.0)
            assert stream.synchronized
            assert stream.last_update_id == 101
            assert published
            assert published[-1]["last_update_id"] == 101

            # Subsequent events must preserve Binance pu continuity.
            queue.put_nowait({
                "U": 102, "u": 102, "pu": 101,
                "b": [["99", "5"]], "a": [],
            })
            for _ in range(20):
                if stream.last_update_id == 102:
                    break
                await asyncio.sleep(0)
            assert stream.last_update_id == 102
            assert stream.bids[99.0] == 5.0
        finally:
            consumer.cancel()
            await asyncio.gather(consumer, return_exceptions=True)
            await stream.stop()

    asyncio.run(scenario())
