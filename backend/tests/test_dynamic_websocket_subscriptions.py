import asyncio
import unittest

from app.market_data.multi_symbol_feeder import MultiSymbolOrderBookFeeder


class DynamicSubscriptionMembershipTests(unittest.IsolatedAsyncioTestCase):
    async def test_membership_delta_is_queued_without_restarting_group_task(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        second = next(
            f"COIN{i}USDT" for i in range(10000)
            if feeder._group_for_symbol(f"COIN{i}USDT") == group_id
        )
        received = asyncio.Queue()
        started = asyncio.Event()

        async def fake_group_runner(group, symbols, stop_event, update_queue):
            started.set()
            await received.put((group, symbols))
            while not stop_event.is_set():
                update = await update_queue.get()
                await received.put((group, update))

        feeder._run_group_forever = fake_group_runner
        await feeder.set_symbols([first])
        task_before = feeder._group_tasks[group_id]
        await started.wait()
        await feeder.set_symbols([first, second])
        task_after = feeder._group_tasks[group_id]

        self.assertIs(task_before, task_after)
        self.assertFalse(task_after.cancelled())
        update = await asyncio.wait_for(received.get(), timeout=1)
        self.assertEqual(update, (group_id, [first, second]))
        self.assertEqual(set(feeder.streams), {first, second})
        await feeder.stop()

    async def test_removing_last_symbol_stops_only_its_group(self):
        feeder = MultiSymbolOrderBookFeeder(on_book=lambda book: None)
        first = "BTCUSDT"
        group_id = feeder._group_for_symbol(first)
        started = asyncio.Event()

        async def fake_group_runner(group, symbols, stop_event, update_queue):
            started.set()
            await stop_event.wait()

        feeder._run_group_forever = fake_group_runner
        await feeder.set_symbols([first])
        task = feeder._group_tasks[group_id]
        await started.wait()
        result = await feeder.set_symbols([])
        self.assertTrue(task.done())
        self.assertEqual(result["stopped"], [first])
        self.assertNotIn(group_id, feeder._group_tasks)
        self.assertNotIn(first, feeder.streams)


if __name__ == "__main__":
    unittest.main()
