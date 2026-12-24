import tempfile
import unittest
from pathlib import Path
from app.flow_control_scheduler import FlowControlScheduler

class FakeClient:
    def __init__(self,balance): self.balance=balance
    async def get_account(self): return {"totalWalletBalance":str(self.balance)}
class FakeEngine:
    def __init__(self):
        self.running=True; self.watchlist=["BTCUSDT"]; self.margin_usdt=10; self.leverage=5; self.stopped=0; self.started=0
    async def stop(self): self.running=False; self.stopped+=1
    async def start(self,*,margin_usdt,leverage): self.running=True; self.started+=1; return {"running":True}

class FlowControlSchedulerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(); self.path=str(Path(self.temp.name)/"control.sqlite3")
        self.engine=FakeEngine(); self.client=FakeClient(1000)
        self.scheduler=FlowControlScheduler(self.engine,self.client,self.path)
    def tearDown(self): self.temp.cleanup()
    def test_overlapping_windows_are_rejected(self):
        with self.assertRaisesRegex(ValueError,"overlap"):
            self.scheduler.save_schedules([{"id":"a","from":"09:00","to":"11:00","enabled":True},{"id":"b","from":"10:30","to":"12:00","enabled":True}])
    def test_adjacent_windows_are_allowed(self):
        state=self.scheduler.save_schedules([{"id":"a","from":"09:00","to":"11:00","enabled":True},{"id":"b","from":"11:00","to":"12:00","enabled":True}])
        self.assertEqual(len(state["schedules"]),2)
    async def test_capital_drop_latches_halt_and_stops_engine(self):
        await self.scheduler._check_capital(); self.assertEqual(self.scheduler.baseline_balance,1000)
        self.client.balance=799; await self.scheduler._check_capital()
        self.assertTrue(self.scheduler.halted); self.assertEqual(self.scheduler.halt_reason,"CAPITAL_THRESHOLD_DROP")
        self.assertFalse(self.engine.running); self.assertEqual(self.engine.stopped,1)
    async def test_remove_halt_resets_baseline_to_current_wallet(self):
        await self.scheduler._check_capital(); self.client.balance=700; await self.scheduler._check_capital()
        self.client.balance=710; state=await self.scheduler.remove_halt()
        self.assertFalse(state["halted"]); self.assertEqual(state["baseline_balance"],710)

if __name__=="__main__": unittest.main()
