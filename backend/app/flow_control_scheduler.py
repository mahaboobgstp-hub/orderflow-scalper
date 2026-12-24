from __future__ import annotations
import asyncio, json, logging, sqlite3
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

log=logging.getLogger(__name__)
IST=ZoneInfo("Asia/Kolkata")

class FlowControlScheduler:
    def __init__(self, engine, client, db_path, execution_enabled=True):
        self.engine=engine; self.client=client; self.path=str(db_path); self.execution_enabled=bool(execution_enabled)
        Path(self.path).expanduser().parent.mkdir(parents=True,exist_ok=True)
        self.lock=asyncio.Lock(); self.task=None; self.schedules=[]
        self.threshold_pct=20.0; self.baseline_balance=None; self.current_balance=None
        self.halted=False; self.halt_reason=None; self.last_error=None
        with sqlite3.connect(self.path) as db:
            db.execute("CREATE TABLE IF NOT EXISTS flow_control_state (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            row=db.execute("SELECT value FROM flow_control_state WHERE key='config'").fetchone()
        if row:
            try:
                data=json.loads(row[0]); self.schedules=data.get("schedules",[])
                self.threshold_pct=float(data.get("threshold_pct",20))
                self.baseline_balance=data.get("baseline_balance")
                self.halted=bool(data.get("halted",False)); self.halt_reason=data.get("halt_reason")
            except Exception: log.exception("Invalid saved Flow control config; defaults loaded")
    def _save(self):
        data={"schedules":self.schedules,"threshold_pct":self.threshold_pct,
              "baseline_balance":self.baseline_balance,"halted":self.halted,"halt_reason":self.halt_reason}
        with sqlite3.connect(self.path) as db:
            db.execute("INSERT INTO flow_control_state(key,value) VALUES('config',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(json.dumps(data),))
    @staticmethod
    def _minutes(value):
        try:
            h,m=map(int,str(value).split(":"))
            if not (0<=h<=23 and 0<=m<=59): raise ValueError()
            return h*60+m
        except Exception: raise ValueError("Schedule times must use HH:MM in 24-hour format.")
    @classmethod
    def validate_schedules(cls, schedules):
        if not isinstance(schedules,list) or len(schedules)>24: raise ValueError("Add between 1 and 24 schedule windows.")
        normalized=[]
        for item in schedules:
            start=str(item.get("from","")); end=str(item.get("to",""))
            a,b=cls._minutes(start),cls._minutes(end)
            if a==b: raise ValueError("A schedule must have a non-zero duration.")
            if b<a: raise ValueError("Overnight schedules are not supported. Split them at midnight.")
            normalized.append({"id":str(item.get("id") or f"schedule-{len(normalized)+1}"),"from":start,"to":end,"enabled":bool(item.get("enabled",True))})
        active=sorted((cls._minutes(x["from"]),cls._minutes(x["to"]),x["id"]) for x in normalized if x["enabled"])
        for prev,nxt in zip(active,active[1:]):
            if nxt[0] < prev[1]: raise ValueError(f"Schedules {prev[2]} and {nxt[2]} overlap.")
        return normalized
    def save_schedules(self, schedules):
        self.schedules=self.validate_schedules(schedules); self._save(); return self.status()
    def configure_threshold(self, threshold_pct):
        value=float(threshold_pct)
        if not 1<=value<=90: raise ValueError("Capital halt threshold must be between 1% and 90%.")
        self.threshold_pct=value; self._save(); return self.status()
    async def remove_halt(self):
        account=await self.client.get_account()
        balance=float(account.get("totalWalletBalance") or 0)
        if balance<=0: raise RuntimeError("Cannot clear the halt because Binance Demo wallet balance is unavailable.")
        self.current_balance=balance; self.baseline_balance=balance
        self.halted=False; self.halt_reason=None; self._save()
        return self.status()
    async def verify_capital(self):
        async with self.lock:
            await self._check_capital()
            return self.status()
    async def _check_capital(self):
        account=await self.client.get_account()
        balance=float(account.get("totalWalletBalance") or 0)
        if balance<=0: raise RuntimeError("Binance Demo wallet balance unavailable.")
        self.current_balance=balance
        if self.baseline_balance is None:
            self.baseline_balance=balance; self._save()
        floor=self.baseline_balance*(1-self.threshold_pct/100)
        if not self.halted and balance<=floor:
            self.halted=True; self.halt_reason="CAPITAL_THRESHOLD_DROP"; self._save()
            log.critical("FLOW_ENGINE_HALTED_CAPITAL_THRESHOLD baseline=%.8f current=%.8f threshold_pct=%.2f",self.baseline_balance,balance,self.threshold_pct)
            if self.engine.running: await self.engine.stop()
    def _schedule_should_run(self, now):
        minute=now.hour*60+now.minute
        return any(x["enabled"] and self._minutes(x["from"])<=minute<self._minutes(x["to"]) for x in self.schedules)
    async def tick(self):
        async with self.lock:
            await self._check_capital()
            if self.halted:
                if self.engine.running: await self.engine.stop()
                return
            if not any(x["enabled"] for x in self.schedules): return
            should=self._schedule_should_run(datetime.now(IST))
            if should and not self.engine.running:
                if not self.execution_enabled:
                    log.warning("FLOW_SCHEDULE_START_SKIPPED execution_disabled"); return
                if not self.engine.watchlist:
                    log.warning("FLOW_SCHEDULE_START_SKIPPED empty_watchlist"); return
                await self.engine.start(margin_usdt=float(self.engine.margin_usdt),leverage=int(self.engine.leverage))
                log.info("FLOW_SCHEDULE_ENGINE_STARTED")
            elif not should and self.engine.running:
                await self.engine.stop(); log.info("FLOW_SCHEDULE_ENGINE_STOPPED")
    async def run(self):
        while True:
            try: await self.tick(); self.last_error=None
            except asyncio.CancelledError: raise
            except Exception as exc:
                self.last_error=f"{type(exc).__name__}: {str(exc)[:180]}"
                log.exception("FLOW_CONTROL_SCHEDULER_TICK_FAILED")
            await asyncio.sleep(5)
    def start(self):
        if self.task is None or self.task.done(): self.task=asyncio.create_task(self.run(),name="flow-control-scheduler")
    async def stop(self):
        if self.task:
            self.task.cancel()
            try: await self.task
            except asyncio.CancelledError: pass
            self.task=None
    def status(self):
        now=datetime.now(IST)
        return {"timezone":"Asia/Kolkata","schedules":self.schedules,"running":bool(self.engine.running),
          "halted":self.halted,"halt_reason":self.halt_reason,"threshold_pct":self.threshold_pct,
          "baseline_balance":self.baseline_balance,"current_balance":self.current_balance,
          "halt_balance":None if self.baseline_balance is None else self.baseline_balance*(1-self.threshold_pct/100),
          "active_schedule":next((x["id"] for x in self.schedules if x["enabled"] and self._minutes(x["from"])<=now.hour*60+now.minute<self._minutes(x["to"])),None),
          "last_error":self.last_error}
