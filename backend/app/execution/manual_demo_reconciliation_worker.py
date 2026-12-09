import asyncio
import logging

logger = logging.getLogger("orderflow-scalper.manual-demo-reconciliation")


class ManualDemoReconciliationWorker:
    """Periodic, order-specific recovery for persisted Manual Demo reservations."""

    RETRY_DELAYS = (5, 10, 20, 30)

    def __init__(self, *, order_service, interval_seconds: int = 30):
        self.order_service = order_service
        self.interval_seconds = max(5, int(interval_seconds))
        self._stop = asyncio.Event()
        self._task = None
        self.last_result = None
        self.last_error = None

    async def start(self):
        if self._task and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(
            self.run(), name="manual-demo-reservation-reconciliation"
        )

    async def stop(self):
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def run(self):
        retry_index = 0
        while not self._stop.is_set():
            try:
                self.last_result = await self.order_service.reconcile_all_manual_demo_reservations()
                self.last_error = None
                if self.last_result.get("complete") is True:
                    retry_index = 0
                    delay = self.interval_seconds
                else:
                    delay = self.RETRY_DELAYS[retry_index]
                    retry_index = min(retry_index + 1, len(self.RETRY_DELAYS) - 1)
                    logger.warning(
                        "Manual Demo reconciliation has unresolved reservations: %s",
                        self.last_result.get("failures", []),
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = type(exc).__name__
                delay = self.RETRY_DELAYS[retry_index]
                retry_index = min(retry_index + 1, len(self.RETRY_DELAYS) - 1)
                logger.exception("Manual Demo reconciliation cycle failed")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass

    def status(self):
        return {
            "mode": "MANUAL_DEMO_ONLY",
            "running": bool(self._task and not self._task.done()),
            "retry_delays_seconds": list(self.RETRY_DELAYS),
            "last_result": self.last_result,
            "last_error": self.last_error,
        }
