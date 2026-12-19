import asyncio
import time

import pytest

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


def make_runtime():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime._momentum_queue = asyncio.Queue(maxsize=256)
    runtime._momentum_outcome_queue = asyncio.Queue(maxsize=512)
    runtime._momentum_outcome_dropped = 0
    runtime._momentum_outcome_persisted = 0
    runtime._momentum_outcome_failures = 0
    runtime._momentum_queue_dropped = 0
    runtime._momentum_queue_dropped_by_kind = {
        "observe": 0, "predict": 0, "candidate": 0,
        "stage4_outcome": 0, "unknown": 0,
    }
    runtime._momentum_outcome_queue = asyncio.Queue(maxsize=512)
    runtime._momentum_outcome_dropped = 0
    runtime._momentum_outcome_persisted = 0
    runtime._momentum_outcome_failures = 0
    return runtime


def test_low_priority_research_events_are_shed_before_reserved_audit_capacity():
    runtime = make_runtime()

    for index in range(192):
        assert runtime._enqueue_momentum_event({
            "kind": "observe", "symbol": f"S{index}USDT",
        })

    # 75% occupancy is the hard admission threshold for high-frequency work.
    assert runtime._momentum_queue.qsize() == 192
    assert runtime._enqueue_momentum_event({
        "kind": "predict", "symbol": "BTCUSDT",
    }) is False

    # Candidate and Stage 4 outcome events may use the reserved final quarter.
    assert runtime._enqueue_momentum_event({
        "kind": "candidate", "symbol": "ETHUSDT", "sample_id": "sample-1",
    }) is True
    assert runtime._enqueue_momentum_event({
        "kind": "stage4_outcome", "sample_id": "sample-1", "status": "FILLED",
    }) is True
    assert runtime._momentum_queue.qsize() == 194
    assert runtime._momentum_queue_dropped == 1
    assert runtime._momentum_queue_dropped_by_kind["predict"] == 1


def test_shadow_queue_is_hard_bounded_and_admission_never_waits():
    runtime = make_runtime()
    accepted = sum(
        runtime._enqueue_momentum_event({
            "kind": "candidate", "symbol": f"S{index}USDT",
            "sample_id": f"sample-{index}",
        })
        for index in range(1000)
    )

    assert accepted == 256
    assert runtime._momentum_queue.qsize() == 256
    assert runtime._momentum_queue_dropped == 744


def test_research_admission_does_not_mutate_execution_or_risk_state():
    runtime = make_runtime()
    runtime.execution_state_sentinel = {"active": True, "risk_halt": False}

    for index in range(1000):
        runtime._enqueue_momentum_event({
            "kind": "observe", "symbol": f"S{index}USDT",
        })

    assert runtime.execution_state_sentinel == {"active": True, "risk_halt": False}
    assert not hasattr(runtime, "_execution_queue")
    assert not hasattr(runtime, "risk_engine")



@pytest.mark.asyncio
async def test_stage4_execution_completes_when_research_queue_is_saturated():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime._running = True
    runtime.config = {}
    runtime._execution_queue = asyncio.Queue(maxsize=2)
    runtime._momentum_queue = asyncio.Queue(maxsize=256)
    runtime._momentum_outcome_queue = asyncio.Queue(maxsize=512)
    runtime._momentum_outcome_dropped = 0
    runtime._momentum_outcome_persisted = 0
    runtime._momentum_outcome_failures = 0
    runtime._momentum_queue_dropped = 0
    runtime._momentum_queue_dropped_by_kind = {
        "observe": 0, "predict": 0, "candidate": 0,
        "stage4_outcome": 0, "unknown": 0,
    }
    runtime._stage4_worker_runtime = {}
    runtime._execution_symbols_inflight = {"BTCUSDT"}
    runtime._last_demo_attempt_by_symbol = {}
    runtime._last_decisions_by_symbol = {}
    runtime._decisions = []
    runtime._queue_decision_persistence = lambda rows: None

    for index in range(256):
        runtime._momentum_queue.put_nowait({
            "kind": "candidate", "sample_id": f"queued-{index}",
        })

    async def execute(candidate, config):
        runtime._running = False
        return {"status": "FILLED", "reason": "test callback"}

    runtime.demo_execution_callback = execute
    runtime.repository = None
    candidate = {
        "symbol": "BTCUSDT",
        "expires_at_ms": int(time.time() * 1000) + 5000,
        "momentum_sample_id": "sample-stage4",
    }
    result = {}
    runtime._execution_queue.put_nowait({
        "symbol": "BTCUSDT",
        "candidate": candidate,
        "result": result,
        "enqueued_at_ms": int(time.time() * 1000),
        "enqueued_monotonic_ns": time.perf_counter_ns(),
    })

    await asyncio.wait_for(runtime._execution_worker(0), timeout=1)

    assert result["demo_execution"]["status"] == "FILLED"
    assert runtime._execution_queue.qsize() == 0
    assert runtime._momentum_queue.qsize() == 256
    assert runtime._momentum_outcome_queue.qsize() == 1
    assert runtime._momentum_outcome_queue.get_nowait()["sample_id"] == "sample-stage4"
    assert runtime._momentum_queue_dropped_by_kind["stage4_outcome"] == 0
    assert "BTCUSDT" not in runtime._execution_symbols_inflight



def test_runtime_research_compute_uses_a_dedicated_single_thread_executor():
    runtime = AutonomousPaperRuntime(
        scanner=None, paper_engine=None, config={}, watchlist=[],
    )
    try:
        assert runtime._momentum_executor is not None
        assert runtime._momentum_executor._max_workers == 1
    finally:
        runtime._momentum_executor.shutdown(wait=True, cancel_futures=True)


def test_research_executor_shutdown_is_idempotent_and_recreated_for_next_session():
    runtime = AutonomousPaperRuntime(
        scanner=None, paper_engine=None, config={}, watchlist=[],
    )
    first = runtime._momentum_executor
    runtime._shutdown_momentum_executor()
    assert runtime._momentum_executor_closed is True
    runtime._shutdown_momentum_executor()  # repeated stop is safe
    runtime._ensure_momentum_executor()
    assert runtime._momentum_executor_closed is False
    assert runtime._momentum_executor is not first
    runtime._shutdown_momentum_executor()


@pytest.mark.asyncio
async def test_stop_closes_research_executor_without_touching_execution_state():
    runtime = AutonomousPaperRuntime(
        scanner=None, paper_engine=None, config={}, watchlist=[],
    )
    runtime._running = False
    runtime._paused = False
    runtime._run_deadline_monotonic = None
    runtime._run_expires_at = None
    runtime._run_remaining_seconds = 0.0
    runtime._stop_reason = None
    runtime._task = None
    runtime._stage_task = None
    runtime._stage3_event_task = None
    runtime._momentum_worker_task = None
    runtime._execution_worker_tasks = []
    runtime._execution_worker_task = None
    runtime._execution_symbols_inflight = set()
    runtime._execution_queue = asyncio.Queue()
    runtime._stage4_worker_runtime = {}
    runtime._execution_symbols_inflight = set()
    runtime._last_decisions_by_symbol = {}
    runtime._decisions = []
    runtime._queue_decision_persistence = lambda rows: None
    runtime._momentum_queue = asyncio.Queue(maxsize=256)
    runtime._execution_state_sentinel = {"position": "UNCHANGED", "risk_halt": False}

    await runtime.stop()

    assert runtime._momentum_executor_closed is True
    assert runtime._execution_state_sentinel == {
        "position": "UNCHANGED", "risk_halt": False,
    }


@pytest.mark.asyncio
async def test_stage4_outcome_uses_independent_audit_lane_when_research_queue_is_full():
    runtime = make_runtime()
    for index in range(runtime._momentum_queue.maxsize):
        runtime._momentum_queue.put_nowait({"kind": "candidate", "sample_id": str(index)})

    assert runtime._enqueue_momentum_outcome({
        "sample_id": "stage4-sample",
        "status": "FILLED",
        "outcome": {"execution_ms": 12.5},
    }) is True
    assert runtime._momentum_queue.qsize() == runtime._momentum_queue.maxsize
    assert runtime._momentum_outcome_queue.qsize() == 1
    assert runtime._momentum_outcome_dropped == 0

    class Repository:
        def __init__(self):
            self.saved = []
            self.outbox = []
            self.delivered = []

        async def load_pending_momentum_survival_stage4_outcomes(self, limit=100):
            return []

        async def enqueue_momentum_survival_stage4_outcome(self, item):
            self.outbox.append(item)
            return True

        async def update_momentum_survival_stage4_outcome(self, sample_id, status, outcome):
            self.saved.append((sample_id, status, outcome))
            return True

        async def mark_momentum_survival_stage4_outcome_delivered(self, sample_id):
            self.delivered.append(sample_id)
            return True

    runtime.repository = Repository()
    runtime._running = True
    task = asyncio.create_task(runtime._momentum_outcome_worker())
    await asyncio.wait_for(runtime._momentum_outcome_queue.join(), timeout=1)
    runtime._running = False
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert runtime.repository.saved == [
        ("stage4-sample", "FILLED", {"execution_ms": 12.5}),
    ]
    assert runtime.repository.outbox[0]["sample_id"] == "stage4-sample"
    assert runtime.repository.delivered == ["stage4-sample"]
    assert runtime._momentum_outcome_persisted == 1
