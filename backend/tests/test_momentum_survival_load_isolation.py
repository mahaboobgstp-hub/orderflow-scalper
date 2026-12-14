import asyncio
import time

from app.services.autonomous_paper_runtime import AutonomousPaperRuntime


def make_runtime():
    runtime = object.__new__(AutonomousPaperRuntime)
    runtime._momentum_queue = asyncio.Queue(maxsize=256)
    runtime._momentum_queue_dropped = 0
    runtime._momentum_queue_dropped_by_kind = {
        "observe": 0, "predict": 0, "candidate": 0,
        "stage4_outcome": 0, "unknown": 0,
    }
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
    started = time.perf_counter()

    accepted = sum(
        runtime._enqueue_momentum_event({
            "kind": "candidate", "symbol": f"S{index}USDT",
            "sample_id": f"sample-{index}",
        })
        for index in range(1000)
    )

    elapsed_ms = (time.perf_counter() - started) * 1000
    assert accepted == 256
    assert runtime._momentum_queue.qsize() == 256
    assert runtime._momentum_queue_dropped == 744
    # This is a deterministic local admission microbenchmark, not a production
    # latency certification or a substitute for a Render soak test.
    assert elapsed_ms < 100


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
