from app.research_lab.candidate_models import (
    ExponentialHawkes,
    depth_imbalance,
    kaplan_meier,
    ofi_best_level,
    queue_depletion_time,
    transition_matrix,
)


def test_kaplan_meier_handles_right_censoring():
    curve = kaplan_meier([(1, True), (2, False), (3, True)])
    assert [point.time for point in curve] == [1.0, 3.0]
    assert curve[0].survival == 2 / 3
    assert curve[1].survival == 0.0
    assert curve[0].censored == 0


def test_depth_imbalance_is_normalized_and_weighted():
    assert depth_imbalance([8, 2], [2, 8]) == 0.0
    assert depth_imbalance([10, 0], [0, 10], [1, 0.5]) > 0


def test_queue_depletion_respects_replenishment():
    assert queue_depletion_time(100, 30, 5, 10) == 4.0
    assert queue_depletion_time(100, 5, 0, 10) is None
    assert queue_depletion_time(0, 0) == 0.0


def test_hawkes_intensity_jumps_then_decays():
    model = ExponentialHawkes(baseline=2, jump=3, decay=1)
    assert model.advance(0, event=True) == 5
    value = model.advance(1)
    assert 2 < value < 5


def test_markov_transition_matrix_row_normalization():
    matrix = transition_matrix([[2, 2], [0, 0]])
    assert matrix == [[0.5, 0.5], [0.0, 0.0]]


def test_best_level_ofi_directional_contribution():
    previous = {"bid_price": 100, "bid_qty": 5, "ask_price": 101, "ask_qty": 4}
    current = {"bid_price": 100, "bid_qty": 8, "ask_price": 101, "ask_qty": 4}
    assert ofi_best_level(previous, current) == 3.0
