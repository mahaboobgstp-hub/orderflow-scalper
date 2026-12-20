from app.research_lab.replay import MarketPoint, first_passage_labels, replay_events


def test_replay_reconstructs_book_and_marks_gap_invalid():
    rows = [
        {"event_type": "SESSION", "payload": {"kind": "SNAPSHOT",
         "bids": [["100", "2"]], "asks": [["101", "3"]]}},
        {"event_type": "DEPTH", "exchange_event_ms": 100,
         "payload": {"b": [["100", "4"]], "a": []}},
        {"event_type": "FEED_GAP", "payload": {"reason": "gap"}},
        {"event_type": "DEPTH", "exchange_event_ms": 200,
         "payload": {"b": [["100", "5"]], "a": []}},
    ]
    points = replay_events(rows)
    assert len(points) == 1
    assert points[0].mid == 100.5
    assert points[0].bid_depth == 400


def test_first_passage_labels_favourable_and_adverse_by_side():
    points = [
        MarketPoint(0, 100, 1, 1, 0),
        MarketPoint(100, 100.2, 1, 1, 0),
        MarketPoint(200, 99.7, 1, 1, 0),
    ]
    assert first_passage_labels(points, 0, "BUY", 10, 20, 1000)["event"] == "FAVOURABLE_FIRST"
    sell_points = [points[0], MarketPoint(100, 99.8, 1, 1, 0)]
    assert first_passage_labels(sell_points, 0, "SELL", 10, 20, 1000)["event"] == "FAVOURABLE_FIRST"


def test_first_passage_censors_unresolved_observation():
    points = [MarketPoint(0, 100, 1, 1, 0), MarketPoint(100, 100.01, 1, 1, 0)]
    result = first_passage_labels(points, 0, "BUY", 100, 100, 1000)
    assert result["event"] == "CENSORED"
    assert result["event_observed"] is False
    assert result["duration_ms"] == 100
