from datetime import datetime

import pytest

from emberwatch.deploy_diff.suggest import Candidate, pick_spaced
from emberwatch.deploy_diff.windows import (
    DiffResult,
    TemplateWindowCount,
    WindowSpec,
    classify,
    truncate_to_minute,
)

START = datetime(2008, 11, 10, 20, 0)
EARLY = datetime(2008, 11, 9, 20, 0)


def row(t, before, after, is_error=True, first=START):
    return TemplateWindowCount(t, f"template {t}", is_error, before, after, first)


def by_id(changes):
    return {c.template_id: c for c in changes}


def test_new_vanished_and_spike():
    rows = [
        row(1, 1000, 1000, is_error=False),  # steady
        row(2, 0, 5),  # new
        row(3, 7, 0),  # vanished
        row(4, 10, 40),  # share grows about x4 with 40 lines after: spike
    ]
    changes = by_id(classify(rows, START))
    assert set(changes) == {2, 3, 4}
    assert changes[2].change == "new" and changes[2].ratio is None
    assert changes[3].change == "vanished"
    assert changes[4].change == "spike" and changes[4].ratio == pytest.approx(
        (40 / 1045) / (10 / 1017)
    )


def test_spike_needs_the_minimum_count():
    rows = [row(1, 1000, 1000, is_error=False), row(2, 1, 9)]
    assert classify(rows, START, spike_ratio=3, min_count=10) == []
    assert by_id(classify(rows, START, spike_ratio=3, min_count=5))[2].change == "spike"


def test_spike_limits_are_included():
    """Exactly spike_ratio times the share and exactly min_count lines is a spike; one line
    less is not. A share that does not grow never is one, however many lines it has."""
    rows = [row(1, 90, 70, is_error=False), row(2, 10, 30)]  # 10% of 100 lines to 30% of 100
    assert by_id(classify(rows, START, spike_ratio=3, min_count=30))[2].change == "spike"
    assert classify(rows, START, spike_ratio=3, min_count=31) == []
    assert classify(rows, START, spike_ratio=3.01, min_count=30) == []


def test_shares_and_error_filter_of_a_result():
    rows = [row(1, 90, 0, is_error=False), row(2, 10, 0), row(3, 0, 4)]
    changes = classify(rows, START)
    window = WindowSpec(START, 1, 1)
    r = DiffResult(window, 100, 4, 10, 4, changes, 3.0, 10)
    assert (r.error_share_before, r.error_share_after) == (0.1, 1.0)
    assert [c.template_id for c in r.selected()] == [3, 2]
    assert [c.template_id for c in r.selected(errors_only=False)] == [3, 2, 1]
    vanished = by_id(changes)[2]
    assert (vanished.share_before, vanished.share_after, vanished.ratio) == (0.1, 0.0, 0.0)
    nothing = DiffResult(window, 0, 0, 0, 0, [], 3.0, 10)  # no division by zero
    assert nothing.error_share_before == nothing.error_share_after == 0.0
    assert classify([row(1, 0, 0)], START) == []


def test_spike_uses_shares_not_counts():
    # Traffic triples after the deploy: every count triples, but no share changes.
    rows = [row(1, 900, 2700, is_error=False), row(2, 100, 300)]
    assert classify(rows, START, spike_ratio=2) == []


def test_new_template_seen_earlier_in_the_log():
    rows = [row(1, 10, 10, is_error=False), row(2, 0, 3, first=EARLY), row(3, 0, 3)]
    rows.append(row(4, 0, 3, first=datetime(2008, 11, 10, 19, 0)))  # in the window's first minute
    changes = by_id(classify(rows, datetime(2008, 11, 10, 19, 0)))
    assert changes[2].seen_earlier is True
    assert changes[3].seen_earlier is False and changes[4].seen_earlier is False


def test_order_is_new_then_spike_then_vanished_errors_first():
    rows = [
        row(1, 1000, 1000, is_error=False),
        row(2, 5, 0),
        row(3, 0, 2, is_error=False),
        row(4, 0, 9),
        row(5, 10, 100),
    ]
    order = [(c.change, c.template_id) for c in classify(rows, START)]
    assert order == [("new", 4), ("new", 3), ("spike", 5), ("vanished", 2)]


def test_invalid_thresholds_are_rejected():
    with pytest.raises(ValueError):
        classify([], START, spike_ratio=1)
    with pytest.raises(ValueError):
        classify([], START, min_count=0)


def test_window_bounds_and_whole_minutes():
    w = WindowSpec(datetime(2008, 11, 10, 21, 0), 30, 90)
    assert w.start == datetime(2008, 11, 10, 20, 30)
    assert w.end == datetime(2008, 11, 10, 22, 30)
    assert truncate_to_minute(datetime(2008, 11, 10, 21, 0, 45)) == w.at
    with pytest.raises(ValueError):
        WindowSpec(datetime(2008, 11, 10, 21, 0, 45))
    with pytest.raises(ValueError):
        WindowSpec(w.at, 0, 60)
    with pytest.raises(ValueError):
        WindowSpec(w.at, 60, 0)
    assert WindowSpec(w.at, 1, 1).end == datetime(2008, 11, 10, 21, 1)
    with pytest.raises(ValueError, match="beyond the years"):
        WindowSpec(datetime(9999, 12, 31, 23, 59), 1, 1)


def cand(minute, eb, ea, lines=1000):
    return Candidate(datetime(2008, 11, 10, 0, minute), lines, eb, lines, ea)


def test_pick_spaced_keeps_one_minute_per_incident():
    cands = [cand(0, 0, 100), cand(1, 0, 110), cand(10, 0, 90), cand(30, 0, 50), cand(59, 0, 10)]
    picked = pick_spaced(cands, top=5, min_gap_minutes=20)
    assert [c.at.minute for c in picked] == [1, 30, 59]
    assert len(pick_spaced(cands, top=2, min_gap_minutes=20)) == 2
    # Exactly the gap apart is far enough, before and after the first pick.
    row_of_three = [cand(10, 0, 20), cand(30, 0, 90), cand(50, 0, 30)]
    assert [c.at.minute for c in pick_spaced(row_of_three, 5, 20)] == [30, 50, 10]
    assert [c.at.minute for c in pick_spaced(row_of_three, 5, 21)] == [30]


def test_pick_spaced_ignores_falling_error_share():
    cands = [cand(0, 50, 10), cand(15, 20, 20), cand(30, 10, 20)]  # falls, stays, rises
    picked = pick_spaced(cands, top=5, min_gap_minutes=1)
    assert [c.at.minute for c in picked] == [30]
