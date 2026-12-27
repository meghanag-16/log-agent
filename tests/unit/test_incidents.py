"""Which time windows become incidents, how they are grouped, and how severe they are."""

from collections import Counter
from datetime import datetime, timedelta

import pytest

from emberwatch.detection.evaluation import evaluate_size
from emberwatch.detection.incidents import find_incidents
from emberwatch.pipeline.analysis import Pattern
from emberwatch.pipeline.windows import Window

START = datetime(2005, 6, 3, 15, 0)
NORMAL, DISK, LINK = 1, 2, 3  # pattern ids


def _window(minute, normal=100, fatal=0, timed=True, **errors):
    """A window at a minute; disk= and link= are error lines of those patterns."""
    counts = Counter({NORMAL: normal})
    errs = Counter({{"disk": DISK, "link": LINK}[k]: n for k, n in errors.items()})
    counts.update(errs)
    return Window(
        START + timedelta(minutes=minute) if timed else None, minute * 1000, minute * 1000 + 999,
        n_lines=counts.total(), n_errors=errs.total(), n_fatal=fatal, counts=counts, errors=errs,
    )  # fmt: skip


def _found(windows, minutes=1):
    return [(i.severity, i.start and (i.start - START).seconds // 60) for i in
            find_incidents(windows, minutes)]  # fmt: skip


def test_new_pattern_then_the_same_rate_is_one_incident():
    windows = [_window(m, disk=5 if m >= 20 else 0) for m in range(50)]
    for w in windows:
        w.errors = +w.errors
    [incident] = find_incidents(windows)
    assert (incident.severity, incident.new, incident.spike) == ("medium", [DISK], [])
    assert incident.start == START + timedelta(minutes=20) and incident.n_windows == 1


def test_spike_needs_enough_lines_and_a_larger_share_of_the_log():
    base = [_window(m, disk=4) for m in range(30)]  # an incident at minute 0: a new pattern
    assert ("medium", 30) in _found([*base, _window(30, disk=14)])
    assert len(find_incidents([*base, _window(30, disk=11)])) == 1  # only "new" at the start
    # Three times the lines in a minute that is three times as busy is not a spike.
    assert len(find_incidents([*base, _window(30, normal=300, disk=14)])) == 1
    few = [_window(m, disk=1) for m in range(30)]
    assert len(find_incidents([*few, _window(30, disk=9)])) == 1  # below SPIKE_MIN


def test_severity_order_and_grouping():
    windows = [_window(m, disk=4) for m in range(30)]
    windows += [_window(60, disk=40, fatal=40)]  # FATAL and a spike
    windows += [_window(90, link=1, fatal=1), _window(100, link=1, fatal=1)]  # 10 minutes apart
    windows += [_window(111, link=1, fatal=1)]  # 11 minutes later: another one
    assert _found(windows) == [("critical", 60), ("high", 90), ("high", 111), ("medium", 0)]
    first, second = find_incidents(windows)[:2]
    assert (first.number, second.number, second.n_windows) == (1, 2, 2)
    # The pattern that made it an incident comes before a more frequent one.
    both = [_window(m, disk=40) for m in range(30)] + [_window(30, disk=40, link=1)]
    assert next(i for i in find_incidents(both) if i.start.minute == 30).patterns == [LINK, DISK]


def test_window_with_a_strange_mix_is_an_incident_without_errors():
    windows = [_window(m, normal=100 + m % 7) for m in range(200)]
    odd = _window(200, normal=50_000)
    odd.counts.update({t: 900 for t in range(10, 60)})
    odd.n_lines = odd.counts.total()
    assert _found([*windows, odd]) == [("low", 200)]
    assert find_incidents(windows[:50] + [odd]) == []  # too few windows to know what is usual


def test_logs_without_times_and_empty_logs():
    windows = [_window(m, timed=False, link=1 if m in (2, 3, 6) else 0) for m in range(8)]
    for w in windows:
        w.errors = +w.errors
    windows[6].n_fatal = 1
    found = find_incidents(windows)
    assert [(i.severity, i.first_line, i.last_line) for i in found] == [
        ("high", 6000, 6999), ("medium", 2000, 2999),
    ]  # fmt: skip
    assert found[0].as_dict()["start"] is None and find_incidents([]) == []


def test_scores_against_labels_per_window_and_per_minute():
    """10 windows of 5 minutes; the last 2 are the test part. One holds an alert."""

    class Source:
        minutes = 5
        patterns = {NORMAL: Pattern(NORMAL, "0 errors found"), DISK: Pattern(DISK, "disk gone")}
        windows = [_window(m * 5) for m in range(8)] + [_window(40, disk=1), _window(45)]

    alerts = {START + timedelta(minutes=m): m == 41 for m in range(50)}
    r = evaluate_size(Source(), alerts, detectors=False)
    assert (r.n_windows, r.n_test, r.n_test_alerts) == (10, 2, 1)
    assert (r.rules["incident rules"].precision, r.rules["incident rules"].recall) == (1, 1)
    assert r.rules["error word"].precision == 0.5  # "0 errors found" has the word
    # Flagging 5 minutes for one minute with an alert costs precision per minute.
    assert (r.per_minute_test.precision, r.per_minute_test.recall) == (0.2, 1)


def test_the_gap_between_two_incidents_can_be_set(monkeypatch):
    windows = [_window(0, disk=1), _window(5, link=1)]
    assert len(find_incidents(windows)) == 1
    monkeypatch.setenv("INCIDENT_GAP_MINUTES", "4")
    assert len(find_incidents(windows)) == 2
    monkeypatch.setenv("INCIDENT_GAP_MINUTES", "0")
    with pytest.raises(ValueError, match="INCIDENT_GAP_MINUTES"):
        find_incidents(windows)
