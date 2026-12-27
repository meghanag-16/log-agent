"""Fixed time windows: how many lines, errors and new patterns each stretch of a log has.

The windows are the ones dbt builds for the stored datasets (dbt/models/features/windows.sql):
they start at whole multiples of the window length counted from 1 January 2000. A log
without any times is cut every LINES_PER_WINDOW lines instead.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

ORIGIN = datetime(2000, 1, 1)
LINES_PER_WINDOW = 1000


@dataclass
class Window:
    start: datetime | None  # None in a log without times
    first_line: int
    last_line: int
    n_lines: int = 0
    n_errors: int = 0
    n_fatal: int = 0  # error lines the program itself marked FATAL
    n_new_patterns: int = 0  # patterns never seen before in this log
    counts: Counter[int] = field(default_factory=Counter)  # lines per pattern id
    errors: Counter[int] = field(default_factory=Counter)  # error lines per pattern id

    def as_dict(self) -> dict[str, Any]:
        out = {k: v for k, v in self.__dict__.items() if k not in ("counts", "errors")}
        return out | {"start": self.start.isoformat(sep=" ") if self.start else None}


@dataclass(frozen=True)
class Before:
    """What came before the first window: a baseline, or lines no longer kept."""

    errors: dict[int, int] = field(default_factory=dict)  # error lines per pattern id
    n_lines: int = 0
    n_windows: int = 0


def window_start(ts: datetime, minutes: int) -> datetime:
    size = timedelta(minutes=minutes)
    return ORIGIN + (ts - ORIGIN) // size * size


class WindowCounter:
    def __init__(self, minutes: int = 1) -> None:
        if minutes < 1:
            raise ValueError("a window must be at least 1 minute long")
        self.minutes = minutes
        self._windows: dict[datetime | int, Window] = {}
        self._seen: set[int] = set()
        self._untimed = 0

    def add(
        self,
        line_no: int,
        ts: datetime | None,
        pattern: int,
        is_error: bool,
        is_fatal: bool = False,
    ) -> None:
        if ts is None:
            key: datetime | int = self._untimed // LINES_PER_WINDOW
            self._untimed += 1
        else:
            key = window_start(ts, self.minutes)
        w = self._windows.get(key)
        if w is None:
            w = self._windows[key] = Window(None if ts is None else key, line_no, line_no)
        w.first_line, w.last_line = min(w.first_line, line_no), max(w.last_line, line_no)
        w.n_lines += 1
        w.n_errors += is_error
        w.counts[pattern] += 1
        if is_error:
            w.errors[pattern] += 1
            w.n_fatal += is_fatal
        if pattern not in self._seen:
            self._seen.add(pattern)
            w.n_new_patterns += 1

    def windows(self) -> list[Window]:
        """Windows in time order; those without lines are left out. Lines before the first
        time in a log (a banner, or the error that a program printed before its logging was
        set up) belong to the earliest window of the lines after them. HDFS_v1 and BGL, whose
        windows dbt builds, have no such lines."""
        timed = [w for w in self._windows.values() if w.start is not None]
        if not timed:
            return list(self._windows.values())
        untimed = [w for w in self._windows.values() if w.start is None]
        if untimed:
            next_window = min(timed, key=lambda w: w.first_line)
            joined = _joined([*untimed, next_window], next_window.start)
            timed = [joined if w is next_window else w for w in timed]
        return sorted(timed, key=lambda w: w.start)


def _joined(parts: list[Window], start: datetime | None) -> Window:
    """A new window: the counter goes on counting in the old ones."""
    out = Window(start, min(w.first_line for w in parts), max(w.last_line for w in parts))
    for w in parts:
        out.n_lines += w.n_lines
        out.n_errors += w.n_errors
        out.n_fatal += w.n_fatal
        out.n_new_patterns += w.n_new_patterns
        out.counts.update(w.counts)
        out.errors.update(w.errors)
    return out
