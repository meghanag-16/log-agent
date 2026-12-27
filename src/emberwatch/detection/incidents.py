"""Find the incidents of a log: the time windows where something went wrong, joined into
stretches and ranked by severity. Works on any log, because it needs only the windows that
emberwatch.pipeline counts and no labels.

A window is flagged for one or more of these reasons:

fatal    it has lines the program itself marked FATAL
new      an error pattern appears for the first time in the log
spike    an error pattern has at least SPIKE_MIN lines, and SPIKE_RATIO times its rate so
         far, both per window and as a share of all lines. The share keeps a busy hour from
         looking like a spike, the rate keeps a quiet hour from looking like one.
unusual  its size and mix of patterns and errors stand out from the rest of the log
         (Isolation Forest)

Only what came before a window decides whether it is new or a spike, so a growing log gives
the same answer for the windows it already had; the Isolation Forest compares with the whole
log. Alone it finds few of the BGL alerts, so it raises the severity of a window that has
errors, and a window without errors that it flags is an incident of low severity.

After a baseline, a log of the same system from an ordinary time, the errors in it are not new
and their usual rate is known from the first line on, as if the log had started with it.
"""

from __future__ import annotations

import os
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import numpy as np

from emberwatch.pipeline.windows import Before, Window

SPIKE_MIN = 10
SPIKE_RATIO = 3
GAP_MINUTES = 10  # flagged windows closer than this belong to one incident; see gap_minutes()
UNUSUAL_MIN_WINDOWS = 60  # fewer windows say too little about what is usual
UNUSUAL_SCORE = 0.7  # Isolation Forest score, 0 to 1; about 0.5 is ordinary
SEVERITIES = ("critical", "high", "medium", "low")


def gap_minutes() -> int:
    """INCIDENT_GAP_MINUTES, else GAP_MINUTES."""
    value = os.getenv("INCIDENT_GAP_MINUTES", "").strip()
    if not value:
        return GAP_MINUTES
    if not value.isdecimal() or int(value) < 1:
        raise ValueError("INCIDENT_GAP_MINUTES must be a whole number of minutes, 1 or more")
    return int(value)


@dataclass
class Flags:
    """Why one window is flagged; empty for an ordinary window."""

    fatal: bool = False
    new: list[int] = field(default_factory=list)  # pattern ids
    spike: list[int] = field(default_factory=list)
    unusual: bool = False

    def __bool__(self) -> bool:
        return bool(self.fatal or self.new or self.spike or self.unusual)


@dataclass
class Incident:
    number: int  # 1 = the most severe
    severity: str
    start: datetime | None  # None in a log without times
    end: datetime | None  # end of the last window
    first_line: int
    last_line: int
    n_lines: int
    n_errors: int
    n_fatal: int
    n_windows: int
    unusual: bool
    errors: Counter[int]  # error lines per pattern id, during the incident
    new: list[int]
    spike: list[int]

    @property
    def patterns(self) -> list[int]:
        """Error patterns, the ones that made it an incident first, then the most frequent."""
        why = {*self.new, *self.spike}
        return sorted(self.errors, key=lambda t: (t not in why, -self.errors[t], t))

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__ | {
            "start": self.start.isoformat(sep=" ") if self.start else None,
            "end": self.end.isoformat(sep=" ") if self.end else None,
            "errors": dict(self.errors),
        }


def positions(windows: Sequence[Window], minutes: int) -> list[int]:
    """Where each window is on the time axis, in windows; silent windows leave a gap."""
    first = windows[0].start if windows else None
    if first is None:
        return list(range(len(windows)))
    size = timedelta(minutes=minutes)
    return [(w.start - first) // size for w in windows]


def unusual_windows(windows: Sequence[Window]) -> np.ndarray:
    if len(windows) < UNUSUAL_MIN_WINDOWS:
        return np.zeros(len(windows), dtype=bool)
    from sklearn.ensemble import IsolationForest  # slow to import; small logs do not need it

    x = np.log1p([[w.n_lines, len(w.counts), w.n_errors, len(w.errors)] for w in windows])
    forest = IsolationForest(n_estimators=100, random_state=42).fit(x)
    return -forest.score_samples(x) >= UNUSUAL_SCORE


def flag_windows(
    windows: Sequence[Window], minutes: int = 1, before: Before | None = None
) -> list[Flags]:
    """The reasons per window, in the order of the windows (which must be in time order)."""
    before = before or Before()
    out: list[Flags] = []
    total: Counter[int] = Counter(before.errors)  # error lines per pattern, before this window
    n_lines = before.n_lines
    unusual = unusual_windows(windows)
    for w, at, odd in zip(windows, positions(windows, minutes), unusual, strict=True):
        flags = Flags(fatal=w.n_fatal > 0, unusual=bool(odd))
        for t, n in w.errors.items():
            if t not in total:
                flags.new.append(t)
            elif (
                n >= SPIKE_MIN
                and n * (at + before.n_windows) >= SPIKE_RATIO * total[t]
                and n * n_lines >= SPIKE_RATIO * total[t] * w.n_lines
            ):
                flags.spike.append(t)
        total.update(w.errors)
        n_lines += w.n_lines
        out.append(flags)
    return out


def _severity(flags: list[Flags]) -> str:
    fatal = any(f.fatal for f in flags)
    spike = any(f.spike for f in flags)
    if fatal and (spike or any(f.unusual for f in flags)):
        return "critical"
    if fatal or (spike and any(f.new for f in flags)):
        return "high"
    return "medium" if spike or any(f.new for f in flags) else "low"


def find_incidents(
    windows: Sequence[Window], minutes: int = 1, before: Before | None = None
) -> list[Incident]:
    """Incidents, the most severe first; within a severity, the one with the most error
    lines first."""
    flags = flag_windows(windows, minutes, before)
    at = positions(windows, minutes)
    timed = bool(windows) and windows[0].start is not None
    gap = max(1, gap_minutes() // minutes) if timed else 1
    groups: list[list[int]] = []
    for i, f in enumerate(flags):
        if not f:
            continue
        if groups and at[i] - at[groups[-1][-1]] <= gap:
            groups[-1].append(i)
        else:
            groups.append([i])
    found = [_incident(windows, flags, g, minutes) for g in groups]
    found.sort(key=lambda i: (SEVERITIES.index(i.severity), -i.n_errors, i.first_line))
    for number, incident in enumerate(found, start=1):
        incident.number = number
    return found


def _incident(
    windows: Sequence[Window], flags: list[Flags], group: list[int], minutes: int
) -> Incident:
    inside = windows[group[0] : group[-1] + 1]  # with the ordinary windows in between
    why = [flags[i] for i in group]
    errors: Counter[int] = Counter()
    for w in inside:
        errors.update(w.errors)
    start, last = inside[0].start, inside[-1].start
    return Incident(
        number=0,
        severity=_severity(why),
        start=start,
        end=last + timedelta(minutes=minutes) if last else None,
        first_line=min(w.first_line for w in inside),
        last_line=max(w.last_line for w in inside),
        n_lines=sum(w.n_lines for w in inside),
        n_errors=sum(w.n_errors for w in inside),
        n_fatal=sum(w.n_fatal for w in inside),
        n_windows=len(inside),
        unusual=any(f.unusual for f in why),
        errors=errors,
        new=list(dict.fromkeys(t for f in why for t in f.new)),
        spike=list(dict.fromkeys(t for f in why for t in f.spike)),
    )
