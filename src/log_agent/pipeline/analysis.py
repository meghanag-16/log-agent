"""Analyse a log of any format in memory: its patterns, errors, stack traces and time
windows. Nothing is stored and no service is needed.

An Analyzer takes lines as they come, so a large file and a live stream work the same
way and memory grows with the number of patterns and windows, not with the number of
lines. A stack trace counts as one error at the place it was thrown, not as one odd line
per frame.
"""

from __future__ import annotations

import hashlib
import re
from collections import Counter, deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field, replace
from datetime import datetime
from itertools import islice
from pathlib import Path
from typing import Any

from log_agent.logs.formats import SEVERITY, Record, detect_format
from log_agent.logs.stacktrace import Trace, find_traces
from log_agent.pipeline.lines import Event, LogPipeline, settings_for
from log_agent.pipeline.windows import Window, WindowCounter

FORMAT_SAMPLE = 200  # lines used to detect the format
CHUNK = 5_000
HOLD_BACK = 5  # lines kept until the next ones come: the start of a Go trace is this long
MAX_TRACE = 1_000  # a trace that is longer is cut
MAX_EXAMPLES = 5


@dataclass
class Pattern:
    """Lines that share one message pattern."""

    template_id: int
    template: str
    count: int = 0
    n_errors: int = 0  # how many of the lines are errors
    level: str | None = None  # the most severe one seen
    component: str | None = None
    first_line: int = 0
    last_line: int = 0
    first_ts: datetime | None = None
    last_ts: datetime | None = None
    example: str = ""  # masked text of the first error line, else of the first line
    error_lines: list[int] = field(default_factory=list)  # the first few line numbers
    trace: dict[str, Any] | None = None  # the first stack trace, for exceptions

    @property
    def is_error(self) -> bool:
        return self.n_errors > 0

    @property
    def mostly_errors(self) -> bool:
        """At least half of its lines are errors: the rule for a whole pattern, as in dbt."""
        return self.n_errors > 0 and 2 * self.n_errors >= self.count

    @property
    def fingerprint(self) -> str:
        """The same for the same problem in another log: a hash of the fixed words of
        the pattern, so it does not depend on which values happened to vary."""
        words = [w for w in self.template.split() if not re.search(r"[<>\d]", w)]
        return hashlib.sha256(" ".join(words or [self.template]).encode()).hexdigest()[:12]

    def as_dict(self) -> dict[str, Any]:
        out = self.__dict__ | {"is_error": self.is_error, "fingerprint": self.fingerprint}
        for key in ("first_ts", "last_ts"):
            out[key] = out[key].isoformat(sep=" ") if out[key] else None
        return out


@dataclass
class Analysis:
    format: str
    n_lines: int  # lines read, blank ones included
    n_errors: int  # error lines; a stack trace counts once
    levels: dict[str, int]
    first_ts: datetime | None
    last_ts: datetime | None
    patterns: list[Pattern]  # errors first, the most severe and frequent on top
    windows: list[Window]

    @property
    def errors(self) -> list[Pattern]:
        return [p for p in self.patterns if p.is_error]

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__ | {
            "first_ts": self.first_ts.isoformat(sep=" ") if self.first_ts else None,
            "last_ts": self.last_ts.isoformat(sep=" ") if self.last_ts else None,
            "patterns": [p.as_dict() for p in self.patterns],
            "windows": [w.as_dict() for w in self.windows],
        }


class Analyzer:
    """feed() lines, flush() when no more come for now, result() at any time after.

    dataset names a log with known settings; otherwise the format is detected. now, for a
    live stream, gives the arrival time to the lines of a log that writes no times.
    on_event sees every event as it is read.
    """

    def __init__(
        self,
        window_minutes: int = 1,
        *,
        dataset: str | None = None,
        first_line: int = 1,
        now: Callable[[], datetime] | None = None,
        on_event: Callable[[Event], None] | None = None,
    ) -> None:
        self._dataset = dataset
        self._now = now
        self._on_event = on_event
        self._next_line = first_line
        self._pipeline: LogPipeline | None = None
        self._head: list[str] = []  # first lines, until the format is known
        self._waiting: list[Record] = []  # the end of the input: maybe half a stack trace
        self._patterns: dict[int, Pattern] = {}
        self._windows = WindowCounter(window_minutes)
        self._levels: Counter[str] = Counter()
        self.n_lines = 0
        self.n_errors = 0

    def feed(self, lines: Iterable[str]) -> None:
        lines = list(lines)
        self.n_lines += len(lines)
        self._detect(lines)
        assert self._pipeline is not None
        for line in lines:
            rec = self._pipeline.parse(self._next_line, line)
            self._next_line += 1
            if rec is not None:
                self._waiting.append(rec)
        self._consume(final=False)

    def flush(self) -> None:
        self._consume(final=True)

    def _detect(self, lines: list[str]) -> None:
        """A live log may start with a banner, so an undecided format is tried again
        until FORMAT_SAMPLE lines were seen."""
        if self._pipeline is None:
            self._head = lines[:FORMAT_SAMPLE]
            self._pipeline = LogPipeline(settings_for(self._dataset, self._head))
        elif self._pipeline.settings.format == "plain" and len(self._head) < FORMAT_SAMPLE:
            self._head += lines[: FORMAT_SAMPLE - len(self._head)]
            fmt, _ = detect_format(self._head)
            self._pipeline.settings = replace(self._pipeline.settings, format=fmt)

    def _consume(self, final: bool) -> None:
        recs = self._waiting
        traces = find_traces([r.content for r in recs], 0)
        end = len(recs)
        if not final:
            # The last lines may belong to a trace that goes on in the next lines.
            end = max(0, end - HOLD_BACK)
            if traces and traces[-1].last_line >= end:
                end = min(end, traces[-1].first_line)
            if len(recs) - end > MAX_TRACE:
                end = len(recs)
        at = 0
        for t in traces:
            if t.first_line >= end:
                break
            for rec in recs[at : t.first_line]:
                self._add(rec)
            self._add(recs[t.first_line], t)
            at = t.last_line + 1
        for rec in recs[at:end]:
            self._add(rec)
        self._waiting = recs[max(at, end) :]

    def _add(self, rec: Record, trace: Trace | None = None) -> None:
        assert self._pipeline is not None
        if trace is None and "\n" in rec.content:  # a trace inside one JSON record
            trace = next(iter(find_traces(rec.content.split("\n"))), None)
            if trace is not None:
                rec = replace(rec, level=rec.level or "ERROR")
        elif trace is not None:
            text = f"{trace.exc_type}: {trace.message}".rstrip(": ")
            level = rec.level if rec.level == "FATAL" else "ERROR"
            rec = replace(rec, content=text, level=level)
        ev = self._pipeline.event(rec)
        if ev.ts is None and self._now is not None:
            ev.ts = self._now()
        is_error = ev.is_error
        self.n_errors += is_error
        if rec.level:
            self._levels[rec.level] += 1
        self._windows.add(
            rec.line_no, ev.ts, ev.template_id, is_error, is_fatal=rec.level == "FATAL"
        )
        p = self._patterns.get(ev.template_id)
        if p is None:
            p = self._patterns[ev.template_id] = Pattern(
                ev.template_id, ev.template, component=rec.component, first_line=rec.line_no,
                first_ts=ev.ts, example=ev.masked,
            )  # fmt: skip
        p.count += 1
        p.last_line, p.last_ts = rec.line_no, ev.ts
        if SEVERITY.get(rec.level or "", -1) > SEVERITY.get(p.level or "", -1):
            p.level = rec.level
        if is_error:
            if p.n_errors == 0:
                p.example, p.component = ev.masked, rec.component
            p.n_errors += 1
            if len(p.error_lines) < MAX_EXAMPLES:
                p.error_lines.append(rec.line_no)
        if trace is not None and p.trace is None:
            p.trace = self._trace_dict(trace)
        if self._on_event is not None:
            self._on_event(ev)

    def _trace_dict(self, trace: Trace) -> dict[str, Any]:
        """Where it was thrown and the calls that led there, with the message masked."""
        mask = self._pipeline.settings.mask
        c = trace.culprit()
        return {
            "language": trace.language,
            "exception": trace.exc_type,
            "message": mask(trace.message) if trace.message else "",
            "at": f"{c.file}:{c.line}" if c and c.line else (c.function if c else None),
            "function": c.function if c else None,
            "causes": [mask(cause) for cause in trace.causes],
        }

    def result(self) -> Analysis:
        fmt = self._pipeline.settings.format if self._pipeline else "plain"
        for p in self._patterns.values():
            p.template = self._pipeline.parser.template(p.template_id)
        patterns = sorted(
            self._patterns.values(),
            key=lambda p: (
                not p.is_error, -SEVERITY.get(p.level or "", -1), -p.n_errors, -p.count,
                p.first_line,
            ),
        )  # fmt: skip
        times = [t for p in patterns for t in (p.first_ts, p.last_ts) if t]
        return Analysis(
            format=fmt,
            n_lines=self.n_lines,
            n_errors=self.n_errors,
            levels=dict(self._levels),
            first_ts=min(times, default=None),
            last_ts=max(times, default=None),
            patterns=patterns,
            windows=self._windows.windows(),
        )


# --- files ------------------------------------------------------------------------------


def encoding_of(path: Path) -> str:
    """UTF-8, or UTF-16 when the file starts with its mark: Windows PowerShell writes
    UTF-16 for `program > app.log`."""
    with path.open("rb") as fh:
        start = fh.read(2)
    return "utf-16" if start in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig"


def read_lines(path: Path) -> Iterator[str]:
    with path.open(encoding=encoding_of(path), errors="replace", newline="\n") as fh:
        for line in fh:
            yield line.rstrip("\r\n")


def analyse(lines: Iterable[str], window_minutes: int = 1, **options: Any) -> Analysis:
    analyzer = Analyzer(window_minutes, **options)
    lines = iter(lines)
    while chunk := list(islice(lines, CHUNK)):
        analyzer.feed(chunk)
    analyzer.flush()
    return analyzer.result()


def analyse_file(
    path: Path, window_minutes: int = 1, last: int | None = None, **options: Any
) -> Analysis:
    """Analyse a whole file, or only its last lines (line numbers stay those of the file)."""
    lines: Iterable[str] = read_lines(path)
    if last is not None:
        total = 0
        tail: deque[str] = deque(maxlen=last)
        for line in lines:
            total += 1
            tail.append(line)
        lines, options["first_line"] = tail, total - len(tail) + 1
    return analyse(lines, window_minutes, **options)
