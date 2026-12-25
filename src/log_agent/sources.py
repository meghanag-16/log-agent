"""One way to read a log for incidents, comparisons and the agent's checks, whether it is a
file or a dataset stored in PostgreSQL.

A LogSource knows the time windows and patterns of the log, the incidents found in them, and
can fetch masked lines. FileSource analyses a file in memory and reads lines from the file
again when they are asked for. StoredSource reads the dbt tables of HDFS_v1 and BGL. Both
return masked text only.
"""

from __future__ import annotations

import random
import re
import threading
from array import array
from collections import Counter, defaultdict
from collections.abc import Callable
from datetime import datetime, timedelta
from functools import cached_property
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from log_agent import db
from log_agent.config import Settings
from log_agent.deploy_diff.windows import (
    DiffResult,
    TemplateWindowCount,
    WindowSpec,
    build_diff,
    truncate_to_minute,
)
from log_agent.detection.incidents import Incident, find_incidents
from log_agent.ingestion.datasets import DATASETS
from log_agent.logs.formats import SEVERITY
from log_agent.pipeline.analysis import Pattern, analyse_file, read_lines
from log_agent.pipeline.lines import Event, LogPipeline
from log_agent.pipeline.lines import Settings as LineSettings
from log_agent.pipeline.windows import Window

EPOCH = datetime(1970, 1, 1)
NO_TIME = -(2**62)
SAMPLE = 5000  # lines of a pattern that variants() looks at


class LogSource:
    """What every log offers; the subclasses fill in the windows, patterns and lines."""

    name: str
    format: str  # one of log_agent.logs.formats, such as "BGL", "HDFS" or "json"
    minutes: int = 1
    windows: list[Window]
    patterns: dict[int, Pattern]

    @cached_property
    def incidents(self) -> list[Incident]:
        return find_incidents(self.windows, self.minutes)

    def incident(self, number: int) -> Incident:
        if not 1 <= number <= len(self.incidents):
            raise LookupError(f"incident {number} does not exist; there are {len(self.incidents)}")
        return self.incidents[number - 1]

    @property
    def timed(self) -> bool:
        return bool(self.windows) and self.windows[0].start is not None

    def lines(
        self,
        *,
        pattern_id: int | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        first_line: int | None = None,
        last_line: int | None = None,
        text: str | None = None,
        errors_only: bool = False,
        limit: int = 20,
        newest: bool = False,
        one_in: int = 1,
    ) -> list[dict[str, Any]]:
        """Masked lines in log order that meet every condition: the first `limit` of them, or
        the last ones with newest=True. start is included, end is not. one_in=10 looks at a
        random tenth of the lines, the same ones every time."""
        raise NotImplementedError

    def variants(
        self, pattern_id: int, limit: int, incident: Incident | None = None
    ) -> list[dict[str, Any]]:
        """The most common different texts of a pattern, in log order, each with its share of
        the pattern's lines. The first lines of a pattern are often copies of one another and
        hide what else it says. A pattern with more than SAMPLE lines is sampled."""
        inside, span = self.windows, {}
        if incident is not None and incident.start is None:
            span = {"first_line": incident.first_line, "last_line": incident.last_line}
            inside = [
                w for w in inside if incident.first_line <= w.first_line <= incident.last_line
            ]
        elif incident is not None:
            span = {"start": incident.start, "end": incident.end}
            inside = [w for w in inside if w.start and incident.start <= w.start < incident.end]
        one_in = max(1, sum(w.counts.get(pattern_id, 0) for w in inside) // SAMPLE)
        found = self.lines(pattern_id=pattern_id, limit=2 * SAMPLE, one_in=one_in, **span)
        first: dict[str, dict[str, Any]] = {}
        for ln in found:
            first.setdefault(ln["text"], ln)
        common = Counter(ln["text"] for ln in found).most_common(limit)
        return sorted(
            (first[text] | {"share": round(n / len(found), 3)} for text, n in common),
            key=lambda ln: (ln["ts"] or "", ln["line_no"]),
        )

    def compare(
        self, at: datetime, before_minutes: int = 60, after_minutes: int = 60
    ) -> DiffResult:
        """New, vanished and spiking patterns after a point in time."""
        if not self.timed:
            raise ValueError("this log has no times, so a before and after cannot be compared")
        spec = WindowSpec(truncate_to_minute(at), before_minutes, after_minutes)
        size = timedelta(minutes=self.minutes)
        counts: dict[int, list[int]] = defaultdict(lambda: [0, 0])
        errors = [0, 0]
        for w in self.windows:
            if w.start + size <= spec.start or w.start >= spec.end:
                continue
            side = int(w.start >= spec.at)
            errors[side] += w.n_errors
            for t, n in w.counts.items():
                counts[t][side] += n
        rows = [
            TemplateWindowCount(
                t, self.patterns[t].template, self.patterns[t].mostly_errors, b, a,
                self.patterns[t].first_ts,
            )
            for t, (b, a) in counts.items()
        ]  # fmt: skip
        covers = (self.windows[0].start, self.windows[-1].start)
        return build_diff(spec, rows, errors, lambda: covers)


class FileSource(LogSource):
    """A log file of any format. Keeps an index of its events (line number, time, pattern),
    about 21 bytes each, so lines can be found without parsing the file again."""

    def __init__(
        self, path: Path, name: str | None = None, minutes: int = 1, last: int | None = None
    ) -> None:
        self.path = path
        self.name = name or path.name
        self.minutes = minutes
        self._line_no, self._ts = array("q"), array("q")
        self._pattern, self._error = array("l"), array("b")
        self.analysis = analyse_file(path, minutes, last, on_event=self._index)
        self.format = self.analysis.format
        self.windows = self.analysis.windows
        self.patterns = {p.template_id: p for p in self.analysis.patterns}

    def _index(self, ev: Event) -> None:
        self._line_no.append(ev.line_no)
        self._ts.append(int((ev.ts - EPOCH).total_seconds()) if ev.ts else NO_TIME)
        self._pattern.append(ev.template_id)
        self._error.append(ev.is_error)

    def lines(
        self, *, pattern_id=None, start=None, end=None, first_line=None, last_line=None,
        text=None, errors_only=False, limit=20, newest=False, one_in=1,
    ) -> list[dict[str, Any]]:  # fmt: skip
        lo = (start - EPOCH).total_seconds() if start else None
        hi = (end - EPOCH).total_seconds() if end else None
        wanted: dict[int, int] = {}  # line number -> index
        order = range(len(self._line_no))
        chance = random.Random(0)
        for i in reversed(order) if newest else order:
            ts, n = self._ts[i], self._line_no[i]
            if (
                (pattern_id is not None and self._pattern[i] != pattern_id)
                or (errors_only and not self._error[i])
                or (lo is not None and ts < lo)
                or (hi is not None and (ts >= hi or ts == NO_TIME))
                or (first_line is not None and n < first_line)
                or (last_line is not None and n > last_line)
                or (one_in > 1 and chance.randrange(one_in))
            ):
                continue
            wanted[n] = i
            if text is None and len(wanted) >= limit:
                break
        if not wanted:
            return []
        matches = _text_filter(text) if text else None
        settings = LineSettings(self.analysis.format, generic=True)
        reader = LogPipeline(settings)
        out: list[dict[str, Any]] = []
        final = max(wanted)
        for n, raw in enumerate(read_lines(self.path), start=1):
            if n > final:
                break
            i = wanted.get(n)
            if i is None or (matches and not matches(raw)):
                continue
            rec = reader.parse(n, raw)
            if rec is None:
                continue
            ts = self._ts[i]
            out.append(
                {
                    "line_no": n,
                    "ts": None if ts == NO_TIME else str(EPOCH + timedelta(seconds=ts)),
                    "level": rec.level,
                    "component": rec.component,
                    "pattern_id": self._pattern[i],
                    "text": settings.mask(rec.content),
                }
            )
            if matches and not newest and len(out) >= limit:
                break
        return out[-limit:]


def _text_filter(text: str) -> Callable[[str], bool]:
    """Whether a line has every word of the text, in any case. Placeholders such as <IP> or
    <*> are left out, because the file holds the real values."""
    words = [w.lower() for w in re.sub(r"<[^<>\s]*>", " ", text).split()]
    if not words:
        raise ValueError("give at least one word to search for")
    return lambda line: all(w in line.lower() for w in words)


class StoredSource(LogSource):
    """HDFS_v1 or BGL, from the tables dbt built (one row per pattern and minute)."""

    def __init__(self, settings: Settings, dataset: str, minutes: int = 1) -> None:
        self.settings = settings
        self.name = dataset
        self.format = DATASETS[dataset].format
        self.minutes = minutes
        d = sql.Identifier(settings.dbt_schema)
        try:
            with self._connect() as conn:
                templates = conn.execute(
                    sql.SQL(
                        "SELECT template_id, template, n_lines, n_error_lines, levels, first_ts, "
                        "last_ts, is_error FROM {}.template_error_flags WHERE dataset = %s"
                    ).format(d),
                    (dataset,),
                ).fetchall()
                counts = conn.execute(
                    sql.SQL(
                        "SELECT date_bin(make_interval(mins => %s), minute, "
                        "timestamp '2000-01-01'), template_id, sum(n_lines), "
                        "sum(n_error_lines), sum(n_fatal_lines) FROM {}.template_minute_counts "
                        "WHERE dataset = %s GROUP BY 1, 2 ORDER BY 1, 2"
                    ).format(d),
                    (minutes, dataset),
                ).fetchall()
        except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn) as exc:
            raise db.NotBuilt(
                f"the tables of {dataset} are missing or old; run dbt build first"
            ) from exc
        if not counts:
            raise db.NotBuilt(f"{dataset} has no stored lines; load it, then run dbt build")
        self.patterns = {
            t: Pattern(
                t, template, int(n), int(e), first_ts=first, last_ts=last,
                level=max(levels or [], key=lambda x: SEVERITY.get(x, -1), default=None),
            )
            for t, template, n, e, levels, first, last, _ in templates
        }  # fmt: skip
        windows: dict[datetime, Window] = {}
        seen: set[int] = set()
        for start, t, n, e, fatal in counts:
            w = windows.setdefault(start, Window(start, 0, 0))
            w.n_lines += int(n)
            w.n_errors += int(e)
            w.n_fatal += int(fatal)
            w.counts[t] = int(n)
            if e:
                w.errors[t] = int(e)
            if t not in seen:
                seen.add(t)
                w.n_new_patterns += 1
        self.windows = list(windows.values())

    def _connect(self) -> psycopg.Connection:
        return db.connect_readonly(self.settings.reader_url, self.settings.db_statement_timeout_ms)

    def lines(
        self, *, pattern_id=None, start=None, end=None, first_line=None, last_line=None,
        text=None, errors_only=False, limit=20, newest=False, one_in=1,
    ) -> list[dict[str, Any]]:  # fmt: skip
        where, params = [sql.SQL("dataset = %s")], [self.name]

        def add(condition: str, value: Any) -> None:
            where.append(sql.SQL(condition))
            params.append(value)

        if pattern_id is not None:
            add("template_id = %s", pattern_id)
        if start is not None:
            add("ts >= %s", start)
        if end is not None:
            add("ts < %s", end)
        if first_line is not None:
            add("line_no >= %s", first_line)
        if last_line is not None:
            add("line_no <= %s", last_line)
        if one_in > 1:
            add("mod(abs(hashint8(line_no)::bigint), %s) = 0", one_in)
        if errors_only:
            add("template_id = ANY(%s)", [t for t, p in self.patterns.items() if p.mostly_errors])
        if text:
            words = re.sub(r"<[^<>\s]*>", " ", text).split()
            if not words:
                raise ValueError("give at least one word to search for")
            known = [
                t for t, p in self.patterns.items()
                if all(w.lower() in p.template.lower() for w in words)
            ]  # fmt: skip
            if known:  # fixed words of patterns: found through the index on patterns
                add("template_id = ANY(%s)", known)
            else:
                for w in words:
                    add("position(lower(%s) in lower(content_masked)) > 0", w)
        order = sql.SQL("DESC" if newest else "ASC")
        # Ordered by time: raw_logs has an index on it, and BGL is written in time order.
        query = sql.SQL(
            "SELECT line_no, ts, level, component, template_id, content_masked "
            "FROM {}.raw_logs WHERE {} ORDER BY ts {o} NULLS LAST, line_no {o} LIMIT %s"
        ).format(sql.Identifier(self.settings.raw_schema), sql.SQL(" AND ").join(where), o=order)
        with self._connect() as conn:
            rows = conn.execute(query, [*params, limit]).fetchall()
        if newest:
            rows.reverse()
        return [
            {
                "line_no": n, "ts": str(ts) if ts else None, "level": level,
                "component": component, "pattern_id": t, "text": masked,
            }
            for n, ts, level, component, t, masked in rows
        ]  # fmt: skip


class SourceCache:
    """Opens each log once: a dataset by its name, a file by its path. A file that changed
    since is read again. resolve() decides which paths may be opened."""

    def __init__(self, settings: Settings, resolve: Callable[[str], Path], minutes: int = 1):
        self._settings = settings
        self._resolve = resolve
        self._minutes = minutes
        self._open: dict[str, tuple[Any, LogSource]] = {}
        self._lock = threading.Lock()

    def add(self, source: LogSource) -> None:
        self._open[source.name] = (None, source)

    def get(self, log: str) -> LogSource:
        with self._lock:
            state, source = self._open.get(log, (None, None))
            if source is not None and state is None:
                return source
            if dataset := dataset_name(log):
                source = StoredSource(self._settings, dataset, self._minutes)
                self._open[log] = (None, source)
                return source
            path = self._resolve(log)
            stat = path.stat()
            now = (stat.st_mtime_ns, stat.st_size)
            if source is None or state != now:
                source = FileSource(path, minutes=self._minutes)
                self._open[log] = (now, source)
            return source


def dataset_name(log: str) -> str | None:
    """HDFS_v1 or BGL when the text names one of them, in any case."""
    return next((d for d in DATASETS if d.lower() == log.lower()), None)
