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
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import cached_property
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from emberwatch import db
from emberwatch.config import Settings
from emberwatch.deploy_diff.windows import (
    DiffResult,
    TemplateWindowCount,
    WindowSpec,
    build_diff,
    truncate_to_minute,
)
from emberwatch.detection.incidents import Incident, find_incidents
from emberwatch.ingestion.datasets import DATASETS
from emberwatch.logs.formats import SEVERITY
from emberwatch.logs.layers import LAYERS, layer, layer_of
from emberwatch.logs.origin import blocks, machines
from emberwatch.masking.patterns import IP_RE
from emberwatch.pipeline.analysis import (
    Analysis,
    Pattern,
    analyse_file,
    check_unpacked_size,
    read_lines,
)
from emberwatch.pipeline.lines import Event, LogPipeline
from emberwatch.pipeline.lines import Settings as LineSettings
from emberwatch.pipeline.windows import Before, Window

EPOCH = datetime(1970, 1, 1)
NO_TIME = -(2**62)
MAX_UNPACKED = 1024 * 1024 * 1024  # bytes of a .gz that a model asks for by its path
SAMPLE = 5000  # lines of a pattern that variants() looks at


@dataclass
class Affected:
    """The machines and HDFS blocks named in the error lines of an incident, with how many
    of those lines name each. Real names, for the screen only."""

    machines: list[tuple[str, int]]
    blocks: list[tuple[str, int]]
    n_machines: int
    n_blocks: int
    note: str | None = None

    @classmethod
    def of(cls, machines: Counter[str], blocks: Counter[str], limit: int) -> Affected:
        return cls(
            machines.most_common(limit), blocks.most_common(limit), len(machines), len(blocks)
        )


class LogSource:
    """What every log offers; the subclasses fill in the windows, patterns and lines."""

    name: str
    format: str  # one of emberwatch.logs.formats, such as "BGL", "HDFS" or "json"
    minutes: int = 1
    windows: list[Window]
    patterns: dict[int, Pattern]
    before: Before | None = None  # see analyse(baseline=...)

    @cached_property
    def incidents(self) -> list[Incident]:
        return find_incidents(self.windows, self.minutes, self.before)

    def incident(self, number: int) -> Incident:
        if not 1 <= number <= len(self.incidents):
            raise LookupError(f"incident {number} does not exist; there are {len(self.incidents)}")
        return self.incidents[number - 1]

    @property
    def timed(self) -> bool:
        return bool(self.windows) and self.windows[0].start is not None

    def errors_by_layer(self, errors: dict[int, int] | None = None) -> dict[str, int]:
        """Error lines per layer, of the whole log or of the given patterns and counts."""
        if errors is None:
            errors = {t: p.n_errors for t, p in self.patterns.items()}
        count: Counter[str] = Counter()
        for t, n in errors.items():
            count[self.patterns[t].layer] += n
        return {name: count[name] for name in LAYERS if count[name]}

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

    def affected(self, incident: Incident, limit: int = 20) -> Affected:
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


class LineIndex:
    """Line number, time and pattern of every event, about 21 bytes each, so that lines can
    be found without parsing the file again."""

    def __init__(self) -> None:
        self.line_no, self.ts = array("q"), array("q")
        self.pattern, self.error = array("l"), array("b")

    def add(self, ev: Event) -> None:
        self.line_no.append(ev.line_no)
        self.ts.append(int((ev.ts - EPOCH).total_seconds()) if ev.ts else NO_TIME)
        self.pattern.append(ev.template_id)
        self.error.append(ev.is_error)


class IndexedSource(LogSource):
    """An analysed log whose lines are read from a file when they are asked for."""

    def __init__(
        self, path: Path, name: str, minutes: int, analysis: Analysis, index: LineIndex
    ) -> None:
        self.path = path
        self.name = name
        self.minutes = minutes
        self.analysis = analysis
        self.format = analysis.format
        self.windows = analysis.windows
        self.before = analysis.before
        self.patterns = {p.template_id: p for p in analysis.patterns}
        self._index = index
        # Lines without a time are counted in this window, see WindowCounter.windows().
        first = min(self.windows, key=lambda w: w.first_line, default=None)
        timed = first is not None and first.start is not None
        self._untimed = int((first.start - EPOCH).total_seconds()) if timed else NO_TIME

    def _time(self, i: int) -> int:
        ts = self._index.ts[i]
        return self._untimed if ts == NO_TIME else ts

    def affected(self, incident: Incident, limit: int = 20) -> Affected:
        """An incident without error lines (an unusual minute) counts all of its lines."""
        ix = self._index
        if incident.start is None:
            lo, hi, at = incident.first_line, incident.last_line + 1, ix.line_no.__getitem__
        else:
            lo = (incident.start - EPOCH).total_seconds()
            hi, at = (incident.end - EPOCH).total_seconds(), self._time
        wanted = {
            ix.line_no[i]
            for i in range(len(ix.line_no))
            if (ix.error[i] or not incident.n_errors) and lo <= at(i) < hi
        }
        reader = LogPipeline(LineSettings(self.format, generic=True))
        on, of = Counter(), Counter()
        last = max(wanted, default=0)
        for n, raw in enumerate(read_lines(self.path), start=1):
            if n > last:
                break
            if n in wanted and (rec := reader.parse(n, raw)) is not None:
                on.update(machines(rec))
                of.update(blocks(rec))
        return Affected.of(on, of, limit)

    def lines(
        self, *, pattern_id=None, start=None, end=None, first_line=None, last_line=None,
        text=None, errors_only=False, limit=20, newest=False, one_in=1,
    ) -> list[dict[str, Any]]:  # fmt: skip
        lo = (start - EPOCH).total_seconds() if start else None
        hi = (end - EPOCH).total_seconds() if end else None
        wanted: dict[int, int] = {}  # line number -> index
        ix = self._index
        order = range(len(ix.line_no))
        chance = random.Random(0)
        for i in reversed(order) if newest else order:
            ts, n = self._time(i), ix.line_no[i]
            if (
                (pattern_id is not None and ix.pattern[i] != pattern_id)
                or (errors_only and not ix.error[i])
                or (lo is not None and ts < lo)
                or (hi is not None and ts >= hi)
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
            ts = ix.ts[i]
            out.append(
                {
                    "line_no": n,
                    "ts": None if ts == NO_TIME else str(EPOCH + timedelta(seconds=ts)),
                    "level": rec.level,
                    "component": rec.component,
                    "layer": layer(rec),
                    "pattern_id": ix.pattern[i],
                    "text": settings.mask(rec.content),
                }
            )
            if matches and not newest and len(out) >= limit:
                break
        return out[-limit:]


class FileSource(IndexedSource):
    """A log file of any format, analysed when it is opened."""

    def __init__(
        self,
        path: Path,
        name: str | None = None,
        minutes: int = 1,
        last: int | None = None,
        baseline: Path | None = None,
    ) -> None:
        index = LineIndex()
        known = read_lines(baseline) if baseline else None
        analysis = analyse_file(path, minutes, last, on_event=index.add, baseline=known)
        super().__init__(path, name or path.name, minutes, analysis, index)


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
                        "last_ts, component FROM {}.template_error_flags WHERE dataset = %s"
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
                t, template, int(n), int(e), first_ts=first, last_ts=last, component=component,
                layer=layer_of(self.format, component),
                level=max(levels or [], key=lambda x: SEVERITY.get(x, -1), default=None),
            )
            for t, template, n, e, levels, first, last, component in templates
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

    def affected(self, incident: Incident, limit: int = 20) -> Affected:
        """Reads the unmasked columns, which the agent's database role cannot see, so this
        connects with the main role (still read-only)."""
        s = self.settings
        where = sql.SQL("l.dataset = %(d)s AND l.ts >= %(start)s AND l.ts < %(end)s")
        given = {"d": self.name, "start": incident.start, "end": incident.end}
        if incident.n_errors:
            where += sql.SQL(" AND l.template_id = ANY(%(errors)s)")
            given["errors"] = [t for t in incident.errors if self.patterns[t].mostly_errors]
        named = "l.host"
        if self.format == "HDFS":  # no machine in the header; the messages name addresses
            given["ip"] = IP_RE.pattern
            named = "(regexp_matches(l.content, %(ip)s, 'g'))[1]"
        raw = sql.Identifier(s.raw_schema)
        lines = sql.SQL(
            "SELECT DISTINCT l.source, l.line_no, " + named + " AS name FROM {}.raw_logs l WHERE "
        ).format(raw)
        ids = sql.SQL(
            "SELECT b.source, b.line_no, b.session_id AS name FROM {r}.raw_logs l "
            "JOIN {r}.log_line_sessions b USING (dataset, source, line_no) WHERE "
        ).format(r=raw)
        count = sql.SQL("SELECT name, count(*) FROM ({} {}) x WHERE name IS NOT NULL GROUP BY name")
        try:
            with db.connect_readonly(s.database_url, s.db_statement_timeout_ms) as conn:
                on = Counter(dict(conn.execute(count.format(lines, where), given).fetchall()))
                of = Counter(dict(conn.execute(count.format(ids, where), given).fetchall()))
        except psycopg.errors.UndefinedColumn:
            on, of = Counter(), Counter()
        out = Affected.of(on, of, limit)
        if not on and self.format != "HDFS":  # stored before machines were
            out.note = "The machine of each line is not stored yet; emberwatch data load adds it."
        return out

    def lines(
        self, *, pattern_id=None, start=None, end=None, first_line=None, last_line=None,
        text=None, errors_only=False, limit=20, newest=False, one_in=1,
    ) -> list[dict[str, Any]]:  # fmt: skip
        words = re.sub(r"<[^<>\s]*>", " ", text).split() if text else []
        if text and not words:
            raise ValueError("give at least one word to search for")
        # The fixed words of patterns are found through the index on patterns, in a moment.
        # Words in values need a look at every line, so that is done only for what is missing.
        fixed = [
            t for t, p in self.patterns.items()
            if words and all(w.lower() in p.template.lower() for w in words)
        ]  # fmt: skip
        if fixed:
            found = self._lines(
                pattern_id, start, end, first_line, last_line, [], errors_only, limit, newest,
                one_in, fixed,
            )  # fmt: skip
            if len(found) >= limit:
                return found
            try:
                return self._lines(
                    pattern_id, start, end, first_line, last_line, words, errors_only, limit,
                    newest, one_in,
                )  # fmt: skip
            except psycopg.errors.QueryCanceled:  # too many lines to look at in time
                return found
        return self._lines(
            pattern_id, start, end, first_line, last_line, words, errors_only, limit, newest, one_in
        )

    def _lines(
        self, pattern_id, start, end, first_line, last_line, words, errors_only, limit, newest,
        one_in, patterns=None,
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
        if errors_only:
            add("template_id = ANY(%s)", [t for t, p in self.patterns.items() if p.mostly_errors])
        if patterns is not None:
            add("template_id = ANY(%s)", patterns)
        for w in words:
            add("position(lower(%s) in lower(content_masked)) > 0", w)
        order = sql.SQL("DESC" if newest else "ASC")
        # Ordered by time: raw_logs has an index on it, and BGL is written in time order. Read
        # from its end the index starts with the rows without a time, so they are left out; a
        # condition such as NULLS LAST would sort millions of rows instead.
        if newest and self.timed:
            where.append(sql.SQL("ts IS NOT NULL"))
        table = sql.SQL("{}.raw_logs").format(sql.Identifier(self.settings.raw_schema))
        picks = joined = sql.SQL("")
        if one_in > 1:  # picked from the index alone, without reading millions of lines
            picks = sql.SQL(
                "WITH picks AS MATERIALIZED (SELECT source, line_no FROM {} "
                "WHERE dataset = %s AND mod(abs(hashint8(line_no)::bigint), %s) = 0) "
            ).format(table)
            joined = sql.SQL("JOIN picks USING (source, line_no) ")
            params = [self.name, one_in, *params]
        query = sql.SQL(
            "{}SELECT line_no, ts, level, component, template_id, content_masked "
            "FROM {} {}WHERE {} ORDER BY ts {o}, line_no {o} LIMIT %s"
        ).format(picks, table, joined, sql.SQL(" AND ").join(where), o=order)
        with self._connect() as conn:
            rows = conn.execute(query, [*params, limit]).fetchall()
        if newest:
            rows.reverse()
        return [
            {
                "line_no": n, "ts": str(ts) if ts else None, "level": level,
                "component": component, "layer": layer_of(self.format, component),
                "pattern_id": t, "text": masked,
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

    def add(self, source: LogSource, key: str | None = None) -> None:
        self._open[key or source.name] = (None, source)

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
                check_unpacked_size(path, MAX_UNPACKED)
                source = FileSource(path, minutes=self._minutes)
                self._open[log] = (now, source)
            return source


def dataset_name(log: str) -> str | None:
    """HDFS_v1 or BGL when the text names one of them, in any case."""
    return next((d for d in DATASETS if d.lower() == log.lower()), None)
