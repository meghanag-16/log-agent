"""Compare template counts in the window before a deploy time with the window after it.

The SQL here only aggregates: it sums the dbt table template_minute_counts over the two
windows. Deciding which templates are new, vanished or spiking happens in plain Python
(classify), so the rules can be unit tested without a database.

Windows are whole minutes: before = [at - before_minutes, at), after = [at, at + after_minutes).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import psycopg
from psycopg import sql

CHANGE_ORDER = ("new", "spike", "vanished")


@dataclass(frozen=True)
class WindowSpec:
    at: datetime
    before_minutes: int = 60
    after_minutes: int = 60

    def __post_init__(self):
        if self.before_minutes < 1 or self.after_minutes < 1:
            raise ValueError("both windows must be at least 1 minute long")
        if self.at != truncate_to_minute(self.at):
            raise ValueError("the deploy time must be a whole minute; use truncate_to_minute")

    @property
    def start(self) -> datetime:
        return self.at - timedelta(minutes=self.before_minutes)

    @property
    def end(self) -> datetime:
        return self.at + timedelta(minutes=self.after_minutes)


@dataclass(frozen=True)
class TemplateWindowCount:
    template_id: int
    template: str
    is_error: bool
    n_before: int
    n_after: int
    first_ts: datetime | None  # first line of this template anywhere in the log


@dataclass(frozen=True)
class TemplateChange:
    template_id: int
    template: str
    is_error: bool
    change: str  # 'new', 'spike' or 'vanished'
    n_before: int
    n_after: int
    share_before: float  # share of all lines in the before window
    share_after: float
    ratio: float | None  # share_after / share_before; None when the template is new
    seen_earlier: bool  # a new template that already appeared before the before window


@dataclass(frozen=True)
class DiffResult:
    window: WindowSpec
    lines_before: int
    lines_after: int
    error_lines_before: int
    error_lines_after: int
    changes: list[TemplateChange]
    spike_ratio: float
    min_count: int

    @property
    def error_share_before(self) -> float:
        return self.error_lines_before / self.lines_before if self.lines_before else 0.0

    @property
    def error_share_after(self) -> float:
        return self.error_lines_after / self.lines_after if self.lines_after else 0.0

    def selected(self, errors_only: bool = True) -> list[TemplateChange]:
        return [c for c in self.changes if c.is_error or not errors_only]


def truncate_to_minute(ts: datetime) -> datetime:
    return ts.replace(second=0, microsecond=0)


def classify(
    rows: list[TemplateWindowCount],
    window_start: datetime,
    spike_ratio: float = 3.0,
    min_count: int = 10,
) -> list[TemplateChange]:
    """Sort templates into new, spike and vanished.

    new       no lines before, at least one after
    vanished  at least one line before, none after
    spike     present in both, at least min_count lines after, and its share of all lines
              grew by at least spike_ratio. Shares are used instead of raw counts because
              HDFS_v1 traffic varies more than 30x between hours: a busy hour would
              otherwise make every template look like a spike.
    """
    if spike_ratio <= 1:
        raise ValueError("spike_ratio must be greater than 1")
    if min_count < 1:
        raise ValueError("min_count must be at least 1")
    total_before = sum(r.n_before for r in rows)
    total_after = sum(r.n_after for r in rows)
    changes = []
    for r in rows:
        share_before = r.n_before / total_before if total_before else 0.0
        share_after = r.n_after / total_after if total_after else 0.0
        ratio = share_after / share_before if share_before else None
        if r.n_before == 0 and r.n_after > 0:
            change = "new"
        elif r.n_before > 0 and r.n_after == 0:
            change = "vanished"
        elif r.n_after >= min_count and ratio is not None and ratio >= spike_ratio:
            change = "spike"
        else:
            continue
        seen_earlier = change == "new" and r.first_ts is not None and r.first_ts < window_start
        changes.append(
            TemplateChange(
                r.template_id, r.template, r.is_error, change, r.n_before, r.n_after,
                share_before, share_after, ratio, seen_earlier,
            )
        )  # fmt: skip
    changes.sort(
        key=lambda c: (CHANGE_ORDER.index(c.change), not c.is_error, -c.n_after, -c.n_before)
    )
    return changes


def data_range(conn: psycopg.Connection, dbt_schema: str) -> tuple[datetime, datetime] | None:
    """First and last minute that hold log lines, or None when nothing is loaded."""
    try:
        lo, hi = conn.execute(
            sql.SQL("SELECT min(minute), max(minute) FROM {}.minute_totals").format(
                sql.Identifier(dbt_schema)
            )
        ).fetchone()
    except psycopg.errors.UndefinedTable as exc:
        raise RuntimeError(
            f"{dbt_schema}.minute_totals does not exist; run dbt build first"
        ) from exc
    return None if lo is None else (lo, hi)


def load_window_counts(
    conn: psycopg.Connection, dbt_schema: str, window: WindowSpec
) -> list[TemplateWindowCount]:
    d = sql.Identifier(dbt_schema)
    query = sql.SQL(
        """
        SELECT f.template_id, f.template, f.is_error,
               coalesce(sum(c.n_lines) FILTER (WHERE c.minute < %(at)s), 0) AS n_before,
               coalesce(sum(c.n_lines) FILTER (WHERE c.minute >= %(at)s), 0) AS n_after,
               f.first_ts
        FROM {d}.template_minute_counts AS c
        JOIN {d}.template_error_flags AS f ON f.template_id = c.template_id
        WHERE c.minute >= %(start)s AND c.minute < %(end)s
        GROUP BY f.template_id, f.template, f.is_error, f.first_ts
        ORDER BY f.template_id
        """
    ).format(d=d)
    try:
        rows = conn.execute(
            query, {"at": window.at, "start": window.start, "end": window.end}
        ).fetchall()
    except psycopg.errors.UndefinedTable as exc:
        raise RuntimeError(
            f"deploy-diff tables are missing in {dbt_schema}; run dbt build first"
        ) from exc
    return [
        TemplateWindowCount(int(t), tpl, bool(e), int(b), int(a), first)
        for t, tpl, e, b, a, first in rows
    ]


def run_diff(
    conn: psycopg.Connection,
    dbt_schema: str,
    window: WindowSpec,
    spike_ratio: float = 3.0,
    min_count: int = 10,
) -> DiffResult:
    rows = load_window_counts(conn, dbt_schema, window)
    lines_before = sum(r.n_before for r in rows)
    lines_after = sum(r.n_after for r in rows)
    if lines_before == 0 or lines_after == 0:
        empty = "before" if lines_before == 0 else "after"
        rng = data_range(conn, dbt_schema)
        covers = f"the log covers {rng[0]} to {rng[1]}" if rng else "no log lines are loaded"
        raise ValueError(f"the {empty} window has no log lines ({covers}); pick another time")
    return DiffResult(
        window=window,
        lines_before=lines_before,
        lines_after=lines_after,
        error_lines_before=sum(r.n_before for r in rows if r.is_error),
        error_lines_after=sum(r.n_after for r in rows if r.is_error),
        changes=classify(rows, window.start, spike_ratio, min_count),
        spike_ratio=spike_ratio,
        min_count=min_count,
    )


def summarize(result: DiffResult, label: str = "simulated deploy") -> str:
    """One plain-English sentence built from the counts (no language model involved)."""
    w = result.window
    errors = result.selected(errors_only=True)
    n_new = sum(c.change == "new" for c in errors)
    n_never = sum(c.change == "new" and not c.seen_earlier for c in errors)
    n_spike = sum(c.change == "spike" for c in errors)
    n_gone = sum(c.change == "vanished" for c in errors)
    head = (
        f"After the {label} at {w.at:%Y-%m-%d %H:%M} "
        f"({w.before_minutes} min before vs {w.after_minutes} min after), "
    )
    if not errors:
        body = "no error templates appeared, vanished or spiked"
    else:
        parts = []
        if n_new:
            never = f" ({n_never} never seen before)" if n_never else ""
            parts.append(f"{n_new} new error template{'s' * (n_new != 1)} appeared{never}")
        if n_spike:
            parts.append(f"{n_spike} spiked")
        if n_gone:
            parts.append(f"{n_gone} vanished")
        body = ", ".join(parts)
    return (
        f"{head}{body}. Error lines went from {result.error_share_before:.2%} to "
        f"{result.error_share_after:.2%} of all lines."
    )
