"""Suggest candidate deploy times: the minutes where the share of error lines jumps most.

The stored logs have no deploy events, so the diff needs a time from somewhere. For every minute
of the log, SQL window frames over the dbt table minute_totals sum the lines and error
lines in the window before that minute and in the window after it. The minutes with the
largest rise in error share (percentage points) are returned, spaced apart so the list
does not show the same incident many times.

Error share difference is used, not a ratio, because a ratio explodes when the before
window has almost no error lines, which would rank tiny quiet periods first.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg import sql

from emberwatch.db import NotBuilt
from emberwatch.ingestion.datasets import SERVED_DATASET


@dataclass(frozen=True)
class Candidate:
    at: datetime
    lines_before: int
    error_lines_before: int
    lines_after: int
    error_lines_after: int

    @property
    def share_before(self) -> float:
        return self.error_lines_before / self.lines_before if self.lines_before else 0.0

    @property
    def share_after(self) -> float:
        return self.error_lines_after / self.lines_after if self.lines_after else 0.0

    @property
    def jump(self) -> float:
        return self.share_after - self.share_before


def pick_spaced(candidates: list[Candidate], top: int, min_gap_minutes: int) -> list[Candidate]:
    """Highest jumps first, skipping any candidate closer than min_gap_minutes to one
    already picked, so neighbouring minutes of one incident appear once."""
    picked: list[Candidate] = []
    for c in sorted(candidates, key=lambda c: (-c.jump, c.at)):
        if len(picked) >= top:
            break
        if c.jump <= 0:
            break
        if all(abs((c.at - p.at).total_seconds()) >= min_gap_minutes * 60 for p in picked):
            picked.append(c)
    return picked


def load_candidates(
    conn: psycopg.Connection,
    dbt_schema: str,
    before_minutes: int = 60,
    after_minutes: int = 60,
    min_error_lines: int = 10,
    dataset: str = SERVED_DATASET,
) -> list[Candidate]:
    """Every minute whose two windows lie fully inside the log, with both windows' totals."""
    if before_minutes < 1 or after_minutes < 1:
        raise ValueError("both windows must be at least 1 minute long")
    # Frame offsets must be constants in the SQL text; they are validated ints.
    before = sql.Literal(int(before_minutes))
    after_last = sql.Literal(int(after_minutes) - 1)
    query = sql.SQL(
        """
        WITH w AS (
            SELECT
                minute,
                sum(n_lines) OVER prev AS lines_before,
                sum(n_error_lines) OVER prev AS errors_before,
                sum(n_lines) OVER next AS lines_after,
                sum(n_error_lines) OVER next AS errors_after,
                row_number() OVER (ORDER BY minute) AS rn,
                count(*) OVER () AS n_minutes
            FROM {d}.minute_totals
            WHERE dataset = %s
            WINDOW
                prev AS (ORDER BY minute ROWS BETWEEN {before} PRECEDING AND 1 PRECEDING),
                next AS (ORDER BY minute ROWS BETWEEN CURRENT ROW AND {after_last} FOLLOWING)
        )
        SELECT minute, lines_before, errors_before, lines_after, errors_after
        FROM w
        WHERE rn > {before}
          AND rn + {after_last} <= n_minutes
          AND lines_before > 0
          AND lines_after > 0
          AND errors_after >= %s
        ORDER BY minute
        """
    ).format(d=sql.Identifier(dbt_schema), before=before, after_last=after_last)
    try:
        rows = conn.execute(query, (dataset, min_error_lines)).fetchall()
    except psycopg.errors.UndefinedTable as exc:
        raise NotBuilt(f"{dbt_schema}.minute_totals does not exist; run dbt build first") from exc
    return [Candidate(m, int(lb), int(eb), int(la), int(ea)) for m, lb, eb, la, ea in rows]


def suggest(
    conn: psycopg.Connection,
    dbt_schema: str,
    before_minutes: int = 60,
    after_minutes: int = 60,
    top: int = 5,
    min_error_lines: int = 10,
    dataset: str = SERVED_DATASET,
) -> list[Candidate]:
    candidates = load_candidates(
        conn, dbt_schema, before_minutes, after_minutes, min_error_lines, dataset
    )
    return pick_spaced(candidates, top, max(before_minutes, after_minutes))
