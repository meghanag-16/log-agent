"""Rewrite stored parameters that no longer match their line's final template.

Drain3 sometimes makes a template more general after some of its lines were stored (a
literal token becomes <*>). Those earlier lines keep the parameters of the older,
narrower template. This module derives the parameters again from the FINAL template,
with the same rule as the parser (a position is a parameter when the template token is
<*> or a masking placeholder such as <IP>), and updates only the rows that differ.

It runs per template, each in its own transaction, so a large table is never locked as a
whole and an interrupted run can simply be started again. The batch loader and the
stream consumer call it at the end of a run for the templates that changed during that
run; `log-agent-ingest refresh-params` checks every template.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg import sql

_UPDATE = """
WITH derived AS (
    SELECT l.source, l.line_no,
           array(
               SELECT msg.token
               FROM unnest(string_to_array(t.template, ' ')) WITH ORDINALITY AS tpl (token, pos)
               JOIN unnest(regexp_split_to_array(trim(l.content), '\\s+'))
                    WITH ORDINALITY AS msg (token, pos) ON msg.pos = tpl.pos
               WHERE tpl.token = '<*>'
                  OR (strpos(tpl.token, '<') > 0 AND strpos(tpl.token, '>') > 0)
               ORDER BY tpl.pos
           ) AS params
    FROM {s}.raw_logs AS l
    JOIN {s}.templates AS t ON t.template_id = l.template_id
    WHERE l.template_id = %s
)
UPDATE {s}.raw_logs AS r
SET params = d.params
FROM derived AS d
WHERE r.source = d.source AND r.line_no = d.line_no
  AND r.params IS DISTINCT FROM d.params
"""


@dataclass
class RefreshReport:
    templates_checked: int
    rows_updated: int
    by_template: dict[int, int]


def changed_templates(conn: psycopg.Connection, schema: str, since: datetime) -> list[int]:
    """Templates whose text was inserted or changed at or after the given time."""
    rows = conn.execute(
        sql.SQL(
            "SELECT template_id FROM {}.templates WHERE updated_at >= %s ORDER BY template_id"
        ).format(sql.Identifier(schema)),
        (since,),
    ).fetchall()
    return [int(r[0]) for r in rows]


def refresh_params(
    conn: psycopg.Connection,
    schema: str,
    template_ids: list[int] | None = None,
    log: Callable[[str], None] = print,
) -> RefreshReport:
    """Update stale params; template_ids=None checks every template."""
    s = sql.Identifier(schema)
    if template_ids is None:
        template_ids = [
            int(r[0])
            for r in conn.execute(
                sql.SQL("SELECT template_id FROM {}.templates ORDER BY template_id").format(s)
            ).fetchall()
        ]
    update = sql.SQL(_UPDATE).format(s=s)
    by_template: dict[int, int] = {}
    for tid in template_ids:
        with conn.transaction():
            n = conn.execute(update, (tid,)).rowcount
        if n:
            by_template[tid] = n
            log(f"template {tid}: {n:,} rows had outdated params")
    return RefreshReport(len(template_ids), sum(by_template.values()), by_template)
