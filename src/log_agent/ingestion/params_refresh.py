"""Rewrite stored parameters that no longer match their line's final template.

Drain3 sometimes makes a template more general after some of its lines were stored (a
literal token becomes <*>). Those earlier lines keep the parameters of the older,
narrower template. This module derives the parameters again from the FINAL template,
with the same rule as the parser (a position is a parameter when the template token is
<*> or a masking placeholder such as <IP>), and updates only the rows that differ.

It runs per template, each in its own transaction, so a large table is never locked as a
whole and an interrupted run can simply be started again. The batch loader calls it
at the end of a run for the templates that changed during that
run; `log-agent-ingest refresh-params` checks every template.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg import sql

# What Python's str.split() (and so Drain3) treats as whitespace; the dbt macro tokens()
# uses the same list. PostgreSQL's trim() removes spaces only.
_WS = r"[\s\u001c-\u001f\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]"
_UPDATE = """
WITH derived AS (
    SELECT l.dataset, l.source, l.line_no,
           array(
               SELECT msg.token
               FROM unnest(string_to_array(t.template, ' ')) WITH ORDINALITY AS tpl (token, pos)
               JOIN unnest(regexp_split_to_array(
                        regexp_replace(l.content, '^{ws}+|{ws}+$', '', 'g'), '{ws}+'
                    )) WITH ORDINALITY AS msg (token, pos) ON msg.pos = tpl.pos
               WHERE l.content !~ '^{ws}*$' AND (
                  tpl.token = '<*>'
                  OR (strpos(tpl.token, '<') > 0 AND strpos(tpl.token, '>') > 0))
               ORDER BY tpl.pos
           ) AS params
    FROM {s}.raw_logs AS l
    JOIN {s}.templates AS t ON t.dataset = l.dataset AND t.template_id = l.template_id
    WHERE l.dataset = %s AND l.template_id = %s
)
UPDATE {s}.raw_logs AS r
SET params = d.params
FROM derived AS d
WHERE r.dataset = d.dataset AND r.source = d.source AND r.line_no = d.line_no
  AND r.params IS DISTINCT FROM d.params
"""


@dataclass
class RefreshReport:
    templates_checked: int
    rows_updated: int
    by_template: dict[tuple[str, int], int]


Key = tuple[str, int]  # (dataset, template_id)


def changed_templates(conn: psycopg.Connection, schema: str, since: datetime) -> list[Key]:
    """Templates whose text was inserted or changed at or after the given time."""
    rows = conn.execute(
        sql.SQL(
            "SELECT dataset, template_id FROM {}.templates WHERE updated_at >= %s "
            "ORDER BY dataset, template_id"
        ).format(sql.Identifier(schema)),
        (since,),
    ).fetchall()
    return [(r[0], int(r[1])) for r in rows]


def refresh_params(
    conn: psycopg.Connection,
    schema: str,
    template_ids: list[Key] | None = None,
    log: Callable[[str], None] = print,
) -> RefreshReport:
    """Update stale params; template_ids=None checks every template."""
    s = sql.Identifier(schema)
    if template_ids is None:
        template_ids = [
            (r[0], int(r[1]))
            for r in conn.execute(
                sql.SQL(
                    "SELECT dataset, template_id FROM {}.templates ORDER BY dataset, template_id"
                ).format(s)
            ).fetchall()
        ]
    update = sql.SQL(_UPDATE).format(s=s, ws=sql.SQL(_WS))
    by_template: dict[Key, int] = {}
    for key in template_ids:
        with conn.transaction():
            n = conn.execute(update, key).rowcount
        if n:
            by_template[key] = n
            log(f"{key[0]} template {key[1]}: {n:,} rows had outdated params")
    return RefreshReport(len(template_ids), sum(by_template.values()), by_template)
