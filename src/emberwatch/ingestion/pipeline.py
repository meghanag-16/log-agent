"""Stores log lines in PostgreSQL, for the batch loader and the API ingest endpoint.

The lines go through the shared steps of emberwatch.pipeline.lines; everything of a batch is
then written in one transaction: rows, session links, templates, the Drain3 state and the
checkpoint. A crash therefore leaves the whole batch or none.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

import psycopg
from psycopg import sql

from emberwatch import db
from emberwatch.ingestion.sessions import sessions_for
from emberwatch.logs.origin import machine
from emberwatch.parsing.template_parser import TemplateParser
from emberwatch.pipeline.lines import LogPipeline, Settings

_LOG_COLS = (
    "dataset",
    "source",
    "line_no",
    "ts",
    "pid",
    "level",
    "component",
    "label",
    "host",
    "content",
    "content_masked",
    "template_id",
    "params",
)


@dataclass
class BatchResult:
    lines_seen: int = 0
    lines_skipped: int = 0  # already at or below the checkpoint, or blank
    rows_inserted: int = 0  # new rows in raw_logs (0 on an exact re-run)
    session_links_inserted: int = 0


def _pid(fields: dict[str, str]) -> int | None:
    value = fields.get("Pid") or fields.get("PID") or ""
    return int(value) if value.isdecimal() and len(value) < 10 else None


def build_rows(
    pipeline: LogPipeline, dataset: str, source: str, lines: Iterable[tuple[int, str]]
) -> tuple[list[tuple], list[tuple], set[int]]:
    """Rows for raw_logs and log_line_sessions, and the template ids seen."""
    log_rows: list[tuple] = []
    session_rows: list[tuple] = []
    template_ids: set[int] = set()
    for ev in pipeline.events(lines):
        rec = ev.record
        template_ids.add(ev.template_id)
        log_rows.append(
            (
                dataset,
                source,
                rec.line_no,
                ev.ts,
                _pid(rec.fields),
                rec.level,
                rec.component,
                rec.fields.get("Label"),
                machine(rec),
                rec.content,
                ev.masked,
                ev.template_id,
                ev.params,
            )
        )
        session_rows.extend(
            (dataset, source, rec.line_no, sid) for sid in sessions_for(dataset, rec.content)
        )
    return log_rows, session_rows, template_ids


def process_batch(
    conn: psycopg.Connection,
    settings: Settings,
    parser: TemplateParser,
    schema: str,
    dataset: str,
    source: str,
    lines: list[tuple[int, str]],
) -> BatchResult:
    """Parse and store one batch of (line_no, line) pairs from one file of a dataset."""
    result = BatchResult(lines_seen=len(lines))
    checkpoint = db.get_checkpoint(conn, schema, dataset, source)
    todo = [(n, line) for n, line in lines if n > checkpoint]
    if not todo:
        result.lines_skipped = len(lines)
        return result

    s = sql.Identifier(schema)
    before = conn.execute(
        sql.SQL(
            "SELECT ts FROM {}.raw_logs WHERE dataset = %s AND source = %s AND line_no < %s "
            "ORDER BY line_no DESC LIMIT 1"
        ).format(s),
        (dataset, source, todo[0][0]),
    ).fetchone()
    pipeline = LogPipeline(settings, parser, before[0] if before else None)
    log_rows, session_rows, template_ids = build_rows(pipeline, dataset, source, todo)
    result.lines_skipped = len(lines) - len(log_rows)

    with conn.transaction(), conn.cursor() as cur:
        # COPY is the fastest way into PostgreSQL but has no ON CONFLICT, so rows go to a
        # temporary table first and are then inserted with ON CONFLICT DO NOTHING.
        cur.execute(
            sql.SQL(
                "CREATE TEMP TABLE IF NOT EXISTS incoming_logs "
                "(LIKE {}.raw_logs INCLUDING DEFAULTS) ON COMMIT DELETE ROWS"
            ).format(s)
        )
        cur.execute(
            sql.SQL(
                "CREATE TEMP TABLE IF NOT EXISTS incoming_sessions "
                "(LIKE {}.log_line_sessions) ON COMMIT DELETE ROWS"
            ).format(s)
        )
        cols = sql.SQL(", ").join(map(sql.Identifier, _LOG_COLS))
        with cur.copy(sql.SQL("COPY incoming_logs ({}) FROM STDIN").format(cols)) as cp:
            for row in log_rows:
                cp.write_row(row)
        with cur.copy(
            "COPY incoming_sessions (dataset, source, line_no, session_id) FROM STDIN"
        ) as cp:
            for row in session_rows:
                cp.write_row(row)

        cur.execute(
            sql.SQL(
                "INSERT INTO {}.raw_logs ({cols}) SELECT {cols} FROM incoming_logs "
                "ON CONFLICT (dataset, source, line_no) DO NOTHING"
            ).format(s, cols=cols)
        )
        result.rows_inserted = cur.rowcount
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.log_line_sessions (dataset, source, line_no, session_id) "
                "SELECT dataset, source, line_no, session_id FROM incoming_sessions "
                "ON CONFLICT DO NOTHING"
            ).format(s)
        )
        result.session_links_inserted = cur.rowcount

        # Templates can get more general as Drain3 sees more lines, so the latest text wins.
        cur.executemany(
            sql.SQL(
                "INSERT INTO {}.templates (dataset, template_id, template) VALUES (%s, %s, %s) "
                "ON CONFLICT (dataset, template_id) DO UPDATE SET template = EXCLUDED.template, "
                "updated_at = now() WHERE {}.templates.template IS DISTINCT FROM EXCLUDED.template"
            ).format(s, s),
            [(dataset, tid, parser.template(tid)) for tid in sorted(template_ids)],
        )
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.parser_states (dataset, state) VALUES (%s, %s) "
                "ON CONFLICT (dataset) DO UPDATE SET state = EXCLUDED.state, updated_at = now()"
            ).format(s),
            (dataset, parser.dump_state()),
        )
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.ingest_checkpoints (dataset, source, last_line_no) "
                "VALUES (%s, %s, %s) ON CONFLICT (dataset, source) DO UPDATE SET "
                "last_line_no = GREATEST({}.ingest_checkpoints.last_line_no, "
                "EXCLUDED.last_line_no), updated_at = now()"
            ).format(s, s),
            (dataset, source, max(n for n, _ in todo)),
        )
    return result
