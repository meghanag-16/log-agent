"""The one processing path shared by the batch loader and the stream consumer.

For each line: split the header, pull out block IDs, mask sensitive values, parse the
masked message with Drain3, then write everything for the batch in one transaction:
rows, block links, templates, the Drain3 state and the checkpoint. A crash therefore
leaves either the whole batch or none of it.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

import psycopg
from psycopg import sql

from log_agent import db
from log_agent.masking.regex_masker import extract_block_ids, mask_text
from log_agent.parsing.hdfs_line import parse_line
from log_agent.parsing.template_parser import TemplateParser, extract_params

_LOG_COLS = (
    "source",
    "line_no",
    "ts",
    "pid",
    "level",
    "component",
    "content",
    "content_masked",
    "template_id",
    "params",
)


@dataclass
class BatchResult:
    lines_seen: int = 0
    lines_skipped: int = 0  # already at or below the checkpoint
    rows_inserted: int = 0  # new rows in raw_logs (0 on an exact re-run)
    block_links_inserted: int = 0


def build_rows(
    parser: TemplateParser, source: str, lines: Iterable[tuple[int, str]]
) -> tuple[list[tuple], list[tuple], set[int]]:
    log_rows: list[tuple] = []
    block_rows: list[tuple] = []
    template_ids: set[int] = set()
    for line_no, line in lines:
        rec = parse_line(line)
        masked = mask_text(rec.content)
        parsed = parser.parse(masked)
        template_ids.add(parsed.template_id)
        log_rows.append(
            (
                source,
                line_no,
                rec.ts,
                rec.pid,
                rec.level,
                rec.component,
                rec.content,
                masked,
                parsed.template_id,
                extract_params(rec.content, parsed.param_positions),
            )
        )
        block_rows.extend((source, line_no, b) for b in extract_block_ids(rec.content))
    return log_rows, block_rows, template_ids


def process_batch(
    conn: psycopg.Connection,
    parser: TemplateParser,
    schema: str,
    source: str,
    lines: list[tuple[int, str]],
) -> BatchResult:
    """Parse and store one batch of (line_no, line) pairs from one source."""
    result = BatchResult(lines_seen=len(lines))
    checkpoint = db.get_checkpoint(conn, schema, source)
    todo = [(n, line) for n, line in lines if n > checkpoint]
    result.lines_skipped = len(lines) - len(todo)
    if not todo:
        return result

    log_rows, block_rows, template_ids = build_rows(parser, source, todo)
    s = sql.Identifier(schema)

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
                "CREATE TEMP TABLE IF NOT EXISTS incoming_blocks "
                "(LIKE {}.log_line_blocks) ON COMMIT DELETE ROWS"
            ).format(s)
        )
        with cur.copy(
            sql.SQL("COPY incoming_logs ({}) FROM STDIN").format(
                sql.SQL(", ").join(map(sql.Identifier, _LOG_COLS))
            )
        ) as cp:
            for row in log_rows:
                cp.write_row(row)
        with cur.copy("COPY incoming_blocks (source, line_no, block_id) FROM STDIN") as cp:
            for row in block_rows:
                cp.write_row(row)

        cols = sql.SQL(", ").join(map(sql.Identifier, _LOG_COLS))
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.raw_logs ({cols}) SELECT {cols} FROM incoming_logs "
                "ON CONFLICT (source, line_no) DO NOTHING"
            ).format(s, cols=cols)
        )
        result.rows_inserted = cur.rowcount
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.log_line_blocks "
                "SELECT source, line_no, block_id FROM incoming_blocks ON CONFLICT DO NOTHING"
            ).format(s)
        )
        result.block_links_inserted = cur.rowcount

        # Templates can get more general as Drain3 sees more lines, so the latest text wins.
        cur.executemany(
            sql.SQL(
                "INSERT INTO {}.templates (template_id, template) VALUES (%s, %s) "
                "ON CONFLICT (template_id) DO UPDATE SET template = EXCLUDED.template, "
                "updated_at = now() WHERE {}.templates.template IS DISTINCT FROM EXCLUDED.template"
            ).format(s, s),
            [(tid, parser.template(tid)) for tid in sorted(template_ids)],
        )
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.parser_state (id, state) VALUES (1, %s) "
                "ON CONFLICT (id) DO UPDATE SET state = EXCLUDED.state, updated_at = now()"
            ).format(s),
            (parser.dump_state(),),
        )
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.ingest_checkpoints (source, last_line_no) VALUES (%s, %s) "
                "ON CONFLICT (source) DO UPDATE SET "
                "last_line_no = GREATEST({}.ingest_checkpoints.last_line_no, "
                "EXCLUDED.last_line_no), updated_at = now()"
            ).format(s, s),
            (source, max(n for n, _ in todo)),
        )
    return result
