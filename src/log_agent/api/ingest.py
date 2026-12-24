"""POST /ingest: posted log lines go through the same pipeline as the batch loader
(format parser, session ids, regex masking, Drain3, one transaction per
batch), so the API adds no second way of writing log data."""

from __future__ import annotations

import time
from typing import Any

import psycopg

from log_agent import db
from log_agent.ingestion import datasets
from log_agent.ingestion.batch import chunked
from log_agent.ingestion.params_refresh import changed_templates, refresh_params
from log_agent.ingestion.pipeline import process_batch
from log_agent.pipeline.lines import settings_for

BATCH_SIZE = 5_000


class IngestBusy(RuntimeError):
    """Another ingest (batch, consume, refresh-params or the API) holds the ingest lock."""


def ingest_lines(
    conn: psycopg.Connection,
    raw_schema: str,
    dataset: str,
    source: str,
    lines: list[str],
    first_line_no: int | None = None,
) -> dict[str, Any]:
    """Store lines numbered first_line_no, first_line_no + 1, ... for this source.

    Without first_line_no the lines continue after the source's checkpoint. Lines at or
    below the checkpoint are skipped and existing (source, line_no) keys are never
    inserted twice, so posting the same request again changes nothing.
    """
    db.create_tables(conn, raw_schema)
    if not db.try_ingest_lock(conn):
        raise IngestBusy("another ingest is running (it holds the ingest lock); try again later")
    started_db = conn.execute("SELECT now()").fetchone()[0]
    checkpoint = db.get_checkpoint(conn, raw_schema, dataset, source)
    first = first_line_no if first_line_no is not None else checkpoint + 1
    numbered = [(first + i, line.rstrip("\r\n")) for i, line in enumerate(lines)]
    cfg = settings_for(dataset, [line for _, line in numbered[:200]])
    parser = cfg.parser(db.load_parser_state(conn, raw_schema, dataset))
    templates_before = parser.cluster_count
    started = time.perf_counter()
    seen = skipped = inserted = links = 0
    for chunk in chunked(iter(numbered), BATCH_SIZE):
        r = process_batch(conn, cfg, parser, raw_schema, dataset, source, chunk)
        seen += r.lines_seen
        skipped += r.lines_skipped
        inserted += r.rows_inserted
        links += r.session_links_inserted
    refreshed = 0
    ids = changed_templates(conn, raw_schema, started_db)
    if ids:
        refreshed = refresh_params(conn, raw_schema, ids, log=lambda *_: None).rows_updated
    return {
        "dataset": dataset,
        "format": cfg.format,
        "source": source,
        "first_line_no": first,
        "last_line_no": first + len(lines) - 1,
        "lines_seen": seen,
        "lines_skipped": skipped,
        "rows_inserted": inserted,
        "session_links_inserted": links,
        "templates_total": parser.cluster_count,
        "templates_new": parser.cluster_count - templates_before,
        "params_rows_refreshed": refreshed,
        "seconds": round(time.perf_counter() - started, 3),
        "next": "run dbt build to include these lines in detection features and deploy-diff"
        if dataset in datasets.DATASETS
        else "stored; detection and deploy-diff read HDFS_v1 and BGL only",
    }
