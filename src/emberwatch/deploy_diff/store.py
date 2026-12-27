"""Saved deploy-diffs, in their own schema (DIFF_SCHEMA, default "deploy_diff").

diff_runs holds one row per diff with its windows, thresholds and totals, and
diff_templates holds every template that changed in it (errors and non-errors, so a
reader can filter either way). The plain-English summary comes from the agent's
explanation of the diff (set_summary); it stays NULL when the model was not reachable.
Later features (the API and the dashboard) show a diff by its diff_id.
"""

from __future__ import annotations

import uuid

import psycopg
from psycopg import sql

from emberwatch.deploy_diff.windows import DiffResult
from emberwatch.ingestion.datasets import SERVED_DATASET

_DDL = """
CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.diff_runs (
    diff_id            uuid             PRIMARY KEY,
    created_at         timestamptz      NOT NULL DEFAULT now(),
    deploy_at          timestamp        NOT NULL,  -- same zone-less clock as the log lines
    deploy_label       text             NOT NULL,  -- 'simulated deploy': the stored logs name none
    time_source        text             NOT NULL CHECK (time_source IN ('typed', 'suggested')),
    before_minutes     integer          NOT NULL,
    after_minutes      integer          NOT NULL,
    spike_ratio        double precision NOT NULL,
    min_count          integer          NOT NULL,
    lines_before       bigint           NOT NULL,
    lines_after        bigint           NOT NULL,
    error_lines_before bigint           NOT NULL,
    error_lines_after  bigint           NOT NULL,
    summary            text  -- written by the agent (LLM); NULL until the diff is explained
);

-- Databases created before the summary came from the agent had it as NOT NULL.
ALTER TABLE {schema}.diff_runs ALTER COLUMN summary DROP NOT NULL;
-- Diffs saved before BGL could be compared are all about HDFS_v1.
ALTER TABLE {schema}.diff_runs ADD COLUMN IF NOT EXISTS dataset text NOT NULL DEFAULT 'HDFS_v1';

CREATE TABLE IF NOT EXISTS {schema}.diff_templates (
    diff_id      uuid             NOT NULL REFERENCES {schema}.diff_runs ON DELETE CASCADE,
    template_id  integer          NOT NULL,
    template     text             NOT NULL,
    change       text             NOT NULL CHECK (change IN ('new', 'spike', 'vanished')),
    is_error     boolean          NOT NULL,
    n_before     bigint           NOT NULL,
    n_after      bigint           NOT NULL,
    share_before double precision NOT NULL,
    share_after  double precision NOT NULL,
    ratio        double precision,           -- NULL for new templates
    seen_earlier boolean          NOT NULL,  -- new in the window but seen earlier in the log
    PRIMARY KEY (diff_id, template_id)
);
"""


def create_tables(conn: psycopg.Connection, schema: str) -> None:
    with conn.transaction():
        conn.execute(sql.SQL(_DDL).format(schema=sql.Identifier(schema)))


def save_diff(
    conn: psycopg.Connection,
    schema: str,
    result: DiffResult,
    summary: str | None = None,
    time_source: str = "typed",
    label: str = "simulated deploy",
    dataset: str = SERVED_DATASET,
) -> uuid.UUID:
    diff_id = uuid.uuid4()
    s = sql.Identifier(schema)
    w = result.window
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.diff_runs (diff_id, dataset, deploy_at, deploy_label, time_source, "
                "before_minutes, after_minutes, spike_ratio, min_count, lines_before, "
                "lines_after, error_lines_before, error_lines_after, summary) VALUES "
                "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
            ).format(s),
            (
                diff_id, dataset, w.at, label, time_source, w.before_minutes, w.after_minutes,
                result.spike_ratio, result.min_count, result.lines_before, result.lines_after,
                result.error_lines_before, result.error_lines_after, summary,
            ),
        )  # fmt: skip
        cur.executemany(
            sql.SQL(
                "INSERT INTO {}.diff_templates (diff_id, template_id, template, change, "
                "is_error, n_before, n_after, share_before, share_after, ratio, seen_earlier) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
            ).format(s),
            [
                (
                    diff_id, c.template_id, c.template, c.change, c.is_error, c.n_before,
                    c.n_after, c.share_before, c.share_after, c.ratio, c.seen_earlier,
                )
                for c in result.changes
            ],
        )  # fmt: skip
    return diff_id


def set_summary(conn: psycopg.Connection, schema: str, diff_id: uuid.UUID, summary: str) -> None:
    conn.execute(
        sql.SQL("UPDATE {}.diff_runs SET summary = %s WHERE diff_id = %s").format(
            sql.Identifier(schema)
        ),
        (summary, diff_id),
    )
