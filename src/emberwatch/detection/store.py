"""Tables for detection results, in their own schema (DETECTION_SCHEMA, default "detection").

model_runs holds one row per trained model with its settings and test metrics.
anomalies holds the blocks each run flagged, with the score, so later features (the API,
the dashboard and the agent) can list and explain them.
"""

from __future__ import annotations

import json
import uuid

import psycopg
from psycopg import sql

from emberwatch.detection.metrics import Metrics

_DDL = """
CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.model_runs (
    run_id           uuid             PRIMARY KEY,
    model            text             NOT NULL,
    split            text             NOT NULL,  -- 'time' or 'random'
    created_at       timestamptz      NOT NULL DEFAULT now(),
    params           jsonb            NOT NULL,
    vocabulary       integer[]        NOT NULL,  -- template ids, in feature column order
    threshold        double precision NOT NULL,
    n_train          integer          NOT NULL,
    n_test           integer          NOT NULL,
    n_test_anomalies integer          NOT NULL,
    precision        double precision NOT NULL,  -- on the test blocks only
    recall           double precision NOT NULL,
    f1               double precision NOT NULL,
    tp               integer          NOT NULL,
    fp               integer          NOT NULL,
    fn               integer          NOT NULL,
    tn               integer          NOT NULL,
    train_seconds    double precision NOT NULL,
    model_path       text
);

-- Flagged blocks only. split tells whether the block was in the training or test part,
-- because a supervised model has seen the labels of its training blocks.
CREATE TABLE IF NOT EXISTS {schema}.anomalies (
    run_id     uuid             NOT NULL REFERENCES {schema}.model_runs ON DELETE CASCADE,
    block_id   text             NOT NULL,
    score      double precision NOT NULL,
    split      text             NOT NULL CHECK (split IN ('train', 'test')),
    is_anomaly boolean          NOT NULL,  -- the HDFS label, kept for evaluation views
    PRIMARY KEY (run_id, block_id)
);
"""


def create_tables(conn: psycopg.Connection, schema: str) -> None:
    with conn.transaction():
        conn.execute(sql.SQL(_DDL).format(schema=sql.Identifier(schema)))


def save_run(
    conn: psycopg.Connection,
    schema: str,
    *,
    model: str,
    split: str,
    params: dict,
    vocabulary: list[int],
    threshold: float,
    n_train: int,
    n_test: int,
    n_test_anomalies: int,
    metrics: Metrics,
    train_seconds: float,
    model_path: str | None,
    flagged: list[tuple[str, float, str, bool]],
    run_id: uuid.UUID | None = None,
) -> uuid.UUID:
    """Store a run and its flagged blocks (block_id, score, split, is_anomaly) together."""
    run_id = run_id or uuid.uuid4()
    s = sql.Identifier(schema)
    m = metrics
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.model_runs (run_id, model, split, params, vocabulary, threshold, "
                "n_train, n_test, n_test_anomalies, precision, recall, f1, tp, fp, fn, tn, "
                "train_seconds, model_path) VALUES "
                "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
            ).format(s),
            (
                run_id, model, split, json.dumps(params), vocabulary, threshold,
                n_train, n_test, n_test_anomalies, m.precision, m.recall, m.f1,
                m.tp, m.fp, m.fn, m.tn, train_seconds, model_path,
            ),
        )  # fmt: skip
        with cur.copy(
            sql.SQL(
                "COPY {}.anomalies (run_id, block_id, score, split, is_anomaly) FROM STDIN"
            ).format(s)
        ) as cp:
            for block_id, score, part, is_anomaly in flagged:
                cp.write_row((run_id, block_id, score, part, is_anomaly))
    return run_id
