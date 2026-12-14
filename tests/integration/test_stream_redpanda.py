"""Simulated stream: producer -> Redpanda -> consumer -> PostgreSQL.

Needs: docker compose --profile stream up -d
"""

import uuid

import pytest
from psycopg import sql

from log_agent.ingestion.batch import run_batch
from log_agent.ingestion.stream import consume, produce_file

pytestmark = [pytest.mark.integration, pytest.mark.redpanda]

N_LINES = 55


def _quiet(*_):
    pass


def _rows(conn, schema):
    return conn.execute(
        sql.SQL("SELECT count(*) FROM {}.raw_logs").format(sql.Identifier(schema))
    ).fetchone()[0]


def test_stream_loads_every_line_once(settings, ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    topic = f"test-{uuid.uuid4().hex[:8]}"
    path = fixtures_dir / "hdfs_sample.log"
    assert produce_file(settings.redpanda_brokers, topic, path, "sample", log=_quiet) == N_LINES

    r = consume(
        conn, schema, settings.redpanda_brokers, topic,
        group_id=f"g-{topic}", batch_size=10, idle_seconds=5, log=_quiet,
    )  # fmt: skip
    assert r.rows_inserted == N_LINES
    assert _rows(conn, schema) == N_LINES

    # A second consumer group re-reads the whole topic: nothing new is inserted.
    again = consume(
        conn, schema, settings.redpanda_brokers, topic,
        group_id=f"g2-{topic}", idle_seconds=5, log=_quiet,
    )  # fmt: skip
    assert again.lines_seen == N_LINES
    assert again.rows_inserted == 0
    assert _rows(conn, schema) == N_LINES


def test_stream_after_batch_adds_nothing(settings, ingest_schema, fixtures_dir):
    """Batch and stream share the (source, line_no) key, so they never double-insert."""
    conn, schema = ingest_schema
    path = fixtures_dir / "hdfs_sample.log"
    run_batch(conn, schema, path, "hdfs_sample.log", log=_quiet)
    topic = f"test-{uuid.uuid4().hex[:8]}"
    produce_file(settings.redpanda_brokers, topic, path, "hdfs_sample.log", log=_quiet)
    r = consume(
        conn, schema, settings.redpanda_brokers, topic,
        group_id=f"g-{topic}", idle_seconds=5, log=_quiet,
    )  # fmt: skip
    assert r.lines_skipped == N_LINES
    assert r.rows_inserted == 0
