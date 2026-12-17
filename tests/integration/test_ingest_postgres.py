"""Batch ingestion against the real PostgreSQL container, in a throwaway schema."""

import pytest
from psycopg import sql

from log_agent import db
from log_agent.ingestion.batch import run_batch
from log_agent.ingestion.labels import load_labels

pytestmark = pytest.mark.integration

N_LINES = 55  # lines in tests/fixtures/hdfs_sample.log


def _count(conn, schema, table):
    q = sql.SQL("SELECT count(*) FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(table))
    return conn.execute(q).fetchone()[0]


def _quiet(*_):
    pass


def test_batch_load_stores_every_line(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    r = run_batch(
        conn, schema, fixtures_dir / "hdfs_sample.log", "sample", batch_size=10, log=_quiet
    )
    assert r.rows_inserted == N_LINES
    assert _count(conn, schema, "raw_logs") == N_LINES
    assert db.get_checkpoint(conn, schema, "sample") == N_LINES
    # The last line names two blocks.
    assert _count(conn, schema, "log_line_blocks") == N_LINES + 1


def test_rerun_inserts_nothing(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    path = fixtures_dir / "hdfs_sample.log"
    run_batch(conn, schema, path, "sample", log=_quiet)
    templates_before = _count(conn, schema, "templates")
    again = run_batch(conn, schema, path, "sample", log=_quiet)
    assert again.rows_inserted == 0
    assert _count(conn, schema, "raw_logs") == N_LINES
    assert _count(conn, schema, "templates") == templates_before


def test_partial_load_then_resume(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    path = fixtures_dir / "hdfs_sample.log"
    first = run_batch(conn, schema, path, "sample", max_lines=20, batch_size=7, log=_quiet)
    assert first.rows_inserted == 20
    rest = run_batch(conn, schema, path, "sample", log=_quiet)
    assert rest.rows_inserted == N_LINES - 20
    assert _count(conn, schema, "raw_logs") == N_LINES


def test_template_ids_survive_a_restart(ingest_schema, fixtures_dir):
    """Parser state is saved in the database, so a fresh process reuses the same ids."""
    conn, schema = ingest_schema
    path = fixtures_dir / "hdfs_sample.log"
    run_batch(conn, schema, path, "a", log=_quiet)
    run_batch(conn, schema, path, "b", log=_quiet)  # new parser loaded from saved state
    s = sql.Identifier(schema)
    differing = conn.execute(
        sql.SQL(
            "SELECT count(*) FROM {s}.raw_logs a JOIN {s}.raw_logs b "
            "ON a.line_no = b.line_no AND a.source = 'a' AND b.source = 'b' "
            "WHERE a.template_id <> b.template_id"
        ).format(s=s)
    ).fetchone()[0]
    assert differing == 0


def test_masked_content_and_params(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    run_batch(conn, schema, fixtures_dir / "hdfs_sample.log", "sample", log=_quiet)
    masked, params = conn.execute(
        sql.SQL(
            "SELECT content_masked, params FROM {}.raw_logs WHERE source = 'sample' AND line_no = 2"
        ).format(sql.Identifier(schema))
    ).fetchone()
    assert masked.startswith("Receiving block <BLOCK_ID> src: /<IP>:")
    assert "blk_1111111111111111111" in params


def test_labels_are_upserted(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    path = fixtures_dir / "anomaly_label_sample.csv"
    assert load_labels(conn, schema, path) == 4
    load_labels(conn, schema, path)
    assert _count(conn, schema, "block_labels") == 4
    n_anomalies = conn.execute(
        sql.SQL("SELECT count(*) FROM {}.block_labels WHERE is_anomaly").format(
            sql.Identifier(schema)
        )
    ).fetchone()[0]
    assert n_anomalies == 1


def test_only_one_ingest_at_a_time(settings):
    with db.connect(settings.database_url) as a, db.connect(settings.database_url) as b:
        assert db.try_ingest_lock(a)
        assert not db.try_ingest_lock(b)


def test_time_and_template_indexes_exist(ingest_schema):
    conn, schema = ingest_schema
    names = {
        r[0]
        for r in conn.execute(
            "SELECT indexname FROM pg_indexes WHERE schemaname = %s AND tablename = 'raw_logs'",
            (schema,),
        )
    }
    assert {"raw_logs_ts_idx", "raw_logs_template_id_idx"} <= names
    db.create_tables(conn, schema)  # running the setup again must not fail
