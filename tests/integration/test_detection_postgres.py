"""Detection against the real PostgreSQL container, on tables written directly.

The two dbt tables that training reads are created by hand in a throwaway schema,
so this test does not depend on dbt. Results go to a second throwaway schema.
"""

import uuid

import pytest
from psycopg import sql

from emberwatch.detection.runner import run_detection

pytestmark = pytest.mark.integration


@pytest.fixture
def feature_schemas(ingest_schema):
    conn, base = ingest_schema
    features, results = f"{base}_feat", f"{base}_det"
    f = sql.Identifier(features)
    conn.execute(sql.SQL("CREATE SCHEMA {}").format(f))
    conn.execute(
        sql.SQL(
            "CREATE TABLE {}.session_splits (dataset text, session_id text, first_ts timestamp, "
            "is_anomaly boolean, split_time text, split_random text)"
        ).format(f)
    )
    conn.execute(
        sql.SQL(
            "CREATE TABLE {}.session_event_counts (dataset text, session_id text, "
            "template_id int, n_events bigint)"
        ).format(f)
    )
    splits, counts = [], []
    for i in range(120):
        block = f"blk_{i}"
        is_anomaly = i % 6 == 5
        part = "train" if i < 96 else "test"
        splits.append(("HDFS_v1", block, is_anomaly, part, part))
        counts += [("HDFS_v1", block, 1, 3), ("HDFS_v1", block, 2, 3)]
        if is_anomaly:
            counts.append(("HDFS_v1", block, 9, 4))  # an error template only anomalies have
    # Another dataset's sessions with the same ids must not leak into HDFS_v1 training.
    splits.append(("other", "blk_0", True, "train", "train"))
    counts.append(("other", "blk_0", 77, 1))
    with conn.cursor() as cur:
        cur.executemany(
            sql.SQL("INSERT INTO {}.session_splits VALUES (%s, %s, now(), %s, %s, %s)").format(f),
            splits,
        )
        cur.executemany(
            sql.SQL("INSERT INTO {}.session_event_counts VALUES (%s, %s, %s, %s)").format(f),
            counts,
        )
    try:
        yield conn, features, results
    finally:
        for s in (features, results):
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(s)))


def test_runs_and_flagged_blocks_are_stored(feature_schemas, tmp_path):
    conn, features, results = feature_schemas
    out = run_detection(conn, features, results, model_dir=tmp_path, log=lambda *_: None)
    assert [r.model for r in out] == ["isolation_forest", "random_forest"]
    rf = out[1]
    assert rf.metrics.f1 == 1.0
    assert (tmp_path / f"{rf.run_id}.joblib").exists()

    r = sql.Identifier(results)
    n_runs = conn.execute(sql.SQL("SELECT count(*) FROM {}.model_runs").format(r)).fetchone()[0]
    assert n_runs == 2
    flagged = conn.execute(
        sql.SQL("SELECT block_id, split FROM {}.anomalies WHERE run_id = %s").format(r),
        (rf.run_id,),
    ).fetchall()
    assert {b for b, _ in flagged} == {f"blk_{i}" for i in range(120) if i % 6 == 5}
    assert {p for _, p in flagged} == {"train", "test"}


def test_same_seed_gives_same_metrics(feature_schemas):
    conn, features, results = feature_schemas
    a = run_detection(conn, features, results, models=("isolation_forest",), log=lambda *_: None)
    b = run_detection(conn, features, results, models=("isolation_forest",), log=lambda *_: None)
    assert a[0].metrics == b[0].metrics
    assert isinstance(a[0].run_id, uuid.UUID) and a[0].run_id != b[0].run_id


def test_missing_features_give_a_clear_error(ingest_schema):
    conn, base = ingest_schema
    conn.execute(
        sql.SQL(
            "CREATE TABLE {}.session_splits (dataset text, session_id text, first_ts timestamp, "
            "is_anomaly boolean, split_time text, split_random text)"
        ).format(sql.Identifier(base))
    )
    conn.execute(
        sql.SQL(
            "CREATE TABLE {}.session_event_counts (dataset text, session_id text, "
            "template_id int, n_events int)"
        ).format(sql.Identifier(base))
    )
    with pytest.raises(RuntimeError, match="then run dbt build"):
        run_detection(conn, base, f"{base}_det", log=lambda *_: None)
    conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(f"{base}_det")))
