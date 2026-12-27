"""Full detection flow on a synthetic HDFS-style log:
batch load -> labels -> dbt build (features, saved split, data-quality tests) -> train both
detectors on the chronological split -> results stored. Everything runs in throwaway schemas.
"""

from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner
from psycopg import sql

from emberwatch.detection.runner import run_detection
from emberwatch.ingestion.batch import ingest
from emberwatch.ingestion.labels import load_labels

pytestmark = pytest.mark.e2e

DBT_DIR = Path(__file__).resolve().parents[2] / "dbt"


def test_ingest_build_and_detect(ingest_schema, synthetic_hdfs, monkeypatch, tmp_path):
    conn, schema = ingest_schema
    log_path, label_path, n_blocks, n_anomalies = synthetic_hdfs
    ingest(conn, schema, "HDFS_v1", log_path, log=lambda *_: None)
    load_labels(conn, schema, "HDFS_v1", label_path.parent)

    analytics, detection = f"{schema}_analytics", f"{schema}_det"
    monkeypatch.setenv("RAW_SCHEMA", schema)
    monkeypatch.setenv("DBT_SCHEMA", analytics)
    try:
        res = dbtRunner().invoke(
            [
                "build",
                "--project-dir", str(DBT_DIR),
                "--profiles-dir", str(DBT_DIR),
                "--target-path", str(tmp_path / "target"),
                "--log-path", str(tmp_path / "logs"),
            ]
        )  # fmt: skip
        assert res.success, "dbt build failed; see the dbt output above"

        a = sql.Identifier(analytics)
        n_train, n_test, newest_train, oldest_test = conn.execute(
            sql.SQL(
                "SELECT count(*) FILTER (WHERE split_time = 'train'), "
                "count(*) FILTER (WHERE split_time = 'test'), "
                "max(first_ts) FILTER (WHERE split_time = 'train'), "
                "min(first_ts) FILTER (WHERE split_time = 'test') FROM {}.session_splits"
            ).format(a)
        ).fetchone()
        assert (n_train, n_test) == (n_blocks * 4 // 5, n_blocks // 5)
        assert newest_train <= oldest_test

        results = run_detection(conn, analytics, detection, split="time", log=lambda *_: None)
        by_model = {r.model: r for r in results}
        rf = by_model["random_forest"]
        assert rf.metrics.f1 == 1.0
        assert rf.metrics.tp == n_anomalies // 5  # the anomalies in the newest 20%
        n_flagged = conn.execute(
            sql.SQL("SELECT count(*) FROM {}.anomalies WHERE run_id = %s").format(
                sql.Identifier(detection)
            ),
            (rf.run_id,),
        ).fetchone()[0]
        assert n_flagged == n_anomalies
    finally:
        for s in (analytics, detection):
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(s)))
