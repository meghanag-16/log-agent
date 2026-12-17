"""Full ingestion flow on the sample file: batch load -> labels -> dbt build.

dbt builds its models and runs every data-quality test in throwaway schemas,
which are dropped afterwards.
"""

from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner
from psycopg import sql

from log_agent.ingestion.batch import run_batch
from log_agent.ingestion.labels import load_labels
from log_agent.parsing.template_parser import extract_params, variable_positions

pytestmark = pytest.mark.e2e

DBT_DIR = Path(__file__).resolve().parents[2] / "dbt"


def _dbt_build(target_dir: Path) -> bool:
    res = dbtRunner().invoke(
        [
            "build",
            "--project-dir", str(DBT_DIR),
            "--profiles-dir", str(DBT_DIR),
            "--target-path", str(target_dir),
            "--log-path", str(target_dir / "logs"),
        ]
    )  # fmt: skip
    return res.success


def test_ingest_then_dbt_build(ingest_schema, fixtures_dir, monkeypatch, tmp_path):
    conn, schema = ingest_schema
    run_batch(
        conn, schema, fixtures_dir / "hdfs_sample.log", "hdfs_sample.log", log=lambda *_: None
    )
    load_labels(conn, schema, fixtures_dir / "anomaly_label_sample.csv")

    analytics = f"{schema}_analytics"
    monkeypatch.setenv("RAW_SCHEMA", schema)
    monkeypatch.setenv("DBT_SCHEMA", analytics)
    try:
        assert _dbt_build(tmp_path), "dbt build failed; see the dbt output above"
        rows = conn.execute(
            sql.SQL(
                "SELECT block_id, n_events, is_anomaly, cardinality(template_ids) "
                "FROM {}.block_sequences ORDER BY block_id"
            ).format(sql.Identifier(analytics))
        ).fetchall()
        assert len(rows) == 4
        by_id = {r[0]: r for r in rows}
        anomaly = by_id["blk_-4444444444444444444"]
        assert anomaly[2] is True
        assert anomaly[1] == anomaly[3] == 16  # 13 normal events + 3 error lines
        assert by_id["blk_3333333333333333333"][1] == 14  # 13 + the delete line
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(analytics)))


def test_params_view_matches_the_python_parser(ingest_schema, fixtures_dir, monkeypatch, tmp_path):
    """line_params must derive the same values as the Python parser would from the final
    template, and must correct a stored params array that lags it."""
    conn, schema = ingest_schema
    run_batch(
        conn, schema, fixtures_dir / "hdfs_sample.log", "hdfs_sample.log", log=lambda *_: None
    )
    load_labels(conn, schema, fixtures_dir / "anomaly_label_sample.csv")
    r = sql.Identifier(schema)
    conn.execute(sql.SQL("UPDATE {}.raw_logs SET params = '{{}}' WHERE line_no = 2").format(r))
    analytics = f"{schema}_analytics"
    monkeypatch.setenv("RAW_SCHEMA", schema)
    monkeypatch.setenv("DBT_SCHEMA", analytics)
    try:
        assert _dbt_build(tmp_path), "dbt build failed; see the dbt output above"
        rows = conn.execute(
            sql.SQL(
                "SELECT p.line_no, p.params, p.params_changed, l.content, t.template "
                "FROM {a}.line_params AS p "
                "JOIN {r}.raw_logs AS l USING (source, line_no) "
                "JOIN {r}.templates AS t ON t.template_id = l.template_id"
            ).format(a=sql.Identifier(analytics), r=r)
        ).fetchall()
        assert len(rows) == 55
        for line_no, params, _changed, content, template in rows:
            assert params == extract_params(content, variable_positions(template)), line_no
        by_line = {row[0]: row for row in rows}
        assert by_line[2][2] is True and by_line[2][1]  # the emptied array is re-derived
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(analytics)))


def test_dbt_tests_catch_unmasked_text(ingest_schema, fixtures_dir, monkeypatch, tmp_path):
    """A planted unmasked IP must make the data-quality tests fail."""
    conn, schema = ingest_schema
    run_batch(
        conn, schema, fixtures_dir / "hdfs_sample.log", "hdfs_sample.log", log=lambda *_: None
    )
    load_labels(conn, schema, fixtures_dir / "anomaly_label_sample.csv")
    conn.execute(
        sql.SQL(
            "UPDATE {}.raw_logs SET content_masked = 'leak 10.1.2.3 here' WHERE line_no = 1"
        ).format(sql.Identifier(schema))
    )
    analytics = f"{schema}_analytics"
    monkeypatch.setenv("RAW_SCHEMA", schema)
    monkeypatch.setenv("DBT_SCHEMA", analytics)
    try:
        assert not _dbt_build(tmp_path)
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(analytics)))
