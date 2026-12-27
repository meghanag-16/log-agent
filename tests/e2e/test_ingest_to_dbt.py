"""Full ingestion flow on the sample files: ingest -> labels -> dbt build.

dbt builds its models and runs every data-quality test in throwaway schemas,
which are dropped afterwards.
"""

import dataclasses
import shutil
from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner
from psycopg import sql

from emberwatch.config import load_settings
from emberwatch.ingestion.batch import ingest
from emberwatch.ingestion.labels import load_labels
from emberwatch.logs.errors import is_error
from emberwatch.parsing.template_parser import extract_params, variable_positions
from emberwatch.pipeline.analysis import analyse_file
from emberwatch.sources import StoredSource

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


def _label_dir(fixtures_dir, tmp_path):
    d = tmp_path / "labels"
    d.mkdir(exist_ok=True)
    shutil.copy(fixtures_dir / "anomaly_label_sample.csv", d / "anomaly_label.csv")
    return d


def test_ingest_then_dbt_build(ingest_schema, fixtures_dir, monkeypatch, tmp_path):
    """Two datasets side by side: HDFS_v1 (sessions with labels) and BGL (line labels,
    time windows). Each must get its own sessions, windows and minute metrics. Own logs in
    the same tables stay out of the models."""
    conn, schema = ingest_schema
    ingest(conn, schema, "HDFS_v1", fixtures_dir / "hdfs_sample.log", log=lambda *_: None)
    ingest(conn, schema, "BGL", fixtures_dir / "loghub" / "BGL.log", log=lambda *_: None)
    own = tmp_path / "own.log"
    own.write_text("2026-12-19 10:00:00 ERROR disk is full\n", encoding="utf-8")
    ingest(conn, schema, "my-service", own, log=lambda *_: None)
    load_labels(conn, schema, "HDFS_v1", _label_dir(fixtures_dir, tmp_path))

    analytics = f"{schema}_analytics"
    monkeypatch.setenv("RAW_SCHEMA", schema)
    monkeypatch.setenv("DBT_SCHEMA", analytics)
    try:
        assert _dbt_build(tmp_path), "dbt build failed; see the dbt output above"
        rows = conn.execute(
            sql.SQL(
                "SELECT session_id, n_events, is_anomaly, cardinality(template_ids) "
                "FROM {}.session_sequences ORDER BY session_id"
            ).format(sql.Identifier(analytics))
        ).fetchall()
        assert len(rows) == 4
        by_id = {r[0]: r for r in rows}
        anomaly = by_id["blk_-4444444444444444444"]
        assert anomaly[2] is True
        assert anomaly[1] == anomaly[3] == 16  # 13 normal events + 3 error lines
        assert by_id["blk_3333333333333333333"][1] == 14  # 13 + the delete line

        a = sql.Identifier(analytics)
        windows = conn.execute(
            sql.SQL(
                "SELECT dataset, count(*), sum(n_lines), count(*) FILTER (WHERE is_anomaly), "
                "count(is_anomaly) FROM {}.windows GROUP BY dataset ORDER BY dataset"
            ).format(a)
        ).fetchall()
        bgl, hdfs = windows
        assert bgl[0] == "BGL" and bgl[2] == 50 and bgl[3] >= 1  # the APPREAD minute
        assert hdfs[0] == "HDFS_v1" and hdfs[4] == 0  # no line labels: is_anomaly NULL
        totals = conn.execute(
            sql.SQL(
                "SELECT dataset, sum(n_lines), sum(n_new_templates) FROM {}.minute_totals "
                "GROUP BY dataset ORDER BY dataset"
            ).format(a)
        ).fetchall()
        n_templates = dict(
            conn.execute(
                sql.SQL("SELECT dataset, count(*) FROM {}.templates GROUP BY dataset").format(
                    sql.Identifier(schema)
                )
            ).fetchall()
        )
        n_templates.pop("my-service")
        # The in-memory pipeline cuts the same windows and applies the same error rule.
        stored = conn.execute(
            sql.SQL(
                "SELECT window_start, n_lines FROM {}.windows WHERE dataset = 'BGL' ORDER BY 1"
            ).format(a)
        ).fetchall()
        memory = analyse_file(fixtures_dir / "loghub" / "BGL.log")
        assert stored == [(w.start, w.n_lines) for w in memory.windows]
        source = StoredSource(
            dataclasses.replace(load_settings(), readonly_database_url=None), "BGL"
        )
        counts = [(w.start, w.n_errors, w.n_fatal) for w in source.windows]
        assert counts == [(w.start, w.n_errors, w.n_fatal) for w in memory.windows]
        assert sum(w.n_fatal for w in memory.windows) > 0
        flags = conn.execute(
            sql.SQL(
                "SELECT template, level, error_by_level OR error_by_text FROM {a}.template_levels "
                "JOIN {r}.templates USING (dataset, template_id)"
            ).format(a=a, r=sql.Identifier(schema))
        ).fetchall()
        assert len(flags) >= sum(n_templates.values())
        for template, level, flag in flags:
            assert flag == is_error(level, template), (level, template)
        n_errors = conn.execute(
            sql.SQL("SELECT sum(n_error_lines) FROM {}.minute_totals WHERE dataset = 'BGL'").format(
                a
            )
        ).fetchone()
        assert n_errors == (memory.n_errors,)
        assert totals == [("BGL", 50, n_templates["BGL"]), ("HDFS_v1", 55, n_templates["HDFS_v1"])]
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(analytics)))


def _bgl_file_with_stack_frames(fixtures_dir, tmp_path):
    """99 BGL log lines, then lines that start with a tab and carry no time of their own.
    Line 100 falls in the 1% sample of final_templates_describe_lines."""
    header = (fixtures_dir / "loghub" / "BGL.log").read_text(encoding="utf-8").splitlines()
    frames = [
        "\t0   core   0x00007fff944643a0 run + 1",
        "\t1   core   0x000000010c63c774 go + 2",
    ]
    path = tmp_path / "bgl" / "BGL.log"
    path.parent.mkdir()
    path.write_text("\n".join((header * 2)[:99] + frames) + "\n", encoding="utf-8")
    return path


def test_params_view_matches_the_python_parser(ingest_schema, fixtures_dir, monkeypatch, tmp_path):
    """line_params must derive the same values as the Python parser would from the final
    template, and must correct a stored params array that lags it. Stack frames start
    with a tab: Postgres must cut them into the same tokens as Python does."""
    conn, schema = ingest_schema
    ingest(conn, schema, "HDFS_v1", fixtures_dir / "hdfs_sample.log", log=lambda *_: None)
    bgl = _bgl_file_with_stack_frames(fixtures_dir, tmp_path)
    ingest(conn, schema, "BGL", bgl, log=lambda *_: None)
    load_labels(conn, schema, "HDFS_v1", _label_dir(fixtures_dir, tmp_path))
    r = sql.Identifier(schema)
    conn.execute(
        sql.SQL(
            "UPDATE {}.raw_logs SET params = '{{}}' WHERE dataset = 'HDFS_v1' AND line_no = 2"
        ).format(r)
    )
    analytics = f"{schema}_analytics"
    monkeypatch.setenv("RAW_SCHEMA", schema)
    monkeypatch.setenv("DBT_SCHEMA", analytics)
    try:
        assert _dbt_build(tmp_path), "dbt build failed; see the dbt output above"
        rows = conn.execute(
            sql.SQL(
                "SELECT p.dataset, p.line_no, p.params, p.params_changed, l.content, "
                "t.template, l.ts FROM {a}.line_params AS p "
                "JOIN {r}.raw_logs AS l USING (dataset, source, line_no) "
                "JOIN {r}.templates AS t ON t.dataset = l.dataset AND t.template_id = l.template_id"
            ).format(a=sql.Identifier(analytics), r=r)
        ).fetchall()
        assert len(rows) == 55 + 101
        for dataset, line_no, params, _changed, content, template, _ts in rows:
            assert params == extract_params(content, variable_positions(template)), (
                dataset,
                line_no,
            )
        by_line = {(row[0], row[1]): row for row in rows}
        assert by_line["HDFS_v1", 2][3] is True and by_line["HDFS_v1", 2][2]  # re-derived
        # The frames take the time of the log line above them.
        assert by_line["BGL", 100][6] == by_line["BGL", 101][6] == by_line["BGL", 99][6]
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(analytics)))


def test_dbt_tests_catch_unmasked_text(ingest_schema, fixtures_dir, monkeypatch, tmp_path):
    """A planted unmasked IP must make the data-quality tests fail."""
    conn, schema = ingest_schema
    ingest(conn, schema, "HDFS_v1", fixtures_dir / "hdfs_sample.log", log=lambda *_: None)
    load_labels(conn, schema, "HDFS_v1", _label_dir(fixtures_dir, tmp_path))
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
