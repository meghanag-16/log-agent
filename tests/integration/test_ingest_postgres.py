"""Ingestion against the real PostgreSQL container, in a throwaway schema."""

import shutil
import threading

import pytest
from psycopg import sql

from emberwatch import db
from emberwatch.ingestion import cli
from emberwatch.ingestion.batch import ingest
from emberwatch.ingestion.hosts import fill_hosts
from emberwatch.ingestion.labels import load_labels

pytestmark = pytest.mark.integration

N_LINES = 55  # lines in tests/fixtures/hdfs_sample.log


def _q(conn, schema, query, params=()):
    return conn.execute(sql.SQL(query).format(s=sql.Identifier(schema)), params).fetchall()


def _quiet(*_):
    pass


def test_load_stores_every_line_and_its_sessions(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    path = fixtures_dir / "hdfs_sample.log"
    r = ingest(conn, schema, "HDFS_v1", path, batch_size=10, log=_quiet)
    assert r.rows_inserted == N_LINES
    assert db.get_checkpoint(conn, schema, "HDFS_v1", "hdfs_sample.log") == N_LINES
    assert _q(conn, schema, "SELECT count(*) FROM {s}.log_line_sessions")[0][0] == N_LINES + 1
    assert _q(conn, schema, "SELECT count(*) FROM {s}.raw_logs WHERE ts IS NULL")[0][0] == 0
    assert _q(conn, schema, "SELECT dataset, lines FROM {s}.ingest_runs") == [("HDFS_v1", N_LINES)]


def test_rerun_inserts_nothing_and_records_no_speed(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    path = fixtures_dir / "hdfs_sample.log"
    ingest(conn, schema, "HDFS_v1", path, log=_quiet)
    again = ingest(conn, schema, "HDFS_v1", path, log=_quiet)
    assert again.rows_inserted == 0
    assert _q(conn, schema, "SELECT count(*) FROM {s}.ingest_runs")[0][0] == 1


def test_partial_load_then_resume(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    path = fixtures_dir / "hdfs_sample.log"
    first = ingest(conn, schema, "HDFS_v1", path, max_lines=20, batch_size=7, log=_quiet)
    assert first.rows_inserted == 20
    rest = ingest(conn, schema, "HDFS_v1", path, log=_quiet)
    assert rest.rows_inserted == N_LINES - 20


def test_folder_of_files_shares_one_parser_and_datasets_stay_apart(
    ingest_schema, fixtures_dir, tmp_path
):
    """Two copies of one file in a folder get the same template ids (one Drain3 per
    dataset, saved between files), and the same file loaded as a second dataset gets its
    own rows, templates and parser state. Deleting that second dataset leaves the first
    alone and lets it load again from line 1."""
    conn, schema = ingest_schema
    for name in ("a.log", "sub/b.log"):
        (tmp_path / name).parent.mkdir(exist_ok=True)
        shutil.copy(fixtures_dir / "hdfs_sample.log", tmp_path / name)
    ingest(conn, schema, "HDFS_v1", tmp_path, log=_quiet)
    differing = _q(
        conn,
        schema,
        "SELECT count(*) FROM {s}.raw_logs a JOIN {s}.raw_logs b USING (dataset, line_no) "
        "WHERE a.source = 'a.log' AND b.source = 'sub/b.log' AND a.template_id <> b.template_id",
    )[0][0]
    assert differing == 0
    ingest(conn, schema, "copy", tmp_path / "a.log", log=_quiet)
    per_dataset = dict(_q(conn, schema, "SELECT dataset, count(*) FROM {s}.raw_logs GROUP BY 1"))
    assert per_dataset == {"HDFS_v1": 2 * N_LINES, "copy": N_LINES}
    assert _q(conn, schema, "SELECT count(*) FROM {s}.parser_states")[0][0] == 2

    assert db.delete_dataset(conn, schema, "copy") == N_LINES
    for table in db._DATASET_TABLES:
        left = _q(conn, schema, f"SELECT count(*) FROM {{s}}.{table} WHERE dataset = 'copy'")
        assert left[0][0] == 0, table
    assert _q(conn, schema, "SELECT count(*) FROM {s}.raw_logs")[0][0] == 2 * N_LINES
    assert ingest(conn, schema, "copy", tmp_path / "a.log", log=_quiet).rows_inserted == N_LINES


def test_unknown_dataset_format_is_detected_and_unmatched_lines_kept(ingest_schema, tmp_path):
    conn, schema = ingest_schema
    f = tmp_path / "app.log"
    f.write_text(
        "2024-05-01 10:00:00,123 - app.db - ERROR - connection refused\n"
        "Traceback (most recent call last):\n"
        "\n"
        "2024-05-01 10:00:01,000 - app.db - INFO - retrying\n"
    )
    # batch_size=1: the time must carry over from one batch to the next.
    r = ingest(conn, schema, "my-app", f, batch_size=1, log=_quiet)
    assert r.rows_inserted == 3 and r.lines_skipped == 1  # the blank line
    rows = _q(conn, schema, "SELECT line_no, level, ts::time(0)::text FROM {s}.raw_logs ORDER BY 1")
    # The traceback line has no time of its own and takes the time of the line above.
    assert rows == [(1, "ERROR", "10:00:00"), (2, None, "10:00:00"), (4, "INFO", "10:00:01")]


def test_masked_content_and_params(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    ingest(conn, schema, "HDFS_v1", fixtures_dir / "hdfs_sample.log", log=_quiet)
    masked, params = _q(
        conn, schema, "SELECT content_masked, params FROM {s}.raw_logs WHERE line_no = 2"
    )[0]
    assert masked.startswith("Receiving block <BLOCK_ID> src: /<IP>:")
    assert "blk_1111111111111111111" in params


def test_hdfs_labels_are_upserted(ingest_schema, fixtures_dir, tmp_path):
    conn, schema = ingest_schema
    shutil.copy(fixtures_dir / "anomaly_label_sample.csv", tmp_path / "anomaly_label.csv")
    assert load_labels(conn, schema, "HDFS_v1", tmp_path) == 4
    assert load_labels(conn, schema, "HDFS_v1", tmp_path) == 4
    assert _q(conn, schema, "SELECT count(*) FROM {s}.session_labels WHERE is_anomaly")[0][0] == 1


def test_bgl_line_labels_are_stored(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    ingest(conn, schema, "BGL", fixtures_dir / "loghub" / "BGL.log", log=_quiet)
    alerts = _q(conn, schema, "SELECT count(*) FROM {s}.raw_logs WHERE label <> '-'")[0][0]
    assert alerts == 2  # the fixture's two APPREAD lines


def test_only_one_ingest_at_a_time(settings):
    with db.connect(settings.database_url) as a, db.connect(settings.database_url) as b:
        assert db.try_ingest_lock(a)
        assert not db.try_ingest_lock(b, wait_s=0.2)
        # The server may see that a command ended a moment after the next one starts.
        release = threading.Timer(0.3, a.execute, ["SELECT pg_advisory_unlock_all()"])
        release.start()
        assert db.try_ingest_lock(b)
        release.join()


_OLD_HDFS_TABLES = """
CREATE TABLE {s}.raw_logs (source text NOT NULL, line_no bigint NOT NULL, ts timestamp,
    pid integer, level text, component text, content text NOT NULL,
    content_masked text NOT NULL, template_id integer NOT NULL, params text[] NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (source, line_no));
CREATE INDEX raw_logs_ts_idx ON {s}.raw_logs (ts);
CREATE TABLE {s}.log_line_blocks (source text NOT NULL, line_no bigint NOT NULL,
    block_id text NOT NULL, PRIMARY KEY (source, line_no, block_id));
CREATE INDEX log_line_blocks_block_id_idx ON {s}.log_line_blocks (block_id);
CREATE TABLE {s}.templates (template_id integer PRIMARY KEY, template text NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE {s}.block_labels (block_id text PRIMARY KEY, label text NOT NULL,
    is_anomaly boolean GENERATED ALWAYS AS (label = 'Anomaly') STORED);
CREATE TABLE {s}.ingest_checkpoints (source text PRIMARY KEY, last_line_no bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE {s}.parser_state (id integer PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    state bytea NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO {s}.raw_logs (source, line_no, content, content_masked, template_id, params)
    VALUES ('HDFS.log', 1, 'x blk_1', 'x <BLOCK_ID>', 1, '{{blk_1}}');
INSERT INTO {s}.log_line_blocks VALUES ('HDFS.log', 1, 'blk_1');
INSERT INTO {s}.templates (template_id, template) VALUES (1, 'x <BLOCK_ID>');
INSERT INTO {s}.block_labels (block_id, label) VALUES ('blk_1', 'Anomaly');
INSERT INTO {s}.ingest_checkpoints (source, last_line_no) VALUES ('HDFS.log', 1);
INSERT INTO {s}.parser_state (state) VALUES ('\\x00');
"""


def test_old_hdfs_only_tables_are_moved_over_in_place(settings, fixtures_dir):
    import uuid

    schema = f"test_{uuid.uuid4().hex[:10]}"
    conn = db.connect(settings.database_url)
    try:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        conn.execute(sql.SQL(_OLD_HDFS_TABLES).format(s=sql.Identifier(schema)))
        db.create_tables(conn, schema)
        db.create_tables(conn, schema)  # a second run must change nothing
        assert _q(conn, schema, "SELECT dataset, source FROM {s}.raw_logs") == [
            ("HDFS_v1", "HDFS.log")
        ]
        assert _q(conn, schema, "SELECT * FROM {s}.log_line_sessions") == [
            ("HDFS.log", 1, "blk_1", "HDFS_v1")
        ]
        assert _q(conn, schema, "SELECT dataset, session_id, label, is_anomaly "
                  "FROM {s}.session_labels") == [("HDFS_v1", "blk_1", "Anomaly", True)]  # fmt: skip
        assert db.get_checkpoint(conn, schema, "HDFS_v1", "HDFS.log") == 1
        assert db.load_parser_state(conn, schema, "HDFS_v1") == b"\x00"
        gone = _q(
            conn,
            schema,
            "SELECT count(*) FROM pg_tables WHERE schemaname = %s "
            "AND tablename IN ('block_labels', 'parser_state', 'log_line_blocks')",
            (schema,),
        )[0][0]
        assert gone == 0
        # Moved tables keep their old column order (dataset is last); new rows must still
        # land in the right columns. The fake parser state above is not a real Drain3 snapshot.
        conn.execute(sql.SQL("DELETE FROM {}.parser_states").format(sql.Identifier(schema)))
        r = ingest(conn, schema, "HDFS_v1", fixtures_dir / "hdfs_sample.log", log=_quiet)
        assert r.rows_inserted == N_LINES and r.session_links_inserted == N_LINES + 1
        n = _q(conn, schema, "SELECT count(*) FROM {s}.log_line_sessions WHERE dataset = 'HDFS_v1'")
        assert n[0][0] == N_LINES + 2
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        conn.close()


def test_commands_load_and_reset_a_dataset(ingest_schema, fixtures_dir, monkeypatch, capsys):
    """reset deletes data, so it must refuse without --yes, for a name that is not stored
    and while a load is running; afterwards batch loads everything again."""
    conn, schema = ingest_schema
    monkeypatch.setenv("RAW_SCHEMA", schema)

    def stored():
        return _q(conn, schema, "SELECT count(*) FROM {s}.raw_logs")[0][0]

    load = ["batch", "HDFS_v1", "--path", str(fixtures_dir / "hdfs_sample.log")]
    assert cli.main([*load, "--max-lines", "30"]) == 0 and stored() == 30
    assert cli.main([*load, "--max-lines", "30"]) == 0 and stored() == 30
    assert cli.main(load) == 0 and stored() == N_LINES
    assert "25 lines read, 25 new rows" in capsys.readouterr().out
    assert cli.main(["reset", "HDFS_v1"]) == 2
    assert cli.main(["reset", "HDFS", "--yes"]) == 1
    assert db.try_ingest_lock(conn)
    assert cli.main(["reset", "HDFS_v1", "--yes"]) == 1 and cli.main(load) == 1
    conn.execute("SELECT pg_advisory_unlock_all()")
    assert stored() == N_LINES
    assert cli.main(["reset", "HDFS_v1", "--yes"]) == 0 and stored() == 0
    assert cli.main(load) == 0 and stored() == N_LINES
    capsys.readouterr()
    cli.main(["status"])
    assert f"HDFS_v1: {N_LINES} lines in 1 files" in capsys.readouterr().out


def test_nothing_to_load_is_an_error(ingest_schema, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("RAW_SCHEMA", ingest_schema[1])
    (tmp_path / "readme.txt").write_text("no log here")
    assert cli.main(["batch", "shop", "--path", str(tmp_path)]) == 2
    assert cli.main(["batch", "shop", "--path", str(tmp_path / "none")]) == 2
    out = capsys.readouterr().out
    assert "no log files" in out and "not found" in out


def test_machines_are_added_to_lines_stored_without_them(ingest_schema, fixtures_dir):
    conn, schema = ingest_schema
    folder = fixtures_dir / "loghub"
    ingest(conn, schema, "BGL", folder / "BGL.log", log=_quiet)
    query = "SELECT line_no, host FROM {s}.raw_logs ORDER BY line_no"
    loaded = _q(conn, schema, query)
    assert all(host for _, host in loaded)
    conn.execute(sql.SQL("UPDATE {}.raw_logs SET host = NULL").format(sql.Identifier(schema)))
    assert fill_hosts(conn, schema, "BGL", folder / "none", _quiet) == 0
    assert fill_hosts(conn, schema, "BGL", folder, _quiet) == len(loaded)
    assert _q(conn, schema, query) == loaded
    assert fill_hosts(conn, schema, "BGL", folder, _quiet) == 0
