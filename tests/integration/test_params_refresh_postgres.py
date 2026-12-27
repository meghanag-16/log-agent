"""Stored params that lag a template Drain3 generalised later are rewritten from the
final template, by the refresh after a load and by `emberwatch data refresh-params`."""

import pytest
from psycopg import sql

from emberwatch.ingestion.batch import ingest
from emberwatch.ingestion.params_refresh import changed_templates, refresh_params

pytestmark = pytest.mark.integration

# The first line alone gives a template without wildcards (params []); the second one
# turns its last token into <*>, so the first line's stored params are outdated.
LINES = [
    "081109 203615 143 INFO dfs.DataNode: Deleting block file alpha",
    "081109 203616 143 INFO dfs.DataNode: Deleting block file beta",
    "081109 203617 143 INFO dfs.DataNode: Deleting block file gamma",
]


def test_params_of_tab_indented_and_empty_messages(ingest_schema, tmp_path):
    """PostgreSQL must cut a line into the same values as Python: a leading tab is not a
    value, and a message without text has none."""
    conn, schema = ingest_schema
    head = "- 1120866514 2005.07.08 R35 2005-07-08-16.48.34.031730 R35 RAS KERNEL FATAL"
    log = tmp_path / "tabs.log"
    log.write_text(f"\tframe one end\n\tframe two end\n{head}\n", encoding="utf-8")
    ingest(conn, schema, "BGL", log, log=lambda *_: None)
    refresh_params(conn, schema, log=lambda *_: None)
    assert [p for _, p in _params(conn, schema)] == [["one"], ["two"], []]


def _params(conn, schema):
    return conn.execute(
        sql.SQL("SELECT line_no, params FROM {}.raw_logs ORDER BY line_no").format(
            sql.Identifier(schema)
        )
    ).fetchall()


def test_outdated_params_are_rewritten(ingest_schema, tmp_path):
    conn, schema = ingest_schema
    started = conn.execute("SELECT now()").fetchone()[0]
    log = tmp_path / "generalise.log"
    log.write_text("\n".join(LINES) + "\n", encoding="utf-8")
    ingest(conn, schema, "HDFS_v1", log, log=lambda *_: None, batch_size=1)
    before = _params(conn, schema)
    assert before[0][1] == []  # parsed before the template had a wildcard
    ids = changed_templates(conn, schema, started)
    assert ids
    report = refresh_params(conn, schema, ids, log=lambda *_: None)
    assert report.rows_updated == 1
    assert [p for _, p in _params(conn, schema)] == [["alpha"], ["beta"], ["gamma"]]
    # A second full run finds nothing left to fix.
    assert refresh_params(conn, schema, log=lambda *_: None).rows_updated == 0
