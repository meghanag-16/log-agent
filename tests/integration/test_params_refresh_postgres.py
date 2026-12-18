"""Stored params that lag a template Drain3 generalised later are rewritten from the
final template, by the refresh after a load and by `log-agent-ingest refresh-params`."""

import pytest
from psycopg import sql

from log_agent.ingestion.batch import run_batch
from log_agent.ingestion.params_refresh import changed_templates, refresh_params

pytestmark = pytest.mark.integration

# The first line alone gives a template without wildcards (params []); the second one
# turns its last token into <*>, so the first line's stored params are outdated.
LINES = [
    "081109 203615 143 INFO dfs.DataNode: Deleting block file alpha",
    "081109 203616 143 INFO dfs.DataNode: Deleting block file beta",
    "081109 203617 143 INFO dfs.DataNode: Deleting block file gamma",
]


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
    run_batch(conn, schema, log, "g", log=lambda *_: None, batch_size=1)
    before = _params(conn, schema)
    assert before[0][1] == []  # parsed before the template had a wildcard
    ids = changed_templates(conn, schema, started)
    assert ids
    report = refresh_params(conn, schema, ids, log=lambda *_: None)
    assert report.rows_updated == 1
    assert [p for _, p in _params(conn, schema)] == [["alpha"], ["beta"], ["gamma"]]
    # A second full run finds nothing left to fix.
    assert refresh_params(conn, schema, log=lambda *_: None).rows_updated == 0
