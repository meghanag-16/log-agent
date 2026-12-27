"""The query behind `emberwatch guard names` counts the slot values the name rule masks."""

import pytest
from psycopg import sql

from emberwatch.guardrails.cli import _NAMES_SQL
from emberwatch.ingestion.batch import ingest
from emberwatch.masking.name_slots import KNOWN_LOG_WORDS, NAME_SHAPE_SQL

pytestmark = pytest.mark.integration

LINES = [
    "081109 203615 143 INFO dfs.DataNode: Block deleted by Priya",
    "081109 203616 143 INFO dfs.DataNode: Block deleted by Rahul",
    "081109 203617 143 INFO dfs.DataNode: Block deleted by Priya",
    "081109 203618 143 INFO dfs.DataNode: Block deleted by bob",
    "081109 203619 143 INFO dfs.DataNode: Block deleted by 42",
    "081109 203620 143 INFO dfs.DataNode: Block deleted by Interrupted",  # known log word
    "081109 203621 143 INFO dfs.DataNode: Block deleted by Block",  # a template word
]


def test_names_query_counts_name_shaped_slot_values(ingest_schema, tmp_path):
    conn, schema = ingest_schema
    log = tmp_path / "names.log"
    log.write_text("\n".join(LINES) + "\n", encoding="utf-8")
    ingest(conn, schema, "HDFS_v1", log, log=lambda *_: None)
    query = sql.SQL(_NAMES_SQL).format(
        raw=sql.Identifier(schema),
        limit=sql.SQL(""),
        shape=sql.Literal(NAME_SHAPE_SQL),
        known=sql.Literal(sorted(KNOWN_LOG_WORDS)),
    )
    assert conn.execute(query).fetchall() == [("Priya", 2), ("Rahul", 1)]
