"""The error rule gives the same answer in PostgreSQL (used by dbt) and in Python."""

import pytest
from psycopg import sql

from emberwatch.logs.errors import FAILURE_PATTERN, HARMLESS_PATTERN, THROWN_PATTERN, is_error

pytestmark = pytest.mark.integration

TEXTS = [
    "writeBlock <BLOCK_ID> received exception java.io.IOException: broken",
    "<IP>:50010:Exception writing block <BLOCK_ID> to mirror <IP>:50010",
    "HTTP exception thrown: No instances found for any event",
    "program interrupt: imprecise exception......0",
    "instruction cache parity error corrected",
    "authentication failure; logname= uid=<NUM>",
    "Connection timed out",
    "connect timeout=30 retries=2",
    "12 passed, 0 failed",
    "0 errors, then the disk failed",
    "error=null status=ok",
    "writing to /var/log/error.log",
    "error\tin the second word\nand a second line failed",
    "<EMPTY>",
]


def test_same_answer_in_postgres_and_python(ingest_schema):
    conn, _ = ingest_schema
    for text in TEXTS:
        thrown, failed = conn.execute(
            sql.SQL("SELECT %s ~ {}, regexp_replace(%s, {}, ' ', 'g') ~ {}").format(
                *(sql.Literal(p) for p in (THROWN_PATTERN, HARMLESS_PATTERN, FAILURE_PATTERN))
            ),
            (text, text),
        ).fetchone()
        assert thrown == is_error("INFO", text), text
        assert (thrown or failed) == is_error(None, text), text
