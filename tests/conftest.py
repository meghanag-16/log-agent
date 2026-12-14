import uuid
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from log_agent import db
from log_agent.config import load_settings

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def settings():
    return load_settings()


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture
def pg_conn(settings):
    """A connection that is rolled back after each test, so nothing is left in the database."""
    with psycopg.connect(settings.database_url, connect_timeout=5) as conn:
        yield conn
        conn.rollback()


@pytest.fixture
def ingest_schema(settings):
    """A throwaway schema with the ingestion tables, dropped after the test.

    Tests never touch the real "raw" schema, so they are safe to run next to real data.
    Yields (connection, schema name).
    """
    schema = f"test_{uuid.uuid4().hex[:10]}"
    conn = db.connect(settings.database_url)
    db.create_tables(conn, schema)
    try:
        yield conn, schema
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        conn.close()
