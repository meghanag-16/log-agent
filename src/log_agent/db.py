"""Database tables for ingested logs, and small helpers around them.

All ingested data lives in one schema (RAW_SCHEMA, default "raw"). dbt reads these
tables as sources and builds its models in a separate schema. Tables are created with
CREATE ... IF NOT EXISTS, so running the setup again is safe.
"""

from __future__ import annotations

import psycopg
from psycopg import sql

# {schema} is filled in with a safely quoted identifier.
_DDL = """
CREATE SCHEMA IF NOT EXISTS {schema};

-- One row per input line. (source, line_no) is the idempotency key: the same line read
-- again, by the batch loader or the stream consumer, is never inserted twice.
CREATE TABLE IF NOT EXISTS {schema}.raw_logs (
    source          text        NOT NULL,
    line_no         bigint      NOT NULL,
    ts              timestamp,              -- NULL only when the line header did not parse
    pid             integer,
    level           text,
    component       text,
    content         text        NOT NULL,  -- original message body, internal use only
    content_masked  text        NOT NULL,  -- IPs, emails, block IDs and UUIDs replaced
    template_id     integer     NOT NULL,  -- Drain3 cluster id
    params          text[]      NOT NULL,  -- original values at the variable positions
    ingested_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, line_no)
);

-- Time-range and per-template lookups (deploy-diff windows, the agent's template and
-- example-line tools) would otherwise scan all ~11M rows. On a database that already
-- holds the full load, the first command that runs this setup builds both indexes once.
CREATE INDEX IF NOT EXISTS raw_logs_ts_idx ON {schema}.raw_logs (ts);
CREATE INDEX IF NOT EXISTS raw_logs_template_id_idx ON {schema}.raw_logs (template_id);

-- A line can name more than one HDFS block, so blocks are kept in their own table.
CREATE TABLE IF NOT EXISTS {schema}.log_line_blocks (
    source   text   NOT NULL,
    line_no  bigint NOT NULL,
    block_id text   NOT NULL,
    PRIMARY KEY (source, line_no, block_id)
);

-- The agent's block lookup (get_block_sequence) filters on block_id alone, which the
-- primary key cannot serve, so without this every lookup reads the whole table.
CREATE INDEX IF NOT EXISTS log_line_blocks_block_id_idx ON {schema}.log_line_blocks (block_id);

CREATE TABLE IF NOT EXISTS {schema}.templates (
    template_id   integer     PRIMARY KEY,
    template      text        NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

-- Labels from anomaly_label.csv, one per block.
CREATE TABLE IF NOT EXISTS {schema}.block_labels (
    block_id   text    PRIMARY KEY,
    label      text    NOT NULL CHECK (label IN ('Normal', 'Anomaly')),
    is_anomaly boolean GENERATED ALWAYS AS (label = 'Anomaly') STORED
);

-- Highest line number committed per source. Lets a re-run resume instead of re-parsing.
CREATE TABLE IF NOT EXISTS {schema}.ingest_checkpoints (
    source       text        PRIMARY KEY,
    last_line_no bigint      NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Saved Drain3 state, written in the same transaction as each batch of rows,
-- so template ids and stored rows can never drift apart after a crash.
CREATE TABLE IF NOT EXISTS {schema}.parser_state (
    id         integer     PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    state      bytea       NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
"""

# Arbitrary constant used as the advisory lock key for ingestion.
_INGEST_LOCK_KEY = 7_420_191


def connect(database_url: str) -> psycopg.Connection:
    # Autocommit, so that every `with conn.transaction():` block is a real transaction
    # that commits on exit. Without it, an earlier SELECT opens an implicit transaction
    # and the block only becomes a savepoint inside it, leaving the batch uncommitted.
    return psycopg.connect(database_url, connect_timeout=10, autocommit=True)


def connect_readonly(database_url: str, statement_timeout_ms: int = 0) -> psycopg.Connection:
    """A connection whose transactions are all read-only: any INSERT, UPDATE, DELETE or
    DDL fails with "cannot execute ... in a read-only transaction". Used by the MCP tools,
    so the agent cannot change data even if a tool had a bug. With the SELECT-only role
    from `log-agent-guard reader-role` this is a second, independent layer.

    statement_timeout_ms > 0 makes PostgreSQL cancel any query that runs longer.
    """
    options = "-c default_transaction_read_only=on"
    if statement_timeout_ms > 0:
        options += f" -c statement_timeout={int(statement_timeout_ms)}"
    return psycopg.connect(database_url, connect_timeout=10, autocommit=True, options=options)


def create_tables(conn: psycopg.Connection, schema: str) -> None:
    with conn.transaction():
        conn.execute(sql.SQL(_DDL).format(schema=sql.Identifier(schema)))


def try_ingest_lock(conn: psycopg.Connection) -> bool:
    """Only one ingest process may run at a time, because they share one Drain3 state.

    A session-level advisory lock is released automatically when the connection closes.
    """
    return bool(conn.execute("SELECT pg_try_advisory_lock(%s)", (_INGEST_LOCK_KEY,)).fetchone()[0])


def get_checkpoint(conn: psycopg.Connection, schema: str, source: str) -> int:
    row = conn.execute(
        sql.SQL("SELECT last_line_no FROM {}.ingest_checkpoints WHERE source = %s").format(
            sql.Identifier(schema)
        ),
        (source,),
    ).fetchone()
    return int(row[0]) if row else 0


def load_parser_state(conn: psycopg.Connection, schema: str) -> bytes | None:
    row = conn.execute(
        sql.SQL("SELECT state FROM {}.parser_state WHERE id = 1").format(sql.Identifier(schema))
    ).fetchone()
    return bytes(row[0]) if row else None
