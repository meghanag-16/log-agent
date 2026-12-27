"""Database tables for ingested logs, and small helpers around them.

All ingested data lives in one schema (RAW_SCHEMA, default "raw"). dbt reads these
tables as sources and builds its models in a separate schema. Tables are created with
CREATE ... IF NOT EXISTS, so running the setup again is safe.
"""

from __future__ import annotations

import time

import psycopg
from psycopg import sql

# {schema} is filled in with a safely quoted identifier.
_DDL = """
CREATE SCHEMA IF NOT EXISTS {schema};

-- One row per input line. (dataset, source, line_no) is the idempotency key: a line read
-- again is never inserted twice. source is the file's path inside the dataset folder.
CREATE TABLE IF NOT EXISTS {schema}.raw_logs (
    dataset         text        NOT NULL,
    source          text        NOT NULL,
    line_no         bigint      NOT NULL,
    ts              timestamp,              -- NULL when the line has no parsable time
    pid             integer,
    level           text,                   -- normalised: DEBUG, INFO, WARN, ERROR, FATAL
    component       text,
    label           text,                   -- Loghub's per-line label (BGL)
    host            text,                   -- machine named in the header (BGL), not masked
    content         text        NOT NULL,  -- original message body, internal use only
    content_masked  text        NOT NULL,  -- IPs, emails, block IDs and UUIDs replaced
    template_id     integer     NOT NULL,  -- Drain3 cluster id, per dataset
    params          text[]      NOT NULL,  -- original values at the variable positions
    ingested_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, source, line_no)
);

-- Time-range and per-template lookups would otherwise scan every row.
CREATE INDEX IF NOT EXISTS raw_logs_dataset_ts_idx ON {schema}.raw_logs (dataset, ts);
CREATE INDEX IF NOT EXISTS raw_logs_dataset_template_idx
    ON {schema}.raw_logs (dataset, template_id);

-- Sessions a line belongs to (HDFS blocks); a line can belong to several, so they have
-- their own table. See ingestion/sessions.py.
CREATE TABLE IF NOT EXISTS {schema}.log_line_sessions (
    dataset    text   NOT NULL,
    source     text   NOT NULL,
    line_no    bigint NOT NULL,
    session_id text   NOT NULL,
    PRIMARY KEY (dataset, source, line_no, session_id)
);
CREATE INDEX IF NOT EXISTS log_line_sessions_session_idx
    ON {schema}.log_line_sessions (dataset, session_id);

CREATE TABLE IF NOT EXISTS {schema}.templates (
    dataset       text        NOT NULL,
    template_id   integer     NOT NULL,
    template      text        NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, template_id)
);

-- Loghub's labels for whole sessions (HDFS_v1 blocks): Anomaly or Normal.
CREATE TABLE IF NOT EXISTS {schema}.session_labels (
    dataset    text    NOT NULL,
    session_id text    NOT NULL,
    label      text    NOT NULL,
    is_anomaly boolean NOT NULL,
    PRIMARY KEY (dataset, session_id)
);

-- Highest line number committed per file. Lets a re-run resume instead of re-parsing.
CREATE TABLE IF NOT EXISTS {schema}.ingest_checkpoints (
    dataset      text        NOT NULL,
    source       text        NOT NULL,
    last_line_no bigint      NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, source)
);

-- Saved Drain3 state per dataset, written in the same transaction as each batch of rows,
-- so template ids and stored rows can never drift apart after a crash.
CREATE TABLE IF NOT EXISTS {schema}.parser_states (
    dataset    text        PRIMARY KEY,
    state      bytea       NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- One row per ingest command, for the ingest-speed numbers.
CREATE TABLE IF NOT EXISTS {schema}.ingest_runs (
    run_id      bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dataset     text        NOT NULL,
    lines       bigint      NOT NULL,
    seconds     double precision NOT NULL,
    finished_at timestamptz NOT NULL DEFAULT now()
);
"""

# Databases created before datasets were added hold HDFS_v1 only, in tables without a
# dataset column. This moves them over in place (no re-ingest): the existing rows become
# dataset HDFS_v1. Rebuilding the primary key of a large raw_logs takes a few minutes once.
_MIGRATE = """
DO $migrate$
BEGIN
IF to_regclass({regclass}) IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = {name} AND table_name = 'raw_logs' AND column_name = 'dataset'
) THEN
    ALTER TABLE {schema}.raw_logs ADD COLUMN dataset text NOT NULL DEFAULT 'HDFS_v1';
    ALTER TABLE {schema}.raw_logs ALTER COLUMN dataset DROP DEFAULT;
    ALTER TABLE {schema}.raw_logs ADD COLUMN label text;
    ALTER TABLE {schema}.raw_logs DROP CONSTRAINT raw_logs_pkey;
    ALTER TABLE {schema}.raw_logs ADD PRIMARY KEY (dataset, source, line_no);
    DROP INDEX IF EXISTS {schema}.raw_logs_ts_idx;
    DROP INDEX IF EXISTS {schema}.raw_logs_template_id_idx;

    ALTER TABLE {schema}.templates ADD COLUMN dataset text NOT NULL DEFAULT 'HDFS_v1';
    ALTER TABLE {schema}.templates ALTER COLUMN dataset DROP DEFAULT;
    ALTER TABLE {schema}.templates DROP CONSTRAINT templates_pkey;
    ALTER TABLE {schema}.templates ADD PRIMARY KEY (dataset, template_id);

    ALTER TABLE {schema}.log_line_blocks RENAME TO log_line_sessions;
    ALTER TABLE {schema}.log_line_sessions RENAME COLUMN block_id TO session_id;
    ALTER TABLE {schema}.log_line_sessions ADD COLUMN dataset text NOT NULL DEFAULT 'HDFS_v1';
    ALTER TABLE {schema}.log_line_sessions ALTER COLUMN dataset DROP DEFAULT;
    ALTER TABLE {schema}.log_line_sessions DROP CONSTRAINT log_line_blocks_pkey;
    ALTER TABLE {schema}.log_line_sessions
        ADD PRIMARY KEY (dataset, source, line_no, session_id);
    DROP INDEX IF EXISTS {schema}.log_line_blocks_block_id_idx;

    CREATE TABLE {schema}.session_labels (
        dataset text NOT NULL, session_id text NOT NULL, label text NOT NULL,
        is_anomaly boolean NOT NULL, PRIMARY KEY (dataset, session_id));
    INSERT INTO {schema}.session_labels
        SELECT 'HDFS_v1', block_id, label, is_anomaly FROM {schema}.block_labels;
    DROP TABLE {schema}.block_labels;

    ALTER TABLE {schema}.ingest_checkpoints ADD COLUMN dataset text NOT NULL DEFAULT 'HDFS_v1';
    ALTER TABLE {schema}.ingest_checkpoints ALTER COLUMN dataset DROP DEFAULT;
    ALTER TABLE {schema}.ingest_checkpoints DROP CONSTRAINT ingest_checkpoints_pkey;
    ALTER TABLE {schema}.ingest_checkpoints ADD PRIMARY KEY (dataset, source);

    CREATE TABLE {schema}.parser_states (
        dataset text PRIMARY KEY, state bytea NOT NULL,
        updated_at timestamptz NOT NULL DEFAULT now());
    INSERT INTO {schema}.parser_states (dataset, state, updated_at)
        SELECT 'HDFS_v1', state, updated_at FROM {schema}.parser_state;
    DROP TABLE {schema}.parser_state;
END IF;
-- Tables made before the machine of a line was stored. Loading the log again fills it in.
IF to_regclass({regclass}) IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = {name} AND table_name = 'raw_logs' AND column_name = 'host'
) THEN
    ALTER TABLE {schema}.raw_logs ADD COLUMN host text;
END IF;
END
$migrate$;
"""

# Arbitrary constant used as the advisory lock key for ingestion.
_INGEST_LOCK_KEY = 7_420_191


class NotBuilt(RuntimeError):
    """Tables are missing that an earlier command creates; the message names the command."""


def connect(database_url: str) -> psycopg.Connection:
    # Autocommit, so that every `with conn.transaction():` block is a real transaction
    # that commits on exit. Without it, an earlier SELECT opens an implicit transaction
    # and the block only becomes a savepoint inside it, leaving the batch uncommitted.
    return psycopg.connect(database_url, connect_timeout=10, autocommit=True)


def connect_readonly(database_url: str, statement_timeout_ms: int = 0) -> psycopg.Connection:
    """A connection whose transactions are all read-only: any INSERT, UPDATE, DELETE or
    DDL fails with "cannot execute ... in a read-only transaction". Used by the MCP tools,
    so the agent cannot change data even if a tool had a bug. With the SELECT-only role
    from `emberwatch guard reader-role` this is a second, independent layer.

    statement_timeout_ms > 0 makes PostgreSQL cancel any query that runs longer.
    """
    options = "-c default_transaction_read_only=on"
    if statement_timeout_ms > 0:
        options += f" -c statement_timeout={int(statement_timeout_ms)}"
    return psycopg.connect(database_url, connect_timeout=10, autocommit=True, options=options)


def create_tables(conn: psycopg.Connection, schema: str) -> None:
    with conn.transaction():
        conn.execute(
            sql.SQL(_MIGRATE).format(
                schema=sql.Identifier(schema),
                name=sql.Literal(schema),
                regclass=sql.Literal(f'"{schema}".raw_logs'),
            )
        )
        conn.execute(sql.SQL(_DDL).format(schema=sql.Identifier(schema)))


def try_ingest_lock(conn: psycopg.Connection, wait_s: float = 2.0) -> bool:
    """Only one ingest process may run at a time: concurrent runs on one dataset would
    each write their own copy of its Drain3 state.

    A session-level advisory lock is released automatically when the connection closes, but
    the server can notice the close a moment later. So a lock that is taken is tried again
    for wait_s seconds, or a command started right after another one would be refused.
    """
    end = time.monotonic() + wait_s
    while True:
        row = conn.execute("SELECT pg_try_advisory_lock(%s)", (_INGEST_LOCK_KEY,)).fetchone()
        if row[0]:
            return True
        if time.monotonic() >= end:
            return False
        time.sleep(0.05)


def get_checkpoint(conn: psycopg.Connection, schema: str, dataset: str, source: str) -> int:
    row = conn.execute(
        sql.SQL(
            "SELECT last_line_no FROM {}.ingest_checkpoints WHERE dataset = %s AND source = %s"
        ).format(sql.Identifier(schema)),
        (dataset, source),
    ).fetchone()
    return int(row[0]) if row else 0


def load_parser_state(conn: psycopg.Connection, schema: str, dataset: str) -> bytes | None:
    row = conn.execute(
        sql.SQL("SELECT state FROM {}.parser_states WHERE dataset = %s").format(
            sql.Identifier(schema)
        ),
        (dataset,),
    ).fetchone()
    return bytes(row[0]) if row else None


# Every table that holds rows of a dataset (session_labels too: `labels` reloads them).
_DATASET_TABLES = (
    "raw_logs",
    "log_line_sessions",
    "templates",
    "session_labels",
    "ingest_checkpoints",
    "parser_states",
    "ingest_runs",
)


def delete_dataset(conn: psycopg.Connection, schema: str, dataset: str) -> int:
    """Remove a dataset in one transaction, so it can be loaded again from scratch (after
    a change to its parser settings). Returns the number of log lines removed."""
    with conn.transaction():
        removed = 0
        for table in _DATASET_TABLES:
            cur = conn.execute(
                sql.SQL("DELETE FROM {}.{} WHERE dataset = %s").format(
                    sql.Identifier(schema), sql.Identifier(table)
                ),
                (dataset,),
            )
            if table == "raw_logs":
                removed = cur.rowcount
    return removed
