"""The SELECT-only PostgreSQL role used by the agent, the MCP server and every other
read-only command.

`log-agent-guard reader-role` runs this with the main (owner) role. The reader gets:

- LOGIN, no superuser, no CREATEDB, no CREATEROLE, and default_transaction_read_only=on
  as a role setting;
- USAGE on the project's schemas and SELECT on their tables and views, but on
  raw.raw_logs only the columns without unmasked text (content and params are left out),
  and nothing at all on the dbt view line_params, which holds unmasked values;
- default privileges, so tables that the main role creates later in these schemas (for
  example when dbt rebuilds a model) are readable without running the command again.
  A dbt post-hook revokes line_params again after every rebuild.

Nothing else is granted, so INSERT, UPDATE, DELETE, TRUNCATE and DDL fail with
"permission denied" even outside a read-only transaction.
"""

from __future__ import annotations

from dataclasses import dataclass

import psycopg
from psycopg import sql

# Columns of raw_logs the reader may see. content and params hold the original values.
RAW_LOGS_READABLE = (
    "dataset", "source", "line_no", "ts", "pid", "level", "component", "label",
    "content_masked", "template_id", "ingested_at",
)  # fmt: skip
UNMASKED_VIEWS = ("line_params",)  # in the dbt schema


@dataclass
class RoleReport:
    role: str
    created: bool
    schemas: list[str]
    missing_schemas: list[str]


def _schema_exists(conn: psycopg.Connection, schema: str) -> bool:
    row = conn.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (schema,)).fetchone()
    return row is not None


def _relation_exists(conn: psycopg.Connection, schema: str, name: str) -> bool:
    found = conn.execute("SELECT to_regclass(%s)", (f'"{schema}"."{name}"',)).fetchone()
    return found[0] is not None


def ensure_reader_role(
    conn: psycopg.Connection,
    role: str,
    password: str,
    schemas: list[str],
    raw_schema: str,
    dbt_schema: str,
) -> RoleReport:
    """Create or update the reader role and (re)apply its grants. Safe to run again."""
    if not password:
        raise ValueError("set READONLY_PASSWORD in .env first")
    r = sql.Identifier(role)
    owner = conn.execute("SELECT current_user").fetchone()[0]
    dbname = conn.execute("SELECT current_database()").fetchone()[0]
    present = [s for s in schemas if _schema_exists(conn, s)]
    missing = [s for s in schemas if s not in present]
    with conn.transaction():
        exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
        verb = "ALTER" if exists else "CREATE"
        conn.execute(
            sql.SQL(
                "{} ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD {}"
            ).format(sql.SQL(verb), r, sql.Literal(password))
        )
        conn.execute(sql.SQL("ALTER ROLE {} SET default_transaction_read_only = on").format(r))
        conn.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(dbname), r)
        )
        for schema in present:
            s = sql.Identifier(schema)
            conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(s, r))
            conn.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(s, r))
            conn.execute(
                sql.SQL(
                    "ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA {} GRANT SELECT ON TABLES TO {}"
                ).format(sql.Identifier(owner), s, r)
            )
        if raw_schema in present and _relation_exists(conn, raw_schema, "raw_logs"):
            table = sql.Identifier(raw_schema, "raw_logs")
            conn.execute(sql.SQL("REVOKE SELECT ON {} FROM {}").format(table, r))
            conn.execute(
                sql.SQL("GRANT SELECT ({}) ON {} TO {}").format(
                    sql.SQL(", ").join(map(sql.Identifier, RAW_LOGS_READABLE)), table, r
                )
            )
        if dbt_schema in present:
            for view in UNMASKED_VIEWS:
                if _relation_exists(conn, dbt_schema, view):
                    conn.execute(
                        sql.SQL("REVOKE ALL ON {} FROM {}").format(
                            sql.Identifier(dbt_schema, view), r
                        )
                    )
    return RoleReport(role, not exists, present, missing)


@dataclass
class ProbeResult:
    can_select: bool
    write_blocked: bool
    unmasked_blocked: bool
    detail: list[str]


def probe_reader(reader_url: str, agent_schema: str, raw_schema: str) -> ProbeResult:
    """Log in as the reader and prove what it can and cannot do."""
    detail: list[str] = []
    with psycopg.connect(reader_url, connect_timeout=10, autocommit=True) as conn:
        who = conn.execute("SELECT current_user").fetchone()[0]
        detail.append(f"connected as {who}")
        try:
            conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(
                    sql.Identifier(agent_schema, "runbook_chunks")
                )
            ).fetchone()
            can_select = True
        except psycopg.Error as exc:
            can_select = False
            detail.append(f"select failed: {exc.diag.message_primary}")
        write_blocked = False
        try:
            # SET LOCAL lifts the read-only default for this one transaction, so only the
            # missing privilege can stop the write. It is rolled back either way.
            with conn.transaction(force_rollback=True):
                conn.execute("SET LOCAL default_transaction_read_only = off")
                conn.execute("SET LOCAL transaction_read_only = off")
                conn.execute(
                    sql.SQL("CREATE TABLE {} (x int)").format(
                        sql.Identifier(agent_schema, "reader_probe")
                    )
                )
            detail.append("WRITE WAS ALLOWED: the role can create tables")
        except psycopg.Error as exc:
            write_blocked = True
            detail.append(f"write blocked: {exc.diag.message_primary}")
        unmasked_blocked = False
        try:
            conn.execute(
                sql.SQL("SELECT content FROM {} LIMIT 1").format(
                    sql.Identifier(raw_schema, "raw_logs")
                )
            ).fetchone()
            detail.append("UNMASKED TEXT READABLE: raw_logs.content is granted")
        except psycopg.Error as exc:
            unmasked_blocked = True
            detail.append(f"unmasked column blocked: {exc.diag.message_primary}")
    return ProbeResult(can_select, write_blocked, unmasked_blocked, detail)
