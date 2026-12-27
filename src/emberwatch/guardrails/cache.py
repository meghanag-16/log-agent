"""Explanation cache in PostgreSQL (table <AGENT_SCHEMA>.explanation_cache).

A model call costs tens of seconds on a CPU, and many HDFS blocks fail in exactly the
same way. An answer is reused when the facts the model would see are the same:

- anomaly: the same templates with the same counts (the event-count vector the detector
  scores), the same template texts, the same retrieved runbook sections;
- deploy-diff: the same changed error templates with the same counts and the same line
  totals and error shares.

The key also holds PROMPT_VERSION and the kind of model ("cloud", or the name of the local
model), so a changed prompt or model setup never serves an old answer, and the runbook text
hashes, so editing a runbook invalidates the answers that used it. Timestamps, block ids and
detector scores are not part of the key: two blocks with the same counts get the same
explanation.

Only answers that came from the model, passed every check and had no flagged lines are
stored. The agent only reads the cache (read-only connection); the command line writes
it, next to the explanations table.
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any, Protocol

import psycopg
from psycopg import sql

from emberwatch import db

log = logging.getLogger(__name__)

_DDL = """
CREATE TABLE IF NOT EXISTS {schema}.explanation_cache (
    cache_key      text        PRIMARY KEY,  -- sha256 of the facts, kind of model, prompt
    kind           text        NOT NULL CHECK (kind IN ('anomaly', 'diff')),
    llm_model      text        NOT NULL,  -- "provider:model" that wrote the answer
    prompt_version text        NOT NULL,
    template_ids   integer[]   NOT NULL,   -- templates the answer is about
    explanation    jsonb       NOT NULL,   -- summary, likely_cause, suggested_next_step
    runbook_ids    text[]      NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    hits           integer     NOT NULL DEFAULT 0,
    last_hit_at    timestamptz
);
"""


class Cache(Protocol):
    def get(self, key: str) -> dict[str, Any] | None: ...


def _hash_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def facts_for_key(kind: str, context: dict[str, Any]) -> dict[str, Any]:
    """The part of the (masked) context that decides the answer."""
    if kind == "anomaly":
        events = context["sequence"]["events"]
        return {
            "templates": sorted(
                [e["template_id"], e["count"], _hash_text(e["template"])] for e in events
            )
        }
    d = context["diff"]
    return {
        "changes": sorted(
            [c["template_id"], c["change"], c["n_before"], c["n_after"], _hash_text(c["template"])]
            for c in d["changes"]
        ),
        "lines": [d["lines_before"], d["lines_after"]],
        "error_share": [d["error_share_before"], d["error_share_after"]],
    }


def template_ids(kind: str, context: dict[str, Any]) -> list[int]:
    items = context["sequence"]["events"] if kind == "anomaly" else context["diff"]["changes"]
    return sorted({int(x["template_id"]) for x in items})


def cache_key(
    kind: str,
    context: dict[str, Any],
    hits: list[dict[str, Any]],
    llm_model: str,
    prompt_version: str,
) -> str:
    payload = {
        "kind": kind,
        "model": llm_model,
        "prompt": prompt_version,
        "facts": facts_for_key(kind, context),
        "runbooks": [[h["runbook_id"], h["section"], _hash_text(h["text"])] for h in hits],
    }
    return _hash_text(json.dumps(payload, sort_keys=True, separators=(",", ":")))


def create_tables(conn: psycopg.Connection, schema: str) -> None:
    with conn.transaction():
        conn.execute(sql.SQL(_DDL).format(schema=sql.Identifier(schema)))


class PgCache:
    """Read side, used inside the agent. Any database problem counts as a miss: the
    cache must never stop an explanation."""

    def __init__(self, database_url: str, schema: str, statement_timeout_ms: int = 5000):
        self._url = database_url
        self._schema = schema
        self._timeout = statement_timeout_ms

    def get(self, key: str) -> dict[str, Any] | None:
        try:
            with db.connect_readonly(self._url, self._timeout) as conn:
                row = conn.execute(
                    sql.SQL(
                        "SELECT explanation, runbook_ids, llm_model FROM {}.explanation_cache "
                        "WHERE cache_key = %s"
                    ).format(sql.Identifier(self._schema)),
                    (key,),
                ).fetchone()
        except psycopg.errors.UndefinedTable:  # nothing was ever stored
            return None
        except psycopg.Error as exc:
            log.warning("the answer cache cannot be read, so a model is asked: %s", exc)
            return None
        if row is None:
            return None
        return {"explanation": row[0], "runbook_ids": list(row[1]), "model": row[2]}


def put(
    conn: psycopg.Connection,
    schema: str,
    key: str,
    kind: str,
    llm_model: str,
    prompt_version: str,
    ids: list[int],
    explanation: dict[str, Any],
    runbook_ids: list[str],
) -> None:
    """Store an answer; an existing entry for the same key is kept as it is."""
    with conn.transaction():
        conn.execute(
            sql.SQL(
                "INSERT INTO {}.explanation_cache (cache_key, kind, llm_model, prompt_version, "
                "template_ids, explanation, runbook_ids) VALUES (%s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (cache_key) DO NOTHING"
            ).format(sql.Identifier(schema)),
            (key, kind, llm_model, prompt_version, ids, json.dumps(explanation), runbook_ids),
        )


def record_hit(conn: psycopg.Connection, schema: str, key: str) -> None:
    with conn.transaction():
        conn.execute(
            sql.SQL(
                "UPDATE {}.explanation_cache SET hits = hits + 1, last_hit_at = now() "
                "WHERE cache_key = %s"
            ).format(sql.Identifier(schema)),
            (key,),
        )


def stats(conn: psycopg.Connection, schema: str) -> dict[str, Any]:
    """Entries and hits in the cache, and the share of stored explanations served from it."""
    s = sql.Identifier(schema)
    entries, hits = conn.execute(
        sql.SQL("SELECT count(*), coalesce(sum(hits), 0) FROM {}.explanation_cache").format(s)
    ).fetchone()
    rows = conn.execute(
        sql.SQL("SELECT source, count(*) FROM {}.explanations GROUP BY source").format(s)
    ).fetchall()
    by_source = {src: int(n) for src, n in rows}
    total = sum(by_source.values())
    return {
        "entries": int(entries),
        "hits": int(hits),
        "explanations_by_source": by_source,
        "hit_rate": (by_source.get("cache", 0) / total) if total else None,
    }
