"""Tables of the agent, in their own schema (AGENT_SCHEMA, default "agent").

runbook_chunks holds every runbook section with its embedding (pgvector), and
explanations holds every structured answer the agent produced, for an anomalous block
or a deploy-diff, with where it came from (model, cache or fallback), the model calls it
took and any log lines withheld as injected instructions. explanation_cache holds the
reusable answers (emberwatch.guardrails.cache). The agent itself only reads; the command
line writes these tables.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Sequence

import psycopg
from psycopg import sql

from emberwatch.agent.schemas import AgentResult
from emberwatch.guardrails import cache

_DDL = """
CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS {schema};

-- One row per runbook section. The vector column has no fixed size, so a different
-- embedding model can be used; search only compares rows of the configured model.
CREATE TABLE IF NOT EXISTS {schema}.runbook_chunks (
    runbook_id   text        NOT NULL,  -- file name without .md
    chunk_no     integer     NOT NULL,
    title        text        NOT NULL,
    section      text        NOT NULL,
    body         text        NOT NULL,
    content_hash text        NOT NULL,  -- sha256 of the embedded text
    embed_model  text        NOT NULL,
    embedding    vector      NOT NULL,
    indexed_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (runbook_id, chunk_no)
);

-- Full-text search over each section, for keyword and hybrid retrieval. Generated, so it
-- is always in step with the text and needs no re-embedding.
ALTER TABLE {schema}.runbook_chunks ADD COLUMN IF NOT EXISTS search_text tsvector
    GENERATED ALWAYS AS (to_tsvector('english', title || ' ' || section || ' ' || body)) STORED;

CREATE TABLE IF NOT EXISTS {schema}.explanations (
    explanation_id      uuid        PRIMARY KEY,
    created_at          timestamptz NOT NULL DEFAULT now(),
    kind                text        NOT NULL CHECK (kind IN ('anomaly', 'diff')),
    target_id           text        NOT NULL,  -- block id, or diff id (or window) for a diff
    run_id              uuid,                  -- detection run of an anomaly
    llm_model           text        NOT NULL,  -- "provider:model", or none (fallback)
    summary             text        NOT NULL,
    likely_cause        text        NOT NULL,
    suggested_next_step text        NOT NULL,
    runbook_ids         text[]      NOT NULL,  -- runbooks retrieved for the prompt
    tools_called        text[]      NOT NULL,  -- MCP tools the agent called, in order
    masked_entities     integer     NOT NULL,  -- values Presidio replaced in the prompt
    prompt_chars        integer     NOT NULL,
    latency_ms          double precision NOT NULL,
    raw_output          jsonb       NOT NULL
);

-- Guardrail columns, added in place so existing tables keep their rows.
ALTER TABLE {schema}.explanations
    ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'model'
        CHECK (source IN ('model', 'cache', 'fallback')),
    ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS injection_flags jsonb NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS problems text[] NOT NULL DEFAULT '{{}}',
    ADD COLUMN IF NOT EXISTS cache_key text;

CREATE INDEX IF NOT EXISTS explanations_target_idx
    ON {schema}.explanations (kind, target_id, created_at DESC);
"""


def create_tables(conn: psycopg.Connection, schema: str) -> None:
    with conn.transaction():
        conn.execute(sql.SQL(_DDL).format(schema=sql.Identifier(schema)))
    cache.create_tables(conn, schema)


def vector_literal(values: Sequence[float]) -> str:
    """pgvector text form, for example [0.1,0.2]."""
    return "[" + ",".join(repr(float(v)) for v in values) + "]"


def save_explanation(
    conn: psycopg.Connection,
    schema: str,
    result: AgentResult,
) -> uuid.UUID:
    explanation_id = uuid.uuid4()
    e = result.explanation
    with conn.transaction():
        conn.execute(
            sql.SQL(
                "INSERT INTO {}.explanations (explanation_id, kind, target_id, run_id, "
                "llm_model, summary, likely_cause, suggested_next_step, runbook_ids, "
                "tools_called, masked_entities, prompt_chars, latency_ms, raw_output, source, "
                "attempts, injection_flags, problems, cache_key) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, "
                "%s, %s, %s, %s, %s)"
            ).format(sql.Identifier(schema)),
            (
                explanation_id, result.kind, result.target_id, result.run_id,
                result.model or "none",
                e.summary, e.likely_cause, e.suggested_next_step, result.runbook_ids,
                result.tools_called, result.masked_entities, result.prompt_chars,
                result.latency_ms, json.dumps(result.raw_output), result.source,
                result.attempts, json.dumps(result.injection_flags), result.problems,
                result.cache_key,
            ),
        )  # fmt: skip
    return explanation_id
