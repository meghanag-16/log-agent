"""Run the agent and store what it returns. Shared by emberwatch explain and emberwatch diff.

The agent reads through the read-only MCP tools; storing the explanation (and the
summary of a deploy-diff) happens here, with the normal connection, after it returns.
So does the write side of the explanation cache: a new model answer that passed every
check is stored for reuse, and a cache hit is counted.
"""

from __future__ import annotations

import uuid
from typing import Any

import psycopg

from emberwatch.agent import prompts, store
from emberwatch.agent.graph import EmberwatchAgent
from emberwatch.agent.schemas import AgentResult
from emberwatch.config import Settings
from emberwatch.deploy_diff import store as diff_store
from emberwatch.guardrails import cache
from emberwatch.guardrails.cache import template_ids


def explain_anomaly(
    conn: psycopg.Connection | None,
    settings: Settings,
    agent: EmberwatchAgent,
    block_id: str,
    run_id: str | None = None,
) -> tuple[AgentResult, uuid.UUID | None]:
    """Explain one flagged block; save it when a connection is given."""
    result = agent.explain_anomaly(block_id, run_id)
    if conn is None:
        return result, None
    return result, _save(conn, settings, result)


def explain_diff(
    conn: psycopg.Connection | None,
    settings: Settings,
    agent: EmberwatchAgent,
    diff_id: uuid.UUID | None = None,
    window: dict[str, Any] | None = None,
) -> tuple[AgentResult, uuid.UUID | None]:
    """Explain a saved diff (and write its summary) or an unsaved window."""
    result = agent.explain_diff(str(diff_id) if diff_id else None, window)
    if conn is None:
        return result, None
    explanation_id = _save(conn, settings, result)
    # A fallback is not a model summary: the diff keeps no summary, so that
    # `emberwatch explain diff <id>` can still fill it in once the model answers.
    if diff_id is not None and result.source != "fallback":
        diff_store.set_summary(conn, settings.diff_schema, diff_id, result.explanation.summary)
    return result, explanation_id


def _save(conn: psycopg.Connection, settings: Settings, result: AgentResult) -> uuid.UUID:
    schema = settings.agent_schema
    store.create_tables(conn, schema)
    explanation_id = store.save_explanation(conn, schema, result)
    if result.source == "cache" and result.cache_key:
        cache.record_hit(conn, schema, result.cache_key)
    elif result.cacheable and result.cache_key:
        cache.put(
            conn, schema, result.cache_key, result.kind, result.model,
            prompts.PROMPT_VERSION, template_ids(result.kind, result.context),
            result.explanation.model_dump(), result.runbook_ids,
        )  # fmt: skip
    return explanation_id


SOURCE_NOTE = {
    "model": "model",
    "cache": "explanation cache (same templates and counts as an earlier answer) by",
    "fallback": "rule-based fallback (the model gave no valid answer)",
}


def format_result(result: AgentResult, explanation_id: uuid.UUID | None) -> list[str]:
    e = result.explanation
    head = f"explanation {explanation_id}" if explanation_id else "explanation (not saved)"
    lines = [
        f"{head} for {result.kind} {result.target_id} ({result.latency_ms / 1000:.1f} s)",
        f"summary:        {e.summary}",
        f"likely cause:   {e.likely_cause}",
        f"next step:      {e.suggested_next_step}",
        f"runbooks used:  {', '.join(result.runbook_ids) or '-'}",
        f"tools called:   {', '.join(result.tools_called)}",
        f"masked values:  {result.masked_entities} replaced by masking before the model call",
        f"answer from:    {SOURCE_NOTE[result.source]} {result.model or ''}".rstrip()
        + f", model calls: {result.attempts}",
    ]
    for problem in result.problems:
        lines.append(f"rejected:       {problem}")
    for flag in result.injection_flags:
        lines.append(
            f"FLAGGED:        {flag['where']} withheld ({', '.join(flag['rules'])}): "
            f"{flag['text'][:120]}"
        )
    for warning in result.warnings:
        lines.append(f"warning:        {warning}")
    return lines
