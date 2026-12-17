"""Run the agent and store what it returns. Shared by log-agent-explain and log-agent-diff.

The agent reads through the read-only MCP tools; storing the explanation (and the
summary of a deploy-diff) happens here, with the normal connection, after it returns.
"""

from __future__ import annotations

import uuid
from typing import Any

import psycopg

from log_agent.agent import store
from log_agent.agent.graph import LogAgent
from log_agent.agent.schemas import AgentResult
from log_agent.config import Settings
from log_agent.deploy_diff import store as diff_store


def explain_anomaly(
    conn: psycopg.Connection | None,
    settings: Settings,
    agent: LogAgent,
    block_id: str,
    run_id: str | None = None,
) -> tuple[AgentResult, uuid.UUID | None]:
    """Explain one flagged block; save it when a connection is given."""
    result = agent.explain_anomaly(block_id, run_id)
    if conn is None:
        return result, None
    store.create_tables(conn, settings.agent_schema)
    return result, store.save_explanation(conn, settings.agent_schema, result, settings.llm_model)


def explain_diff(
    conn: psycopg.Connection | None,
    settings: Settings,
    agent: LogAgent,
    diff_id: uuid.UUID | None = None,
    window: dict[str, Any] | None = None,
) -> tuple[AgentResult, uuid.UUID | None]:
    """Explain a saved diff (and write its summary) or an unsaved window."""
    result = agent.explain_diff(str(diff_id) if diff_id else None, window)
    if conn is None:
        return result, None
    store.create_tables(conn, settings.agent_schema)
    explanation_id = store.save_explanation(conn, settings.agent_schema, result, settings.llm_model)
    if diff_id is not None:
        diff_store.set_summary(conn, settings.diff_schema, diff_id, result.explanation.summary)
    return result, explanation_id


def format_result(result: AgentResult, explanation_id: uuid.UUID | None) -> list[str]:
    e = result.explanation
    head = f"explanation {explanation_id}" if explanation_id else "explanation (not saved)"
    return [
        f"{head} for {result.kind} {result.target_id} ({result.latency_ms / 1000:.1f} s)",
        f"summary:        {e.summary}",
        f"likely cause:   {e.likely_cause}",
        f"next step:      {e.suggested_next_step}",
        f"runbooks used:  {', '.join(result.runbook_ids) or '-'}",
        f"tools called:   {', '.join(result.tools_called)}",
        f"masked values:  {result.masked_entities} replaced by Presidio before the model call",
    ]
