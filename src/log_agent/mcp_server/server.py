"""MCP server that exposes the log database to the agent as read-only tools.

Run it on its own over stdio (for any MCP client, for example MCP Inspector):
    uv run --env-file .env log-agent-mcp

The agent connects to the same server object in-process by default, or over stdio with
`log-agent-explain ... --stdio`. Every tool opens a read-only database connection
(default_transaction_read_only=on) and is marked readOnlyHint, so no tool can change data.
"""

from __future__ import annotations

import functools
import sys
from collections.abc import Callable
from typing import Any

import psycopg
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from log_agent import db, ollama_client
from log_agent.agent.runbooks import EmbedFn
from log_agent.config import Settings, load_settings
from log_agent.mcp_server import tools

READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True)

TOOL_NAMES = (
    "list_anomalies",
    "get_anomaly",
    "get_block_sequence",
    "get_template",
    "run_deploy_diff",
    "get_deploy_diff",
    "search_runbooks",
)


def ollama_embedder(settings: Settings) -> EmbedFn:
    def embed(texts: list[str]) -> list[list[float]]:
        return ollama_client.embed(settings.ollama_host, settings.embed_model, texts)

    return embed


def build_server(
    settings: Settings | None = None,
    embed: EmbedFn | None = None,
    connect: Callable[[str], psycopg.Connection] = db.connect_readonly,
) -> MCPServer:
    s = settings or load_settings()
    embed_fn = embed or ollama_embedder(s)
    server = MCPServer(
        "log-agent",
        instructions="Read-only access to parsed HDFS logs, detected anomalies, deploy-diffs "
        "and runbooks. All log text is masked.",
    )

    def readonly(fn: Callable[..., Any]) -> Callable[..., Any]:
        """Open a read-only connection per call and turn expected failures into tool
        errors with a readable message."""

        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            try:
                with connect(s.database_url) as conn:
                    return fn(conn, *args, **kwargs)
            except (LookupError, ValueError, RuntimeError, psycopg.Error) as exc:
                raise ToolError(str(exc)) from exc

        return wrapper

    @server.tool(annotations=READ_ONLY)
    def list_anomalies(
        run_id: str | None = None, model: str = "random_forest", limit: int = 10
    ) -> dict:
        """Highest-scoring flagged test blocks of a detection run (default: newest run
        of the given model)."""
        return readonly(tools.list_anomalies)(s.detection_schema, run_id, model, limit)

    @server.tool(annotations=READ_ONLY)
    def get_anomaly(block_id: str, run_id: str | None = None) -> dict:
        """Detection result for a flagged block: model, score, threshold and the run's
        test metrics."""
        return readonly(tools.get_anomaly)(s.detection_schema, block_id, run_id)

    @server.tool(annotations=READ_ONLY)
    def get_block_sequence(block_id: str, max_lines: int = 40) -> dict:
        """All events of an HDFS block in log order: per-template counts and the first
        masked lines."""
        return readonly(tools.get_block_sequence)(s.raw_schema, s.dbt_schema, block_id, max_lines)

    @server.tool(annotations=READ_ONLY)
    def get_template(template_id: int) -> dict:
        """A Drain3 template with its line count, levels, error flag and example lines."""
        return readonly(tools.get_template)(s.raw_schema, s.dbt_schema, template_id)

    @server.tool(annotations=READ_ONLY)
    def run_deploy_diff(
        at: str,
        before_minutes: int = 60,
        after_minutes: int = 60,
        spike_ratio: float = 3.0,
        min_count: int = 10,
    ) -> dict:
        """Compare error templates before and after a (simulated) deploy time such as
        '2008-11-10 21:00'. Computes the diff without saving it."""
        return readonly(tools.run_deploy_diff)(
            s.dbt_schema, at, before_minutes, after_minutes, spike_ratio, min_count
        )

    @server.tool(annotations=READ_ONLY)
    def get_deploy_diff(diff_id: str) -> dict:
        """A saved deploy-diff with its changed error templates."""
        return readonly(tools.get_deploy_diff)(s.diff_schema, diff_id)

    @server.tool(annotations=READ_ONLY)
    def search_runbooks(query: str, k: int = 4) -> dict:
        """The k runbook sections closest to the query (vector search in pgvector)."""
        return readonly(tools.search_runbooks)(s.agent_schema, query, embed_fn, s.embed_model, k)

    return server


def main() -> int:
    build_server().run("stdio")
    return 0


if __name__ == "__main__":
    sys.exit(main())
