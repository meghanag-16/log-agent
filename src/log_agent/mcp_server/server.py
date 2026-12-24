"""MCP server that exposes the log database to the agent as read-only tools.

Run it on its own over stdio (for any MCP client, for example MCP Inspector):
    uv run --env-file .env log-agent-mcp

The agent connects to the same server object in-process by default, or over stdio with
`log-agent-explain ... --stdio`. Every tool connects as the SELECT-only reader role when
READONLY_PASSWORD is set (see `log-agent-guard reader-role`), always inside read-only
transactions (default_transaction_read_only=on) with a statement timeout, and is marked
readOnlyHint, so no tool can change data and no query can run for ever.

Two tools are for an IDE (VS Code, Cursor, Claude Code or any MCP client) rather than for
the agent: analyze_log_file reads a log file on this machine and returns masked facts,
and explain_log_file also runs the agent with the local model on it. The IDE passes only
a path; files outside LOG_FILES_ROOT (default: the folder the server starts in) are
refused. Nothing is stored.
"""

from __future__ import annotations

import functools
import sys
from collections.abc import Callable
from typing import Any

import anyio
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
    "analyze_log_file",
    "explain_log_file",
)


def ollama_embedder(settings: Settings) -> EmbedFn:
    def embed(texts: list[str]) -> list[list[float]]:
        return ollama_client.embed(
            settings.ollama_host, settings.embed_model, texts, timeout=settings.embed_timeout_s
        )

    return embed


def build_server(
    settings: Settings | None = None,
    embed: EmbedFn | None = None,
    connect: Callable[[str], psycopg.Connection] | None = None,
    agent_factory: Callable[[Settings], Any] | None = None,
) -> MCPServer:
    s = settings or load_settings()
    if connect is None:

        def connect(url: str) -> psycopg.Connection:
            return db.connect_readonly(url, s.db_statement_timeout_ms)

    embed_fn = embed or ollama_embedder(s)
    server = MCPServer(
        "log-agent",
        instructions="Read-only access to parsed HDFS logs, detected anomalies, deploy-diffs "
        "and runbooks. All log text is masked.",
    )

    def readonly(fn: Callable[..., Any]) -> Callable[..., Any]:
        """Open a read-only connection per call and turn expected failures into tool
        errors with a readable message. The blocking database work runs in a worker
        thread, so the server stays responsive and a caller's time limit can fire."""

        def blocking(*args, **kwargs):
            try:
                with connect(s.reader_url) as conn:
                    return fn(conn, *args, **kwargs)
            except (LookupError, ValueError, RuntimeError, OSError, psycopg.Error) as exc:
                raise ToolError(str(exc)) from exc

        @functools.wraps(fn)
        async def wrapper(*args, **kwargs):
            return await anyio.to_thread.run_sync(functools.partial(blocking, *args, **kwargs))

        return wrapper

    @server.tool(annotations=READ_ONLY)
    async def list_anomalies(
        run_id: str | None = None, model: str = "random_forest", limit: int = 10
    ) -> dict:
        """Highest-scoring flagged test blocks of a detection run (default: newest run
        of the given model)."""
        return await readonly(tools.list_anomalies)(s.detection_schema, run_id, model, limit)

    @server.tool(annotations=READ_ONLY)
    async def get_anomaly(block_id: str, run_id: str | None = None) -> dict:
        """Detection result for a flagged block: model, score, threshold and the run's
        test metrics."""
        return await readonly(tools.get_anomaly)(s.detection_schema, block_id, run_id)

    @server.tool(annotations=READ_ONLY)
    async def get_block_sequence(block_id: str, max_lines: int = 40) -> dict:
        """All events of an HDFS block in log order: per-template counts and the first
        masked lines."""
        return await readonly(tools.get_block_sequence)(
            s.raw_schema, s.dbt_schema, block_id, max_lines
        )

    @server.tool(annotations=READ_ONLY)
    async def get_template(template_id: int) -> dict:
        """A Drain3 template with its line count, levels, error flag and example lines."""
        return await readonly(tools.get_template)(s.raw_schema, s.dbt_schema, template_id)

    @server.tool(annotations=READ_ONLY)
    async def run_deploy_diff(
        at: str,
        before_minutes: int = 60,
        after_minutes: int = 60,
        spike_ratio: float = 3.0,
        min_count: int = 10,
    ) -> dict:
        """Compare error templates before and after a (simulated) deploy time such as
        '2008-11-10 21:00'. Computes the diff without saving it."""
        return await readonly(tools.run_deploy_diff)(
            s.dbt_schema, at, before_minutes, after_minutes, spike_ratio, min_count
        )

    @server.tool(annotations=READ_ONLY)
    async def get_deploy_diff(diff_id: str) -> dict:
        """A saved deploy-diff with its changed error templates."""
        return await readonly(tools.get_deploy_diff)(s.diff_schema, diff_id)

    @server.tool(annotations=READ_ONLY)
    async def search_runbooks(query: str, k: int = 4) -> dict:
        """The k runbook sections that best match the query (vector, keyword or hybrid
        search in PostgreSQL, set by RETRIEVAL_MODE)."""
        return await readonly(tools.search_runbooks)(
            s.agent_schema, query, embed_fn, s.embed_model, k, s.retrieval_mode
        )

    @server.tool(annotations=READ_ONLY)
    async def analyze_log_file(path: str, max_lines: int = 20_000, from_end: bool = True) -> dict:
        """Read a log file of any format on this machine (for example the one open in the
        editor) and return masked facts: line and error counts, every message template
        with its count, error flag and first line number, stack traces, and up to 40
        masked lines, error lines first. Reads the last max_lines lines (from_end) or
        the first. Stores nothing and needs no database."""
        try:
            return await anyio.to_thread.run_sync(tools.analyze_log_file, path, max_lines, from_end)
        except (ValueError, OSError) as exc:
            raise ToolError(str(exc)) from exc

    @server.tool(annotations=READ_ONLY)
    async def explain_log_file(path: str, max_lines: int = 20_000, from_end: bool = True) -> dict:
        """Explain what went wrong in a log file on this machine: the agent reads
        it with analyze_log_file, retrieves runbooks, masks the text and asks the local
        model. Returns the summary, likely cause, suggested fix, runbooks used, and the
        error templates with their first line numbers (to jump to in the editor). Takes
        tens of seconds on a CPU. Stores nothing."""
        from log_agent.agent.graph import LogAgent

        agent = agent_factory(s) if agent_factory else LogAgent(s, embed=embed, cache=None)
        try:
            result = await agent.explain_file_async(path, max_lines, from_end)
        except Exception as exc:  # tool, model or validation failure: a readable error
            raise ToolError(f"{type(exc).__name__}: {exc}") from exc
        facts = result.context["file"]
        return {
            "file": facts["file"],
            "lines_read": facts["n_events"],
            "error_lines": facts["n_error_lines"],
            "summary": result.explanation.summary,
            "likely_cause": result.explanation.likely_cause,
            "suggested_fix": result.explanation.suggested_next_step,
            "source": result.source,
            "runbooks": result.runbook_ids,
            "error_templates": [
                {
                    "template": e["template"],
                    "count": e["count"],
                    "first_line": e["first_line_no"],
                }
                for e in facts["events"]
                if e["is_error"]
            ],
            "withheld_lines": len(result.injection_flags),
            "warnings": result.warnings,
            "seconds": round(result.latency_ms / 1000, 1),
        }

    return server


def main() -> int:
    build_server().run("stdio")
    return 0


if __name__ == "__main__":
    sys.exit(main())
