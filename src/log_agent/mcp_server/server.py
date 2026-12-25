"""MCP server that exposes the log database to the agent as read-only tools.

Run it on its own over stdio (for any MCP client, for example MCP Inspector):
    uv run --env-file .env log-agent-mcp

The agent connects to the same server object in-process by default, or over stdio with
`log-agent-explain ... --stdio`. Every tool connects as the SELECT-only reader role when
READONLY_PASSWORD is set (see `log-agent-guard reader-role`), always inside read-only
transactions (default_transaction_read_only=on) with a statement timeout, and is marked
readOnlyHint, so no tool can change data and no query can run for ever.

The tools that take `log` work on a log file of any format, named by its path, and on the
stored datasets HDFS_v1 and BGL. Files outside LOG_FILES_ROOT (default: the folder the server
starts in) are refused. investigate_log runs the whole agent, for an MCP client that wants
an answer instead of facts.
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

from log_agent import db
from log_agent.agent.runbooks import EmbedFn, runbooks_of_other_systems
from log_agent.config import Settings, load_settings
from log_agent.llm.embeddings import embed as ollama_embed
from log_agent.mcp_server import log_checks, tools
from log_agent.sources import SourceCache
from log_agent.state import load_config_env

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
    "log_overview",
    "list_incidents",
    "get_incident",
    "past_incidents",
    "compare_before_after",
    "find_patterns",
    "pattern_history",
    "show_lines",
    "lines_before",
    "search_lines",
    "investigate_log",
)


def ollama_embedder(settings: Settings) -> EmbedFn:
    def embed(texts: list[str]) -> list[list[float]]:
        return ollama_embed(
            settings.ollama_host, settings.embed_model, texts, timeout=settings.embed_timeout_s
        )

    return embed


def build_server(
    settings: Settings | None = None,
    embed: EmbedFn | None = None,
    connect: Callable[[str], psycopg.Connection] | None = None,
    agent_factory: Callable[[Settings], Any] | None = None,
    logs: SourceCache | None = None,
) -> MCPServer:
    s = settings or load_settings()
    if connect is None:

        def connect(url: str) -> psycopg.Connection:
            return db.connect_readonly(url, s.db_statement_timeout_ms)

    embed_fn = embed or ollama_embedder(s)
    logs = logs or SourceCache(s, tools.resolve_path)
    server = MCPServer(
        "log-agent",
        instructions="Read-only access to log files of any format and to the stored HDFS_v1 and "
        "BGL logs: incidents, message patterns, comparisons and runbooks. All log text is masked.",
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
        dataset: str = "HDFS_v1",
    ) -> dict:
        """Compare error templates before and after a (simulated) deploy time such as
        '2008-11-10 21:00', in HDFS_v1 or BGL. Computes the diff without saving it."""
        return await readonly(tools.run_deploy_diff)(
            s.dbt_schema, at, before_minutes, after_minutes, spike_ratio, min_count,
            dataset=dataset,
        )  # fmt: skip

    @server.tool(annotations=READ_ONLY)
    async def get_deploy_diff(diff_id: str) -> dict:
        """A saved deploy-diff with its changed error templates."""
        return await readonly(tools.get_deploy_diff)(s.diff_schema, diff_id)

    @server.tool(annotations=READ_ONLY)
    async def search_runbooks(query: str, k: int = 4, log: str | None = None) -> dict:
        """The k runbook sections that best match the query (vector, keyword or hybrid
        search in PostgreSQL, set by RETRIEVAL_MODE; by shared words over the runbook files
        when the database or the embedding model cannot be reached, which is noted). With a
        log, runbooks written for another system are left out."""

        def search() -> dict:
            without = runbooks_of_other_systems(logs.get(log).format) if log else []
            try:
                with connect(s.reader_url) as conn:
                    return tools.search_runbooks(
                        conn, s.agent_schema, query, embed_fn, s.embed_model, k, s.retrieval_mode,
                        without,
                    )  # fmt: skip
            except (psycopg.OperationalError, db.NotBuilt, OSError) as exc:
                return tools.search_runbook_files(query, k, without) | {
                    "note": f"runbooks searched by shared words only ({exc})"
                }

        try:
            return await anyio.to_thread.run_sync(search)
        except (LookupError, ValueError, OSError, RuntimeError, psycopg.Error) as exc:
            raise ToolError(str(exc)) from exc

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

    # --- incidents of any log: a file on this machine, or HDFS_v1 or BGL ---------------

    def on_log(fn: Callable[..., dict]) -> Callable[..., Any]:
        """Run a check on the named log; expected failures become readable tool errors."""

        def blocking(log: str, **kwargs):
            try:
                return fn(logs.get(log), **kwargs)
            except (LookupError, ValueError, RuntimeError, OSError, psycopg.Error) as exc:
                raise ToolError(str(exc)) from exc

        async def call(log: str, **kwargs) -> dict:
            return await anyio.to_thread.run_sync(functools.partial(blocking, log, **kwargs))

        return call

    @server.tool(annotations=READ_ONLY)
    async def log_overview(log: str) -> dict:
        """Size, time span, error patterns and top incidents of a log. log is the path of a
        file of any format, or HDFS_v1 or BGL."""
        return await on_log(log_checks.log_overview)(log)

    @server.tool(annotations=READ_ONLY)
    async def list_incidents(log: str, limit: int = 10) -> dict:
        """The incidents found in a log, the most severe first."""
        return await on_log(log_checks.list_incidents)(log, limit=limit)

    @server.tool(annotations=READ_ONLY)
    async def get_incident(log: str, incident: int) -> dict:
        """One incident: when, how severe and why, and its error patterns."""
        return await on_log(log_checks.get_incident)(log, incident=incident)

    @server.tool(annotations=READ_ONLY)
    async def past_incidents(log: str, incident: int) -> dict:
        """Whether the problem was seen in other logs, its cause then and what fixed it."""
        return await on_log(log_checks.past_incidents)(log, incident=incident)

    @server.tool(annotations=READ_ONLY)
    async def compare_before_after(
        log: str, incident: int | None = None, at: str | None = None, minutes: int = 60
    ) -> dict:
        """Error patterns that are new, vanished or more frequent after the start of an
        incident, or after a time such as a release (YYYY-MM-DD HH:MM)."""
        return await on_log(log_checks.compare_before_after)(
            log, incident=incident, at=at, minutes=minutes
        )

    @server.tool(annotations=READ_ONLY)
    async def find_patterns(log: str, text: str) -> dict:
        """The message patterns of a log that share the most telling words with a text."""
        return await on_log(log_checks.find_patterns)(log, text=text)

    @server.tool(annotations=READ_ONLY)
    async def pattern_history(log: str, pattern_id: int) -> dict:
        """When a message pattern occurs in a log, and its busiest time windows."""
        return await on_log(log_checks.pattern_history)(log, pattern_id=pattern_id)

    @server.tool(annotations=READ_ONLY)
    async def show_lines(
        log: str, pattern_id: int, incident: int | None = None, limit: int = 5
    ) -> dict:
        """Masked example lines of a message pattern."""
        return await on_log(log_checks.show_lines)(
            log, pattern_id=pattern_id, incident=incident, limit=limit
        )

    @server.tool(annotations=READ_ONLY)
    async def lines_before(
        log: str, incident: int | None = None, at: str | None = None, limit: int = 15
    ) -> dict:
        """The masked lines just before an incident, or before a time."""
        return await on_log(log_checks.lines_before)(log, incident=incident, at=at, limit=limit)

    @server.tool(annotations=READ_ONLY)
    async def search_lines(
        log: str, text: str, incident: int | None = None, limit: int = 10
    ) -> dict:
        """Masked lines that have every word of the text."""
        return await on_log(log_checks.search_lines)(log, text=text, incident=incident, limit=limit)

    @server.tool(annotations=READ_ONLY)
    async def investigate_log(log: str, incident: int = 1) -> dict:
        """Investigate one incident of a log (1 = the most severe): the agent runs several of
        the checks above and answers with a summary, the likely cause, the evidence and the
        next steps. Uses the configured cloud models, else the local one, which can take
        minutes. Stores nothing."""
        from log_agent.agent.investigate import Investigator

        agent = agent_factory(s) if agent_factory else Investigator(s, server=server)
        try:
            return (await agent.investigate_async(log, incident)).as_dict()
        except Exception as exc:  # tool, model or validation failure: a readable error
            raise ToolError(f"{type(exc).__name__}: {exc}") from exc

    return server


def main() -> int:
    load_config_env()
    build_server().run("stdio")
    return 0


if __name__ == "__main__":
    sys.exit(main())
