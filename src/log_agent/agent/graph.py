"""The explanation agent: a fixed LangGraph flow over the read-only MCP tools.

    collect -> retrieve -> mask -> generate -> validate

collect   calls MCP tools for the facts (anomaly: get_anomaly + get_block_sequence;
          diff: get_deploy_diff for a saved diff, run_deploy_diff for a window)
retrieve  calls the MCP tool search_runbooks with the block's or diff's error templates
mask      runs Presidio over every log template and log line, then renders the facts
          as text, so nothing that looks like personal data reaches the model
generate  asks the local Ollama model for JSON, constrained to the Explanation schema
validate  checks the answer with Pydantic

The order is fixed on purpose (not chosen by the model): a 1-3B model on a CPU picks
tools unreliably, and a fixed flow gives the same tool calls for the same input, which
the evals rely on. Retry and template fallback on invalid answers belong to the
guardrails and are not part of this flow yet.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
import uuid
from collections.abc import Callable
from typing import Any, Literal, TypedDict

import anyio
from langgraph.graph import END, START, StateGraph
from mcp import Client, StdioServerParameters
from mcp.server.mcpserver import MCPServer
from pydantic import ValidationError

from log_agent import ollama_client
from log_agent.agent import prompts
from log_agent.agent.runbooks import EmbedFn
from log_agent.agent.schemas import AgentResult, Explanation, ExplanationError
from log_agent.config import Settings, load_settings
from log_agent.masking.presidio_masker import mask_for_model_with_count

GenerateFn = Callable[[str], dict[str, Any]]
MaskFn = Callable[[str], tuple[str, int]]


class ToolCallError(RuntimeError):
    """An MCP tool returned an error (for example: unknown block id)."""


class AgentState(TypedDict, total=False):
    kind: Literal["anomaly", "diff"]
    target_id: str
    run_id: str | None
    window: dict[str, Any] | None  # run_deploy_diff arguments, for an unsaved diff
    context: dict[str, Any]
    tools_called: list[str]
    hits: list[dict[str, Any]]
    data_text: str
    masked_entities: int
    prompt: str
    raw_output: dict[str, Any]
    explanation: Explanation


def ollama_generator(settings: Settings, timeout: float = 300.0) -> GenerateFn:
    schema = Explanation.model_json_schema()

    def generate(prompt: str) -> dict[str, Any]:
        return ollama_client.generate_json(
            settings.ollama_host, settings.llm_model, prompt, timeout=timeout, schema=schema
        )

    return generate


async def call_tool(client: Client, name: str, args: dict[str, Any]) -> dict[str, Any]:
    result = await client.call_tool(name, args)
    text = "".join(getattr(c, "text", "") for c in result.content)
    if result.is_error:
        raise ToolCallError(f"{name}: {text}")
    if result.structured_content:
        return dict(result.structured_content)
    return json.loads(text)


def mask_context(context: dict[str, Any], mask: MaskFn) -> tuple[dict[str, Any], int]:
    """Run Presidio over every piece of log-derived text (templates and log lines), one
    string at a time, and return a masked copy with the number of values replaced.

    Only log text is masked, not the prompt's own wording: spaCy's small model tags
    ordinary words such as "Templates" or "x4.25" as person names when it sees them in a
    long mixed text, which would garble the prompt. Repeated strings are masked once.
    """
    cache: dict[str, tuple[str, int]] = {}
    total = 0

    def m(text: str) -> str:
        nonlocal total
        if text not in cache:
            cache[text] = mask(text)
        masked, n = cache[text]
        total += n
        return masked

    out = json.loads(json.dumps(context))  # deep copy of plain JSON data
    if "sequence" in out:
        for e in out["sequence"]["events"]:
            e["template"] = m(e["template"])
        for ln in out["sequence"]["lines"]:
            ln["text"] = m(ln["text"])
    if "diff" in out:
        for c in out["diff"]["changes"]:
            c["template"] = m(c["template"])
    return out, total


def build_graph(client: Client, generate: GenerateFn, mask: MaskFn, k: int = 4):
    async def collect(state: AgentState) -> AgentState:
        called: list[str] = []
        if state["kind"] == "anomaly":
            args = {"block_id": state["target_id"]}
            if state.get("run_id"):
                args["run_id"] = state["run_id"]
            anomaly = await call_tool(client, "get_anomaly", args)
            sequence = await call_tool(
                client, "get_block_sequence", {"block_id": state["target_id"]}
            )
            called += ["get_anomaly", "get_block_sequence"]
            context = {"anomaly": anomaly, "sequence": sequence}
            return {"context": context, "tools_called": called, "run_id": anomaly["run_id"]}
        if state.get("window"):
            diff = await call_tool(client, "run_deploy_diff", state["window"])
            called.append("run_deploy_diff")
        else:
            diff = await call_tool(client, "get_deploy_diff", {"diff_id": state["target_id"]})
            called.append("get_deploy_diff")
        return {"context": {"diff": diff}, "tools_called": called}

    async def retrieve(state: AgentState) -> AgentState:
        ctx = state["context"]
        if state["kind"] == "anomaly":
            query = prompts.retrieval_query_for_anomaly(ctx["sequence"])
        else:
            query = prompts.retrieval_query_for_diff(ctx["diff"])
        found = await call_tool(client, "search_runbooks", {"query": query, "k": k})
        return {"hits": found["hits"], "tools_called": [*state["tools_called"], "search_runbooks"]}

    def mask_node(state: AgentState) -> AgentState:
        ctx, n = mask_context(state["context"], mask)
        if state["kind"] == "anomaly":
            text = prompts.render_anomaly(ctx["anomaly"], ctx["sequence"])
        else:
            text = prompts.render_diff(ctx["diff"])
        return {"data_text": text, "masked_entities": n}

    async def generate_node(state: AgentState) -> AgentState:
        prompt = prompts.build_prompt(state["data_text"], state["hits"])
        # The model call is blocking HTTP; run it in a worker thread.
        raw = await anyio.to_thread.run_sync(generate, prompt)
        return {"prompt": prompt, "raw_output": raw}

    def validate(state: AgentState) -> AgentState:
        try:
            return {"explanation": Explanation.model_validate(state["raw_output"])}
        except ValidationError as exc:
            raise ExplanationError(f"model answer does not match the schema: {exc}") from exc

    g = StateGraph(AgentState)
    g.add_node("collect", collect)
    g.add_node("retrieve", retrieve)
    g.add_node("mask", mask_node)
    g.add_node("generate", generate_node)
    g.add_node("validate", validate)
    g.add_edge(START, "collect")
    g.add_edge("collect", "retrieve")
    g.add_edge("retrieve", "mask")
    g.add_edge("mask", "generate")
    g.add_edge("generate", "validate")
    g.add_edge("validate", END)
    return g.compile()


def stdio_server_params() -> StdioServerParameters:
    """Start the MCP server as a subprocess with the same Python and environment."""
    return StdioServerParameters(
        command=sys.executable, args=["-m", "log_agent.mcp_server.server"], env=dict(os.environ)
    )


def _single_error(group: BaseExceptionGroup) -> BaseException | None:
    errors = list(group.exceptions)
    while len(errors) == 1 and isinstance(errors[0], BaseExceptionGroup):
        errors = list(errors[0].exceptions)
    return errors[0] if len(errors) == 1 else None


class LogAgent:
    def __init__(
        self,
        settings: Settings | None = None,
        *,
        generate: GenerateFn | None = None,
        embed: EmbedFn | None = None,
        mask: MaskFn = mask_for_model_with_count,
        server: MCPServer | StdioServerParameters | None = None,
        stdio: bool = False,
        k: int = 4,
    ) -> None:
        self.settings = settings or load_settings()
        self._generate = generate or ollama_generator(self.settings)
        self._mask = mask
        self._k = k
        if server is not None:
            self._server = server
        elif stdio:
            self._server = stdio_server_params()
        else:
            from log_agent.mcp_server.server import build_server

            self._server = build_server(self.settings, embed=embed)
            # In-process, the server logs every tool error with a full traceback, although
            # the same error is raised to the caller as ToolCallError. Keep only that.
            logging.getLogger("mcp.server").setLevel(logging.CRITICAL)

    async def _run(self, state: AgentState) -> AgentResult:
        started = time.perf_counter()
        try:
            async with Client(self._server) as client:
                graph = build_graph(client, self._generate, self._mask, self._k)
                out: AgentState = await graph.ainvoke(state)
        except BaseExceptionGroup as group:
            # The MCP client runs in a task group, which wraps any error in a group.
            # Re-raise the one real error so callers can catch ToolCallError and friends.
            leaf = _single_error(group)
            if leaf is None:
                raise
            raise leaf from None
        run_id = out.get("run_id")
        return AgentResult(
            kind=state["kind"],
            target_id=state["target_id"],
            explanation=out["explanation"],
            runbook_ids=list(dict.fromkeys(h["runbook_id"] for h in out["hits"])),
            tools_called=out["tools_called"],
            masked_entities=out["masked_entities"],
            prompt_chars=len(out["prompt"]),
            latency_ms=(time.perf_counter() - started) * 1000,
            raw_output=out["raw_output"],
            run_id=uuid.UUID(run_id) if run_id else None,
            context=out["context"],
        )

    async def explain_anomaly_async(self, block_id: str, run_id: str | None = None) -> AgentResult:
        return await self._run({"kind": "anomaly", "target_id": block_id, "run_id": run_id})

    async def explain_diff_async(
        self, diff_id: str | None = None, window: dict[str, Any] | None = None
    ) -> AgentResult:
        if (diff_id is None) == (window is None):
            raise ValueError("give either a saved diff id or a window, not both")
        target = diff_id or f"window:{window['at']}"
        return await self._run({"kind": "diff", "target_id": target, "window": window})

    def explain_anomaly(self, block_id: str, run_id: str | None = None) -> AgentResult:
        return anyio.run(self.explain_anomaly_async, block_id, run_id)

    def explain_diff(
        self, diff_id: str | None = None, window: dict[str, Any] | None = None
    ) -> AgentResult:
        return anyio.run(self.explain_diff_async, diff_id, window)
