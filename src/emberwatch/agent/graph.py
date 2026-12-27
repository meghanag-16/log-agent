"""The explanation agent: a LangGraph flow over the read-only MCP tools, with guardrails.

    collect -> retrieve -> mask -> guard -> cache --hit--> END
                                              |
                                             miss
                                              v
                                generate -> validate --valid--> END
                                    ^          |
                                    +--retry---+--gave up or model unreachable--> fallback -> END

collect   calls MCP tools for the facts (anomaly: get_anomaly + get_block_sequence;
          diff: get_deploy_diff for a saved diff, run_deploy_diff for a window)
retrieve  calls the MCP tool search_runbooks; if it fails the flow goes on without runbooks
mask      masks name-shaped values in template slots, then runs Presidio over every log
          template and log line
guard     withholds log text that looks like injected instructions, neutralizes prompt
          tags in the rest, renders the facts as text and computes the cache key
cache     returns a stored answer for the same facts (same templates with the same counts)
generate  asks a model for JSON of the Explanation schema, through the router (a cloud model
          first when a key is set, else the local one); on a retry the prompt also says why
          the previous answer was rejected
validate  Pydantic schema plus answer checks (no invented values, no prompt tags, no
          empty filler); an invalid answer is retried up to max_retries times
fallback  a rule-based answer from the same facts and runbooks, marked as such

The order is fixed on purpose: a flagged block or a saved comparison always needs the same
facts, and the same tool calls for the same input are what the evals rely on. An incident of
any log is different, there the model picks the checks (investigate.py). Every MCP call has
a time limit, the model call has its own, and every database query behind the tools has a
statement timeout.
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

from emberwatch.agent import prompts
from emberwatch.agent.model import GenerateFn, ModelUnavailable, router_generator
from emberwatch.agent.runbooks import EmbedFn
from emberwatch.agent.schemas import AgentResult, Explanation, ExplanationError, Source
from emberwatch.config import Settings, load_settings
from emberwatch.guardrails import fallback
from emberwatch.guardrails.answer_checks import check_answer
from emberwatch.guardrails.cache import Cache, PgCache, cache_key
from emberwatch.guardrails.injection import guard_context
from emberwatch.llm.providers import load_providers
from emberwatch.llm.router import Router
from emberwatch.masking.name_slots import mask_name_slots, template_words
from emberwatch.masking.presidio_masker import mask_for_model_with_count

MaskFn = Callable[[str], tuple[str, int]]

__all__ = ["ExplanationError", "EmberwatchAgent", "ModelUnavailable", "ToolCallError"]


class ToolCallError(RuntimeError):
    """An MCP tool returned an error or did not answer in time."""


class AgentState(TypedDict, total=False):
    kind: Literal["anomaly", "diff"]
    target_id: str
    run_id: str | None
    window: dict[str, Any] | None  # run_deploy_diff arguments, for an unsaved diff
    context: dict[str, Any]
    safe_context: dict[str, Any]  # masked, flagged text withheld, tags neutralized
    tools_called: list[str]
    hits: list[dict[str, Any]]
    data_text: str
    masked_entities: int
    flags: list[dict[str, Any]]
    cache_key: str | None
    prompt: str
    raw_output: dict[str, Any]
    attempts: int
    problems: list[str]
    feedback: str | None
    unavailable: str | None
    outcome: Literal["done", "miss", "retry", "fallback"]
    warnings: list[str]
    source: Source
    model: str | None  # "provider:model" that wrote the answer
    explanation: Explanation


async def call_tool(
    client: Client, name: str, args: dict[str, Any], timeout: float | None = None
) -> dict[str, Any]:
    try:
        with anyio.fail_after(timeout):
            result = await client.call_tool(name, args)
    except TimeoutError as exc:
        raise ToolCallError(f"{name}: no answer within {timeout:g} s") from exc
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
        # Name-shaped values in a line's template slots are masked first, while the line
        # still lines up token for token with its template (see masking/name_slots.py).
        templates = {e.get("template_id"): e["template"] for e in out["sequence"]["events"]}
        known = template_words(list(templates.values()))
        for ln in out["sequence"]["lines"]:
            template = templates.get(ln.get("template_id"))
            if template:
                ln["text"], n = mask_name_slots(ln["text"], template, known)
                total += n
        for e in out["sequence"]["events"]:
            e["template"] = m(e["template"])
        for ln in out["sequence"]["lines"]:
            ln["text"] = m(ln["text"])
    if "diff" in out:
        for c in out["diff"]["changes"]:
            c["template"] = m(c["template"])
    return out, total


def _validation_feedback(exc: ValidationError) -> str:
    parts = [f"{'.'.join(map(str, e['loc'])) or 'answer'}: {e['msg']}" for e in exc.errors()]
    return "; ".join(parts[:5])


def build_graph(
    client: Client,
    generate: GenerateFn,
    mask: MaskFn,
    k: int = 4,
    *,
    cache: Cache | None = None,
    llm_model: str = "",
    max_retries: int = 1,
    tool_timeout: float | None = None,
    context_tokens: int | None = None,
):
    schema = Explanation.model_json_schema()

    async def tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
        return await call_tool(client, name, args, tool_timeout)

    async def collect(state: AgentState) -> AgentState:
        called: list[str] = []
        if state["kind"] == "anomaly":
            args = {"block_id": state["target_id"]}
            if state.get("run_id"):
                args["run_id"] = state["run_id"]
            anomaly = await tool("get_anomaly", args)
            sequence = await tool("get_block_sequence", {"block_id": state["target_id"]})
            called += ["get_anomaly", "get_block_sequence"]
            context = {"anomaly": anomaly, "sequence": sequence}
            return {"context": context, "tools_called": called, "run_id": anomaly["run_id"]}
        if state.get("window"):
            diff = await tool("run_deploy_diff", state["window"])
            called.append("run_deploy_diff")
        else:
            diff = await tool("get_deploy_diff", {"diff_id": state["target_id"]})
            called.append("get_deploy_diff")
        return {"context": {"diff": diff}, "tools_called": called}

    async def retrieve(state: AgentState) -> AgentState:
        ctx = state["context"]
        if state["kind"] == "anomaly":
            query = prompts.retrieval_query_for_anomaly(ctx["sequence"])
        else:
            query = prompts.retrieval_query_for_diff(ctx["diff"])
        called = [*state["tools_called"], "search_runbooks"]
        try:
            found = await tool("search_runbooks", {"query": query, "k": k})
        except ToolCallError as exc:
            # Runbooks help but are not required: explain from the facts alone.
            return {"hits": [], "tools_called": called, "warnings": [f"no runbooks: {exc}"]}
        return {"hits": found["hits"], "tools_called": called, "warnings": []}

    def mask_node(state: AgentState) -> AgentState:
        ctx, n = mask_context(state["context"], mask)
        return {"safe_context": ctx, "masked_entities": n}

    def guard(state: AgentState) -> AgentState:
        ctx, flags = guard_context(state["safe_context"])
        if state["kind"] == "anomaly":
            text = prompts.render_anomaly(ctx["anomaly"], ctx["sequence"])
        else:
            text = prompts.render_diff(ctx["diff"])
        key = None
        if cache is not None:
            key = cache_key(state["kind"], ctx, state["hits"], llm_model, prompts.PROMPT_VERSION)
        return {
            "safe_context": ctx,
            "data_text": text,
            "flags": [f.as_dict() for f in flags],
            "cache_key": key,
            "attempts": 0,
            "problems": [],
            "feedback": None,
            "unavailable": None,
            "prompt": prompts.build_prompt(text, state["hits"]),
            "raw_output": {},
        }

    def cache_lookup(state: AgentState) -> AgentState:
        hit = cache.get(state["cache_key"]) if cache and state.get("cache_key") else None
        if hit is None:
            return {"outcome": "miss"}
        try:
            explanation = Explanation.model_validate(hit["explanation"])
        except ValidationError:
            return {"outcome": "miss"}
        return {
            "explanation": explanation, "source": "cache", "outcome": "done",
            "model": hit.get("model"),
        }  # fmt: skip

    async def generate_node(state: AgentState) -> AgentState:
        attempts = state["attempts"] + 1
        prompt = prompts.build_prompt(state["data_text"], state["hits"], state.get("feedback"))
        base: AgentState = {"attempts": attempts, "prompt": prompt}
        if context_tokens and attempts == 1:
            need = prompts.estimated_tokens(prompt)
            if need > context_tokens:
                note = (
                    f"prompt needs about {need} tokens but the context window is "
                    f"{context_tokens}; the model may not see all of it (raise LLM_NUM_CTX)"
                )
                base["warnings"] = [*state["warnings"], note]
        try:
            # The model call is blocking HTTP; run it in a worker thread.
            reply = await anyio.to_thread.run_sync(generate, prompt, schema, attempts > 1)
        except ModelUnavailable as exc:
            return base | {"unavailable": str(exc)}
        except ValueError as exc:
            feedback = f"the reply was not one JSON object ({exc})"
            return base | {"raw_output": {}, "feedback": feedback}
        if reply.tried:
            note = f"models that did not answer: {'; '.join(reply.tried)}"
            base["warnings"] = [*base.get("warnings", state["warnings"]), note]
        return base | {"raw_output": reply.data, "model": reply.name, "feedback": None}

    def validate(state: AgentState) -> AgentState:
        if state.get("unavailable"):
            problem = f"model unavailable: {state['unavailable']}"
            return {"problems": [*state["problems"], problem], "outcome": "fallback"}
        feedback = state.get("feedback")
        if feedback is None:
            try:
                explanation = Explanation.model_validate(state["raw_output"])
            except ValidationError as exc:
                feedback = _validation_feedback(exc)
            else:
                found = check_answer(explanation)
                if not found:
                    return {"explanation": explanation, "source": "model", "outcome": "done"}
                feedback = "; ".join(found)
        problems = [*state["problems"], f"attempt {state['attempts']}: {feedback}"]
        outcome = "retry" if state["attempts"] <= max_retries else "fallback"
        return {"problems": problems, "feedback": feedback, "outcome": outcome}

    def fallback_node(state: AgentState) -> AgentState:
        explanation = fallback.build(state["kind"], state["safe_context"], state["hits"])
        return {"explanation": explanation, "source": "fallback", "model": None}

    def route(state: AgentState) -> str:
        return state["outcome"]

    g = StateGraph(AgentState)
    g.add_node("collect", collect)
    g.add_node("retrieve", retrieve)
    g.add_node("mask", mask_node)
    g.add_node("guard", guard)
    g.add_node("cache", cache_lookup)
    g.add_node("generate", generate_node)
    g.add_node("validate", validate)
    g.add_node("fallback", fallback_node)
    g.add_edge(START, "collect")
    g.add_edge("collect", "retrieve")
    g.add_edge("retrieve", "mask")
    g.add_edge("mask", "guard")
    g.add_edge("guard", "cache")
    g.add_conditional_edges("cache", route, {"done": END, "miss": "generate"})
    g.add_edge("generate", "validate")
    g.add_conditional_edges(
        "validate", route, {"done": END, "retry": "generate", "fallback": "fallback"}
    )
    g.add_edge("fallback", END)
    return g.compile()


def stdio_server_params(settings: Settings | None = None) -> StdioServerParameters:
    """Start the MCP server as a subprocess with the same Python and environment.

    With settings, the subprocess gets exactly those database settings, so it reads the
    same schemas with the same role as an in-process server would. Without this, a
    library that loads .env into the process (dbt does, on import and on every run)
    could hand the subprocess a different role than the caller chose.
    """
    env = dict(os.environ)
    if settings is not None:
        for key in ("READONLY_PASSWORD", "READONLY_DATABASE_URL"):
            env.pop(key, None)
        env |= {
            "DATABASE_URL": settings.database_url,
            "RAW_SCHEMA": settings.raw_schema,
            "DBT_SCHEMA": settings.dbt_schema,
            "DETECTION_SCHEMA": settings.detection_schema,
            "DIFF_SCHEMA": settings.diff_schema,
            "AGENT_SCHEMA": settings.agent_schema,
        }
        if settings.readonly_database_url:
            env["READONLY_DATABASE_URL"] = settings.readonly_database_url
    return StdioServerParameters(
        command=sys.executable, args=["-m", "emberwatch.mcp_server.server"], env=env
    )


def _single_error(group: BaseExceptionGroup) -> BaseException | None:
    errors = list(group.exceptions)
    while len(errors) == 1 and isinstance(errors[0], BaseExceptionGroup):
        errors = list(errors[0].exceptions)
    return errors[0] if len(errors) == 1 else None


class EmberwatchAgent:
    """cache: "default" uses the PostgreSQL explanation cache when EXPLANATION_CACHE is on;
    None turns it off; any object with get(key) can stand in (tests)."""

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
        cache: Cache | None | Literal["default"] = "default",
        max_retries: int | None = None,
        tool_timeout: float | None = None,
    ) -> None:
        self.settings = settings or load_settings()
        s = self.settings
        router = Router(load_providers())
        self._generate = generate or router_generator(s, router)
        # Answers are cached per kind of model. When cloud models are set up but only the
        # local one answered, its answer is not kept, so the next call can get a better one.
        self._tier = "cloud" if router.has_cloud else s.llm_model
        self._mask = mask
        self._k = k
        if cache == "default":
            cache = (
                PgCache(s.reader_url, s.agent_schema, min(s.db_statement_timeout_ms, 5000))
                if s.explanation_cache
                else None
            )
        self._cache = cache
        self._max_retries = s.llm_max_retries if max_retries is None else max_retries
        self._tool_timeout = s.tool_timeout_s if tool_timeout is None else tool_timeout
        if server is not None:
            self._server = server
        elif stdio:
            self._server = stdio_server_params(s)
        else:
            from emberwatch.mcp_server.server import build_server

            self._server = build_server(s, embed=embed)
            # In-process, the server logs every tool error with a full traceback, although
            # the same error is raised to the caller as ToolCallError. Keep only that.
            logging.getLogger("mcp.server").setLevel(logging.CRITICAL)

    async def _run(self, state: AgentState) -> AgentResult:
        started = time.perf_counter()
        try:
            async with Client(self._server) as client:
                graph = build_graph(
                    client,
                    self._generate,
                    self._mask,
                    self._k,
                    cache=self._cache,
                    llm_model=self._tier,
                    max_retries=self._max_retries,
                    tool_timeout=self._tool_timeout,
                    context_tokens=self.settings.llm_num_ctx,
                )
                out: AgentState = await graph.ainvoke(state)
        except BaseExceptionGroup as group:
            # The MCP client runs in a task group, which wraps any error in a group.
            # Re-raise the one real error so callers can catch ToolCallError and friends.
            leaf = _single_error(group)
            if leaf is None:
                raise
            raise leaf from None
        run_id = out.get("run_id")
        source: Source = out["source"]
        model = out.get("model")
        in_tier = model is not None and (self._tier != "cloud" or not model.startswith("ollama:"))
        hits = out["hits"]
        runbook_ids = list(dict.fromkeys(h["runbook_id"] for h in hits))
        return AgentResult(
            kind=state["kind"],
            target_id=state["target_id"],
            explanation=out["explanation"],
            runbook_ids=runbook_ids,
            tools_called=out["tools_called"],
            masked_entities=out["masked_entities"],
            prompt_chars=len(out["prompt"]),
            latency_ms=(time.perf_counter() - started) * 1000,
            raw_output=out.get("raw_output") or {},
            run_id=uuid.UUID(run_id) if run_id else None,
            context=out["context"],
            source=source,
            model=model,
            attempts=out["attempts"],
            injection_flags=out["flags"],
            problems=out["problems"],
            warnings=out["warnings"],
            cache_key=out.get("cache_key"),
            cacheable=(
                source == "model" and in_tier and not out["flags"] and bool(out.get("cache_key"))
            ),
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
