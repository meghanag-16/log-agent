"""The agent that investigates an incident of any log, or answers a question about it.

    start -> plan -> check -> plan ... -> runbooks -> answer -> validate -> END
                                                        ^          |
                                                        +--retry---+--gave up--> fallback -> END

start     the facts every investigation needs: the incident (or an overview of the log, for a
          question) and what the memory of past problems knows about it
plan      a cloud model picks the next checks from a list of read-only ones (prompts.CHECKS),
          and may look at the results before it picks more: at most MAX_CHECKS in all. When no
          cloud model answers, or its choice cannot be used, the checks come from a fixed
          order. A 1-3B local model picks checks unreliably and slowly, so it is not asked.
check     runs them through the MCP tools; a check that fails is part of the evidence too
runbooks  looks for matching advice, unless the model did so already
answer    a model writes the report from the masked evidence (router: cloud first, then local)
validate  the shape of the answer, the checks of guardrails.answer_checks, and that every
          evidence id in it exists; a rejected answer is tried once more
fallback  a report made by rules from the same evidence, marked as such

All log text is masked and checked for injected instructions before either prompt sees it.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal, TypedDict

import anyio
from langgraph.graph import END, START, StateGraph
from mcp import Client
from mcp.server.mcpserver import MCPServer
from pydantic import ValidationError

from emberwatch import tracing
from emberwatch.agent import prompts
from emberwatch.agent.evidence import Cleaner, Evidence, MaskFn, render
from emberwatch.agent.graph import ToolCallError, _single_error, _validation_feedback, call_tool
from emberwatch.agent.model import GenerateFn, ModelUnavailable, router_generator
from emberwatch.agent.runbooks import next_steps
from emberwatch.agent.schemas import Answer, IncidentReport
from emberwatch.config import Settings, load_settings
from emberwatch.guardrails.answer_checks import check_answer
from emberwatch.guardrails.fallback import NO_CAUSE, runbook_steps
from emberwatch.llm.providers import load_providers
from emberwatch.llm.router import NoModelAvailable, Routed, Router
from emberwatch.masking.presidio_masker import mask_for_model_with_count
from emberwatch.memory import IncidentMemory
from emberwatch.sources import SourceCache

MAX_CHECKS = 5  # chosen checks; the start facts and the runbook search come on top
RUNBOOK_SECTIONS = 3

# prompt -> the model's {"checks": [...]}; raises NoModelAvailable.
PlanFn = Callable[[str], dict[str, Any]]
Choice = tuple[str, dict[str, Any], str]  # check, arguments, why


@dataclass
class Investigation:
    log: str
    incident: int | None
    question: str | None
    report: IncidentReport | Answer
    source: Literal["model", "fallback"]
    model: str | None  # "provider:model" that wrote the report
    evidence: list[Evidence]
    runbook_ids: list[str]
    attempts: int
    masked_values: int
    injection_flags: list[dict[str, Any]]
    problems: list[str]  # why answers were rejected
    warnings: list[str]  # steps that ran with less than they should have
    seconds: float
    problem_id: str | None = None  # of the main pattern, for `emberwatch fixed`

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__ | {
            "report": self.report.model_dump(),
            "evidence": [e.as_dict() for e in self.evidence],
        }


class State(TypedDict, total=False):
    log: str
    incident: int | None
    question: str | None  # as typed, for the checks that search the log
    asked: str | None  # masked, for the prompts
    evidence: list[Evidence]
    todo: list[Choice]
    chosen_by: str
    rounds_done: bool
    warnings: list[str]
    attempts: int
    feedback: str | None
    problems: list[str]
    report: IncidentReport | Answer
    model: str | None
    outcome: Literal["done", "retry", "fallback"]


def router_planner(router: Router) -> PlanFn:
    def plan(prompt: str) -> dict[str, Any]:
        def valid(data: dict[str, Any]) -> dict[str, Any]:
            if not isinstance(data.get("checks"), list):
                raise ValueError('no "checks" list')
            return data

        return router.run("plan", "You answer with one JSON object.", prompt, valid).data

    return plan


class Investigator:
    """generate, plan and server can be replaced in tests. With logs, the investigation works
    on the logs opened there and the incident goes into the memory of past problems;
    with only a server, as when the MCP server itself starts one, nothing is stored."""

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        logs: SourceCache | None = None,
        server: MCPServer | None = None,
        generate: GenerateFn | None = None,
        plan: PlanFn | None = None,
        mask: MaskFn = mask_for_model_with_count,
        memory: IncidentMemory | None = None,
    ) -> None:
        self.settings = s = settings or load_settings()
        router = Router(load_providers())
        self._generate = generate or router_generator(s, router)
        self._plan = plan or (router_planner(router) if router.has_cloud else None)
        self._mask = mask
        self._logs = logs
        self._memory = memory
        if server is None:
            from emberwatch.mcp_server.server import build_server

            server = build_server(s, logs=logs)
            # A failed check is reported in the evidence; the server's traceback of the same
            # error would only fill the terminal.
            logging.getLogger("mcp.server").setLevel(logging.CRITICAL)
        self._server = server

    def investigate(self, log: str, incident: int = 1) -> Investigation:
        return anyio.run(self.investigate_async, log, incident)

    def ask(self, log: str, question: str) -> Investigation:
        return anyio.run(self.ask_async, log, question)

    async def investigate_async(self, log: str, incident: int = 1) -> Investigation:
        result = await self._run({"log": log, "incident": incident, "question": None})
        if self._logs is not None:
            try:
                self._remember(result)
            except OSError as exc:  # the answer is worth more than the note about it
                result.warnings.append(f"not kept in the memory of past problems: {exc}")
        return result

    async def ask_async(self, log: str, question: str) -> Investigation:
        if not question.strip():
            raise ValueError("the question is empty")
        return await self._run({"log": log, "incident": None, "question": question.strip()})

    def _remember(self, result: Investigation) -> None:
        source = self._logs.get(result.log)
        patterns = [source.patterns[t] for t in source.incident(result.incident).patterns]
        if patterns:
            result.problem_id = patterns[0].fingerprint
            memory = self._memory or IncidentMemory()
            memory.record(patterns, source.name)
            if result.source == "model":
                cause = result.report.likely_cause
                memory.set_cause(result.problem_id, cause, result.model, source.name)

    async def _run(self, state: State) -> Investigation:
        cleaner = Cleaner(self._mask)
        asked = cleaner.mask(state["question"]) if state["question"] else None
        log = tracing.masked(state["log"]) if tracing.enabled() else ""
        about = {"log": log, "incident": state["incident"], "question": asked}
        with tracing.step("ask" if asked else "investigate", "agent", input=about) as step:
            result = await self._run_steps(state, cleaner, asked)
            step.update(
                output=result.report.model_dump(),
                metadata={"model": result.model, "problems": result.problems},
            )
        return result

    async def _run_steps(self, state: State, cleaner: Cleaner, asked: str | None) -> Investigation:
        started = time.perf_counter()
        try:
            async with Client(self._server) as client:
                out = await self._graph(client, cleaner).ainvoke(
                    state | {"asked": asked, "evidence": [], "warnings": [], "problems": [],
                             "attempts": 0, "feedback": None, "rounds_done": False}
                )  # fmt: skip
        except BaseExceptionGroup as group:
            leaf = _single_error(group)
            if leaf is None:
                raise
            raise leaf from None
        return Investigation(
            log=state["log"],
            incident=state["incident"],
            question=state["question"],
            report=out["report"],
            source="model" if out["model"] else "fallback",
            model=out["model"],
            evidence=out["evidence"],
            runbook_ids=list(dict.fromkeys(h["runbook_id"] for h in _hits(out["evidence"]))),
            attempts=out["attempts"],
            masked_values=cleaner.masked,
            injection_flags=[f.as_dict() for f in cleaner.flags],
            problems=out["problems"],
            warnings=out["warnings"],
            seconds=round(time.perf_counter() - started, 2),
        )

    def _graph(self, client: Client, cleaner: Cleaner):
        timeout = self.settings.tool_timeout_s

        async def run_check(
            state: State, found: list[Evidence], choice: Choice, by: str, limit: float | None
        ) -> Evidence:
            with tracing.step(choice[0], "tool") as step:
                e = await checked(state, found, choice, by, limit)
                step.update(input=e.args, output=e.text, metadata={"id": e.id, "chosen by": by})
                return e

        async def checked(
            state: State, found: list[Evidence], choice: Choice, by: str, limit: float | None
        ) -> Evidence:
            check, args, why = choice
            number = f"E{len(found) + 1}"
            shown = {k: state["asked"] if v == state["question"] else v for k, v in args.items()}
            extra = {"k": RUNBOOK_SECTIONS} if check == "search_runbooks" else {}
            try:
                result = await call_tool(client, check, {"log": state["log"]} | args | extra, limit)
            except ToolCallError as exc:
                reason = str(exc).rpartition(f"Error executing tool {check}: ")[2]
                text = f"this check failed: {cleaner.log_text(reason, number)}"
                return Evidence(number, check, shown, why, by, False, text)
            if check == "search_runbooks":  # part of this project, not log text
                result["hits"] = with_next_steps(result["hits"])
            else:
                result = await anyio.to_thread.run_sync(cleaner.clean, result, f"{number} {check}")
            return Evidence(number, check, shown, why, by, True, render(check, result), result)

        async def start(state: State) -> State:
            found: list[Evidence] = []
            if state["question"]:
                first: list[Choice] = [("log_overview", {}, "what is in the log")]
            else:
                about = {"incident": state["incident"]}
                first = [
                    ("get_incident", about, "what happened, and why it was flagged"),
                    ("past_incidents", about, "whether this problem is known from other logs"),
                ]
            for choice in first:
                # Opening a large log takes longer than any check on it, so no limit here.
                e = await run_check(state, found, choice, "start", None)
                if not e.ok and not found:  # no such log or incident: nothing to investigate
                    raise ToolCallError(e.text)
                found.append(e)
            return {"evidence": found}

        async def plan(state: State) -> State:
            found = state["evidence"]
            left = MAX_CHECKS - sum(e.chosen_by != "start" for e in found)
            by_rule = any(e.chosen_by == "fixed order" for e in found)
            if left <= 0:
                return {"todo": [], "rounds_done": True}
            if self._plan is not None and not by_rule:
                prompt = prompts.build_plan_prompt(_text(found), state["asked"], left)
                try:
                    answer = await anyio.to_thread.run_sync(self._plan, prompt)
                except NoModelAvailable as exc:
                    note = f"no model chose the checks, so they follow the fixed order ({exc})"
                else:
                    todo = usable_choices(answer, state, found)[: min(left, prompts.MAX_ROUND)]
                    if todo or any(e.chosen_by == "model" for e in found):
                        return {"todo": todo, "chosen_by": "model", "rounds_done": not todo}
                    note = "the model chose no usable check, so they follow the fixed order"
                state = state | {"warnings": [*state["warnings"], note]}
            todo = fixed_order(state, found)[:1]
            return {
                "todo": todo, "chosen_by": "fixed order", "rounds_done": not todo,
                "warnings": state["warnings"],
            }  # fmt: skip

        async def check(state: State) -> State:
            found = list(state["evidence"])
            for choice in state["todo"]:
                found.append(await run_check(state, found, choice, state["chosen_by"], timeout))
            return {"evidence": found}

        async def runbooks(state: State) -> State:
            found = list(state["evidence"])
            if not any(e.check == "search_runbooks" and e.ok for e in found):
                choice = ("search_runbooks", {"query": _about(state, found)}, "matching advice")
                found.append(await run_check(state, found, choice, "fixed order", timeout))
            notes = [
                e.result["note"] if e.ok else f"no runbooks: {e.text}"
                for e in found
                if e.check == "search_runbooks" and (not e.ok or e.result.get("note"))
            ]
            return {"evidence": found, "warnings": [*state["warnings"], *notes]}

        async def answer(state: State) -> State:
            model = Answer if state["question"] else IncidentReport
            ids = [e.id for e in state["evidence"] if e.ok]
            schema = model.model_json_schema()
            schema["properties"]["evidence"]["items"]["enum"] = ids
            prompt = prompts.build_report_prompt(
                _text(state["evidence"]), state["asked"], state["feedback"]
            )
            attempts = state["attempts"] + 1
            problems = state["problems"]
            try:
                reply = await anyio.to_thread.run_sync(self._generate, prompt, schema, attempts > 1)
                report = model.model_validate(reply.data)
                wrong = [*check_answer(report), *check_evidence(report, ids)]
            except ModelUnavailable as exc:
                return {
                    "attempts": attempts, "outcome": "fallback",
                    "problems": [*problems, f"no model available: {exc}"],
                }  # fmt: skip
            except ValidationError as exc:
                wrong = [_validation_feedback(exc)]
            except ValueError as exc:
                wrong = [f"the reply was not one JSON object ({exc})"]
            if not wrong:
                return {
                    "attempts": attempts, "outcome": "done", "report": report,
                    "model": reply.name, "warnings": [*state["warnings"], *_tried(reply)],
                }  # fmt: skip
            feedback = "; ".join(wrong)
            retry = attempts <= self.settings.llm_max_retries
            return {
                "attempts": attempts, "feedback": feedback,
                "problems": [*problems, f"attempt {attempts}: {feedback}"],
                "outcome": "retry" if retry else "fallback",
            }  # fmt: skip

        def fallback(state: State) -> State:
            build = fallback_answer if state["question"] else fallback_report
            return {"report": build(state["evidence"]), "model": None}

        g = StateGraph(State)
        g.add_node("start", start)
        g.add_node("plan", plan)
        g.add_node("check", check)
        g.add_node("runbooks", runbooks)
        g.add_node("answer", answer)
        g.add_node("fallback", fallback)
        g.add_edge(START, "start")
        g.add_edge("start", "plan")
        g.add_conditional_edges(
            "plan", lambda s: s["rounds_done"], {True: "runbooks", False: "check"}
        )
        g.add_edge("check", "plan")
        g.add_edge("runbooks", "answer")
        g.add_conditional_edges(
            "answer",
            lambda s: s["outcome"],
            {"done": END, "retry": "answer", "fallback": "fallback"},
        )
        g.add_edge("fallback", END)
        return g.compile()


def _tried(reply: Routed) -> list[str]:
    """Models that should have answered first; a wrong key must not go unnoticed."""
    return [f"models that did not answer: {'; '.join(reply.tried)}"] if reply.tried else []


def _text(found: list[Evidence]) -> str:
    return "\n\n".join(e.for_prompt() for e in found)


def _hits(found: list[Evidence]) -> list[dict[str, Any]]:
    return [h for e in found if e.check == "search_runbooks" for h in e.result.get("hits", [])]


def with_next_steps(hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The hits, with the "Next steps" section of the best runbook if it was not among them."""
    if not hits or any(
        h["runbook_id"] == hits[0]["runbook_id"] and "next" in h["section"].lower() for h in hits
    ):
        return hits
    steps = next_steps(hits[0]["runbook_id"])
    if steps is None:
        return hits
    return [
        hits[0],
        {"runbook_id": steps.runbook_id, "title": steps.title, "section": steps.section,
         "text": steps.body},
        *hits[1:],
    ]  # fmt: skip


def _result(found: list[Evidence], check: str) -> dict[str, Any]:
    return next((e.result for e in found if e.check == check and e.ok), {})


def _about(state: State, found: list[Evidence]) -> str:
    """What to look up in the runbooks: the question and the patterns it is
    about, or the patterns of the incident."""
    if state["question"]:
        patterns = _result(found, "find_patterns").get("patterns", [])
        return "\n".join([state["asked"], *(p["template"] for p in patterns[:2])])
    patterns = _result(found, "get_incident").get("error_patterns", [])
    return "\n".join(p["template"] for p in patterns[:5]) or "unusual log volume without errors"


def usable_choices(answer: dict[str, Any], state: State, found: list[Evidence]) -> list[Choice]:
    """The checks a model asked for that exist, with only the arguments they take, and that
    were not run before. A wrong value in an argument is left to the check, whose error
    message then tells the model."""
    done = [(e.check, e.args) for e in found]
    out: list[Choice] = []
    for item in answer["checks"]:
        if not isinstance(item, dict) or item.get("check") not in prompts.CHECKS:
            continue
        name = item["check"]
        given = item.get("args") if isinstance(item.get("args"), dict) else {}
        args = {k: given[k] for k in prompts.CHECK_ARGS[name] if given.get(k) is not None}
        if "incident" in prompts.CHECK_ARGS[name] and state["incident"] and "at" not in args:
            args.setdefault("incident", state["incident"])
        if (name, args) not in done:
            done.append((name, args))
            out.append((name, args, str(item.get("why") or "")[:200]))
    return out


def fixed_order(state: State, found: list[Evidence]) -> list[Choice]:
    """The checks still to run when no model chooses them, the next one first."""
    if state["question"]:
        order: list[Choice] = [
            ("find_patterns", {"text": state["question"]}, "patterns the question is about")
        ]
        patterns = _result(found, "find_patterns").get("patterns", [])
    else:
        at = {"incident": state["incident"]}
        order = [
            ("compare_before_after", at, "what changed when it started"),
            ("lines_before", at, "what happened just before it"),
        ]
        patterns = _result(found, "get_incident").get("error_patterns", [])
    if patterns:
        top = {"pattern_id": patterns[0]["pattern_id"]}
        where = {"incident": state["incident"]} if state["incident"] else {}
        order += [
            ("show_lines", top | where, "examples of the main pattern"),
            ("pattern_history", top, "whether the main pattern is usual in this log"),
        ]
    done = {e.check for e in found}
    return [c for c in order if c[0] not in done]


def check_evidence(report: IncidentReport | Answer, ids: list[str]) -> list[str]:
    """Every id has to exist, whatever brackets a model puts around it."""
    given = [i for text in report.evidence for i in re.findall(r"E\d+", text.upper())]
    unknown = sorted(set(given) - set(ids))
    if unknown or not given:
        return [f"evidence must be ids from this list: {', '.join(ids)}"]
    report.evidence = list(dict.fromkeys(given))
    return []


def fallback_report(found: list[Evidence]) -> IncidentReport:
    """The facts of the incident and where it seems to have started, marked as unconfirmed:
    rules see what came first, not why."""
    i = _result(found, "get_incident")
    summary = (
        f"Incident of {i['severity']} severity with {i['n_errors']:,} error lines"
        + (f", {i['start']} to {i['end']}" if i.get("start") else "")
        + f": {'; '.join(i['reasons'])}."
    )
    if i.get("template"):
        summary += f" Main pattern: {i['template'][:300]}"
    known = _result(found, "past_incidents").get("known", [])
    cause, used = _where_it_started(i), ["E1"]
    if earlier := next(
        (
            k["unconfirmed_cause_suggested_before"]
            for k in known
            if k.get("unconfirmed_cause_suggested_before")
        ),
        "",
    ):
        cause += (
            f" A model suggested this for the same pattern in another log, unconfirmed: {earlier}"
        )
        used.append("E2")
    if fix := next((k["fixed_by"] for k in known if k.get("fixed_by")), ""):
        cause += f" Fixed before by: {fix}"
        used.append("E2")
    steps, books = _steps(found)
    return IncidentReport(
        summary=summary[:1200], likely_cause=cause[:1200], confidence="low",
        evidence=list(dict.fromkeys([*used, *books])), next_steps=steps,
    )  # fmt: skip


def _where_it_started(incident: dict[str, Any]) -> str:
    """A fault spreads from the part that broke to the ones that use it, so the error that is
    new and came first is the best place to look."""
    errors = incident.get("error_patterns", [])
    new = sorted((p for p in errors if p.get("first_seen")), key=lambda p: p["first_seen"])
    if not new and not errors:
        return NO_CAUSE
    first = (new or errors)[0]
    where = f" ({first['component']})" if first.get("component") else ""
    text = "Unconfirmed, by rules and not by a model: "
    if new:
        text += f"the first new error came at {first['first_seen']}"
    else:
        text += "no error is new here; the main one comes"
    text += f" from the {first['layer']} layer{where}: {first['template'][:300]}."
    others = [n for n in incident.get("errors_by_layer", {}) if n != first["layer"]]
    if others:
        text += f" Errors also show in: {', '.join(others)}."
    return text


def fallback_answer(found: list[Evidence]) -> Answer:
    patterns = _result(found, "find_patterns").get("patterns", [])
    text = "No model answered, so these are the closest facts in the log. "
    if patterns:
        text += " ".join(
            f"Pattern '{p['template'][:200]}': {p['n_lines']:,} lines"
            + (f", {p['first_ts']} to {p['last_ts']}." if p.get("first_ts") else ".")
            for p in patterns[:3]
        )
    else:
        text += "No message pattern shares a word with the question."
    ids = [e.id for e in found if e.ok and e.check in ("log_overview", "find_patterns")]
    return Answer(answer=text[:2000], evidence=ids)


def _steps(found: list[Evidence]) -> tuple[list[str], list[str]]:
    """The next steps of the best runbook, and the evidence id they come from."""
    hits = _hits(found)
    steps = runbook_steps(hits)
    if not steps:
        return ["Read the lines before the first error of the incident, listed above."], []
    return steps, [e.id for e in found if e.check == "search_runbooks" and e.ok]
