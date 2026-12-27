"""How good the written reports are: DeepEval, with a model of another provider as the judge.

evals/report_cases.json names incidents whose cause is known: faults that were started on
purpose in the demo shop, and BGL incidents with the alerts its operators marked. The agent
investigates each one, then the judge gives two scores between 0 and 1:

cause      does the report name the known cause, without a wrong one next to it?
grounded   is every claim backed by the evidence the agent had?

A model tends to like its own text, so the provider of the judge never writes a report here.
With CONFIDENT_API_KEY the run also appears in Confident AI, the dashboard of DeepEval. What is
sent there is what the models saw: masked evidence and the report.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from emberwatch.agent.investigate import Investigation, Investigator
from emberwatch.agent.model import GenerateFn, ModelUnavailable, router_generator
from emberwatch.config import Settings
from emberwatch.db import NotBuilt
from emberwatch.llm.providers import load_providers
from emberwatch.llm.router import NoModelAvailable, Routed, Router
from emberwatch.memory import IncidentMemory
from emberwatch.sources import FileSource, LogSource, SourceCache, StoredSource, dataset_name
from emberwatch.state import project_path, write_json

CASES = project_path("evals/report_cases.json")
RESULTS = project_path("evals/report_scores.json")
THRESHOLD = 0.7
LIMIT_WAIT = 65  # seconds; the free limits of the providers are per minute

CAUSE_STEPS = [
    "The expected output states the known cause of an incident. Find each of its facts in the "
    "actual output. Other words for the same fact count as the same.",
    "A report that names another cause as the likely one is wrong, even if it mentions the known "
    "cause as one of several. The known cause in more technical words, or only a part of it, is "
    "not another cause: lower the score for the facts that are missing.",
    "A report that says the cause is uncertain but lists the right facts is half right.",
    "Ignore style, length and extra true details.",
]
GROUNDED_STEPS = [
    "Split the summary and the likely cause of the actual output into single claims.",
    "Look for each claim in the context, which is everything the author could see. Names in angle "
    "brackets such as <IP> are masked values.",
    "Lower the score for every claim that the context contradicts or does not mention. A "
    "conclusion that is marked as likely, possible or uncertain needs facts that point to it, "
    "not a proof.",
    "Do not judge whether the cause is the true one.",
]


@dataclass
class Case:
    name: str
    log: str  # path of a file, or BGL for the stored log
    start: str  # of the incident, as its number can change with the rules
    cause: str

    def open(self, settings: Settings) -> LogSource:
        stored = dataset_name(self.log)
        return StoredSource(settings, stored) if stored else FileSource(project_path(self.log))


def load_cases(path: Path = CASES) -> list[Case]:
    return [Case(**c) for c in json.loads(path.read_text(encoding="utf-8"))]


def incident_number(source: LogSource, start: str) -> int:
    """The incident that contains this time."""
    at = datetime.fromisoformat(start)
    for i in source.incidents:
        if i.start and i.start <= at < i.end:
            return i.number
    raise LookupError(f"{source.name} has no incident at {start}; the rules no longer find it")


def report_text(result: Investigation) -> str:
    r = result.report
    return f"Summary: {r.summary}\nLikely cause ({r.confidence} confidence): {r.likely_cause}"


def judge_model(router: Router) -> Any:
    """The router as a DeepEval model, so that limits and fallbacks are the same as elsewhere."""
    from deepeval.models import DeepEvalBaseLLM

    class Judge(DeepEvalBaseLLM):
        used: set[str] = set()  # noqa: RUF012

        def load_model(self) -> Any:
            return self

        def get_model_name(self) -> str:
            return ", ".join(sorted(self.used)) or "judge"

        def generate(self, prompt: str) -> str:
            for last_try in (False, False, True):
                try:
                    reply = router.run("judge", "You are a strict and fair reviewer.", prompt, dict)
                except NoModelAvailable:
                    if last_try:
                        raise
                    time.sleep(LIMIT_WAIT)
                    continue
                self.used.add(reply.name)
                return json.dumps(reply.data)
            raise AssertionError("unreachable")

        async def a_generate(self, prompt: str) -> str:
            return self.generate(prompt)

    return Judge()


def keep_judge_out() -> str:
    """Take the providers of the judge out of the ones that write reports; returns them. The
    small local model writes only when no cloud model is left: otherwise a used-up minute
    would mix its reports into the scores of the cloud models."""
    judges = os.getenv("LLM_JUDGE_ORDER", "gemini").split(",")
    groups = {j.strip().split(":")[0] for j in judges}
    writers = os.getenv("LLM_FIX_ORDER", "groq,gemini,openrouter,ollama").split(",")
    left = [w.strip() for w in writers if w.strip().split(":")[0] not in groups]
    cloud = [w for w in left if w.strip().split(":")[0] != "ollama"]
    if any(p.group in {w.strip().split(":")[0] for w in cloud} for p in load_providers().values()):
        left = cloud
    if not left:
        raise ValueError("LLM_FIX_ORDER and LLM_JUDGE_ORDER name the same providers only")
    os.environ["LLM_FIX_ORDER"] = ",".join(left)
    return ", ".join(sorted(groups))


def patient(generate: GenerateFn) -> GenerateFn:
    """Waits for the next minute, twice at most, when every model has used up its limit."""

    def answer(prompt: str, schema: dict[str, Any], retry: bool) -> Routed:
        for _ in range(2):
            try:
                return generate(prompt, schema, retry)
            except ModelUnavailable:
                time.sleep(LIMIT_WAIT)
        return generate(prompt, schema, retry)

    return answer


def write_reports(
    settings: Settings, cases: list[Case], memory: Path, say: Callable[[str], None]
) -> list[tuple[Case, Investigation]]:
    """An empty memory, so that no answer rests on an earlier run of the same case."""
    generate = patient(router_generator(settings))
    done = []
    for case in cases:
        try:
            source = case.open(settings)
        except (NotBuilt, OSError) as exc:
            say(f"SKIPPED {case.name}: {exc}")
            continue
        logs = SourceCache(settings, Path)
        logs.add(source)
        agent = Investigator(settings, logs=logs, generate=generate,
                             memory=IncidentMemory(memory / f"{len(done)}.json"))  # fmt: skip
        result = agent.investigate(source.name, incident_number(source, case.start))
        if result.model is None:
            say(f"SKIPPED {case.name}: no model wrote a report ({'; '.join(result.problems)})")
            continue
        say(f"{case.name}: written by {result.model} in {result.seconds:.0f} s")
        done.append((case, result))
    return done


def judge(done: list[tuple[Case, Investigation]], router: Router) -> list[dict[str, Any]]:
    # Read by DeepEval when it is imported.
    os.environ.setdefault("DEEPEVAL_TELEMETRY_OPT_OUT", "YES")
    os.environ.setdefault("DEEPEVAL_NO_INSPECT_PROMPT", "1")
    from deepeval import evaluate
    from deepeval.evaluate.configs import AsyncConfig, CacheConfig, DisplayConfig, ErrorConfig
    from deepeval.metrics import GEval
    from deepeval.test_case import LLMTestCase, SingleTurnParams

    model = judge_model(router)
    common = {"model": model, "threshold": THRESHOLD, "async_mode": False}
    p = SingleTurnParams
    metrics = [
        GEval(name="cause", evaluation_steps=CAUSE_STEPS,
              evaluation_params=[p.ACTUAL_OUTPUT, p.EXPECTED_OUTPUT], **common),
        GEval(name="grounded", evaluation_steps=GROUNDED_STEPS,
              evaluation_params=[p.ACTUAL_OUTPUT, p.CONTEXT], **common),
    ]  # fmt: skip
    tests = [
        LLMTestCase(
            name=case.name, input=f"Explain the incident at {case.start}.",
            actual_output=report_text(result), expected_output=case.cause,
            context=[f"{e.id} {e.check}\n{e.text}" for e in result.evidence],
        )
        for case, result in done
    ]  # fmt: skip
    out = evaluate(
        tests, metrics,
        hyperparameters={"written by": ", ".join(sorted({r.model for _, r in done}))},
        async_config=AsyncConfig(run_async=False),
        cache_config=CacheConfig(write_cache=False),
        display_config=DisplayConfig(show_indicator=False, print_results=False,
                                     inspect_after_run=False),
        error_config=ErrorConfig(ignore_errors=True),
    )  # fmt: skip
    found = {t.name: t for t in out.test_results}
    rows = []
    for case, result in done:
        scores = {
            m.name.split(" [")[0]: {"score": m.score, "reason": m.reason or m.error}
            for m in found[case.name].metrics_data
        }
        rows.append({"case": case.name, "written_by": result.model, **scores,
                     "report": report_text(result)})  # fmt: skip
    return rows


def run(settings: Settings, cases: list[Case], memory: Path, say: Callable[[str], None]) -> dict:
    judges = keep_judge_out()
    router = Router(load_providers())
    if not any(p.group in judges.split(", ") for p in router.providers.values()):
        raise ValueError(f"no key for the judge ({judges}); see `emberwatch setup`")
    done = write_reports(settings, cases, memory, say)
    if not done:
        raise RuntimeError("no report was written, so there is nothing to score")
    say(f"{judges} scores {len(done)} report(s)...")
    rows = judge(done, router)
    mean = {}
    for name in ("cause", "grounded"):
        scores = [r[name]["score"] for r in rows if r[name]["score"] is not None]
        mean[name] = round(sum(scores) / len(scores), 3) if scores else None
    out = {
        "day": f"{datetime.now():%Y-%m-%d}", "judge": judges, "cases": len(rows),
        "skipped": len(cases) - len(rows), "mean": mean, "reports": rows,
    }  # fmt: skip
    write_json(RESULTS, out)
    return out
