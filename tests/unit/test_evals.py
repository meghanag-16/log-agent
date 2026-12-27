"""The scores: the measured quality of the incident rules, and the parts of the report scoring
that need no model."""

import json
from pathlib import Path

import pytest

from emberwatch.agent.model import ModelUnavailable
from emberwatch.evals import cli, incidents, reports
from emberwatch.sources import dataset_name

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def _project(monkeypatch):
    monkeypatch.chdir(ROOT)


def test_the_rules_reach_the_published_score_and_the_check_fails_below_the_limit(
    capsys, monkeypatch
):
    m = incidents.score()
    published = json.loads(Path("evals/results.json").read_text(encoding="utf-8"))["BGL"]
    ours = next(r for r in published["methods"] if "rules" in r["method"].lower())
    assert [round(x, 3) for x in (m.precision, m.recall, m.f1)] == [
        ours["precision"], ours["recall"], ours["f1"],
    ]  # fmt: skip
    monkeypatch.setattr(incidents, "score", lambda: m)
    assert cli.main(["incidents"]) == 0
    assert cli.main(["incidents", "--min-f1", "0.9"]) == 1
    assert "BELOW 0.9" in capsys.readouterr().out


def test_every_case_names_an_incident_that_is_still_found():
    cases = reports.load_cases()
    assert len({c.name for c in cases}) == len(cases)
    for case in cases:
        if dataset_name(case.log) is None:  # the stored log needs the database
            assert reports.incident_number(case.open(None), case.start) >= 1, case.name


def test_a_time_without_an_incident_is_an_error():
    case = next(c for c in reports.load_cases() if c.log == "demo/BGL_sample.log.gz")
    with pytest.raises(LookupError, match="no incident at 1999"):
        reports.incident_number(case.open(None), "1999-01-01 00:00")


def test_the_judge_never_writes_a_report(monkeypatch):
    for key in ("GROQ_API_KEY", "GROQ_MODELS", "OPENROUTER_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("LLM_JUDGE_ORDER", "gemini")
    monkeypatch.setenv("LLM_FIX_ORDER", "groq,gemini:gemini-3-flash,ollama")
    assert reports.keep_judge_out() == "gemini"
    import os

    assert os.environ["LLM_FIX_ORDER"] == "groq,ollama"  # no key for groq: ollama has to write
    monkeypatch.setenv("GROQ_API_KEY", "x")
    assert reports.keep_judge_out() == "gemini" and os.environ["LLM_FIX_ORDER"] == "groq"
    monkeypatch.setenv("LLM_FIX_ORDER", "gemini")
    with pytest.raises(ValueError, match="same providers"):
        reports.keep_judge_out()


def test_a_used_up_minute_is_waited_for(monkeypatch):
    waits, answers = [], [ModelUnavailable("limit"), ModelUnavailable("limit"), "report"]
    monkeypatch.setattr(reports.time, "sleep", waits.append)

    def generate(prompt, schema, retry):
        item = answers.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    assert reports.patient(generate)("p", {}, False) == "report"
    assert waits == [reports.LIMIT_WAIT] * 2
    answers[:] = [ModelUnavailable("limit")] * 3
    with pytest.raises(ModelUnavailable):
        reports.patient(generate)("p", {}, False)


def test_what_stopped_before_the_incident_reaches_the_model():
    """The machine writes dozens of lines about a stopped container; the two that say what
    stopped, and the masked "Lustre mount FAILED", were once missing from the evidence."""
    from emberwatch.agent.evidence import MAX_CHARS, Cleaner, render
    from emberwatch.masking.presidio_masker import mask_for_model_with_count
    from emberwatch.mcp_server import log_checks

    seen = {}
    for name in ("shop: database stopped", "BGL: file system not mounted"):
        case = next(c for c in reports.load_cases() if c.name == name)
        source = case.open(None)
        found = log_checks.lines_before(source, reports.incident_number(source, case.start))
        seen[name] = render("lines_before", Cleaner(mask_for_model_with_count).clean(found, "E1"))
    text = seen["shop: database stopped"]
    assert "postgres: database system is shut down" in text
    assert "line 2887" in text and "earlier lines left out" in text  # the newest is kept
    assert len(text) < MAX_CHARS + 300
    assert "Lustre mount FAILED" in seen["BGL: file system not mounted"]
