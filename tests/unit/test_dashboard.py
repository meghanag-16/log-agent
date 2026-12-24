"""The dashboard's one page renders on canned API answers, on an empty database and on an
API that is down; its buttons call the right endpoints; only the five palette colours
are used."""

import re
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from log_agent.dashboard import client, launcher, theme

DASHBOARD = Path(theme.__file__).parent

RUN = {
    "run_id": "11111111-1111-1111-1111-111111111111", "created_at": "2026-12-18 10:00:00",
    "model": "random_forest", "split": "time", "params": {"n_estimators": 200}, "threshold": 0.5,
    "n_train": 80, "n_test": 20, "n_test_anomalies": 4, "precision": 1.0, "recall": 0.75,
    "f1": 0.857, "tp": 3, "fp": 0, "fn": 1, "tn": 16, "train_seconds": 0.4, "n_templates": 7,
    "n_flagged": 5,
}  # fmt: skip
EXPLANATION = {
    "explanation_id": "22222222-2222-2222-2222-222222222222", "created_at": "2026-12-18 10:01",
    "kind": "anomaly", "target_id": "blk_1", "run_id": RUN["run_id"], "llm_model": "qwen3:1.7b",
    "summary": "A write failed.", "likely_cause": "A DataNode reset.",
    "suggested_next_step": "Check the DataNode.", "runbook_ids": ["write-pipeline-exception"],
    "tools_called": ["get_anomaly", "get_block_sequence", "search_runbooks"],
    "masked_entities": 2, "prompt_chars": 3000, "latency_ms": 21400.0, "source": "model",
    "attempts": 2, "problems": [],
    "injection_flags": [{"where": "line 3", "rules": ["override_instructions"], "text": "x"}],
}  # fmt: skip
TEMPLATE = "Got exception while serving <BLOCK_ID> to <IP>:"
REPORT = {
    "dataset": {"counts": {"raw_logs": 11175629, "log_line_sessions": 1, "templates": 47,
                           "session_labels": 575061}, "labelled_anomalies": 16838,
                "checkpoints": []},
    "errors": {"n_lines": 11175629, "n_error_lines": 362793, "start": "2008-11-09 20:35:00",
               "end": "2008-11-11 11:16:00"},
    "runs": [RUN, RUN | {"model": "isolation_forest", "f1": 0.43}],
    "run": RUN,
    "incidents": [
        {"error_templates": [6], "n_blocks": 3, "n_confirmed": 3, "max_score": 0.99,
         "blocks": ["blk_1", "blk_3"], "example_block": "blk_1",
         "templates": [{"template_id": 6, "template": TEMPLATE}], "explanation": EXPLANATION},
        {"error_templates": [], "n_blocks": 1, "n_confirmed": 0, "max_score": 0.6,
         "blocks": ["blk_2"], "example_block": "blk_2", "templates": [], "explanation": None},
    ],
    "rises": [
        {"rank": 1, "at": "2008-11-09 21:41:00", "share_before": 0.0096, "share_after": 0.7061,
         "jump_points": 69.65, "lines_after": 103838,
         "diff": {"summary": "Serving errors rose.", "n_error_changes": 17}},
        {"rank": 2, "at": "2008-11-10 03:00:00", "share_before": 0.01, "share_after": 0.05,
         "jump_points": 4.0, "lines_after": 1000, "diff": None},
    ],
    "cache": {"entries": 3, "hits": 4, "hit_rate": 0.4,
              "explanations_by_source": {"model": 6, "cache": 4}},
}  # fmt: skip
EMPTY = {
    "dataset": {"counts": {"raw_logs": 0}},
    "errors": None, "runs": [], "run": None, "incidents": None, "rises": None, "cache": None,
}  # fmt: skip
ANSWERS = {
    "/report": REPORT,
    "/blocks/blk_1": {
        "block_id": "blk_1", "n_events": 1, "events": [], "label": "Anomaly",
        "lines": [{"ts": "2008-11-10 10:00:00", "level": "WARN", "component": "dfs.DataNode",
                   "text": TEMPLATE, "template_id": 6}],
    },
    "/diff/timeline": [{"minute": f"2008-11-09 21:{m:02d}:00", "n_lines": 100 + m,
                        "n_error_lines": m} for m in range(30)],
}  # fmt: skip


@pytest.fixture
def api(monkeypatch):
    """Canned answers; every POST is recorded."""
    answers = dict(ANSWERS)
    posts: list[tuple[str, dict | None, dict]] = []

    def fake_get(path, **params):
        if path not in answers:
            raise client.ApiError(404, f"no canned answer for {path}")
        return answers[path]

    def fake_post(path, json=None, **params):
        posts.append((path, json, params))
        return EXPLANATION if path.startswith("/explain") else {"summary": "Rose."}

    monkeypatch.setattr(client, "get", fake_get)
    monkeypatch.setattr(client, "post", fake_post)
    return answers, posts


def _app() -> AppTest:
    return AppTest.from_file(str(DASHBOARD / "app.py"), default_timeout=30)


def test_page_shows_what_the_agent_found(api):
    at = _app().run()
    assert not at.exception, at.exception
    assert at.title[0].value == "log-agent"
    values = {m.label: m.value for m in at.metric}
    assert values["Log lines analysed"] == "11,175,629"
    assert values["Error lines"] == "362,793"
    assert values["Blocks flagged"] == "3"  # tp + fp of the test part
    assert values["Distinct causes"] == "2"
    assert values["Detection F1"] == "0.857"
    text = " ".join(m.value for m in at.markdown)
    assert "A DataNode reset." in text and "Check the DataNode." in text
    assert "Serving errors rose." in text
    assert [h.value for h in at.header] == [
        "What went wrong", "When errors rose", "How reliable this is"
    ]  # fmt: skip


def test_explain_buttons_call_the_api(api):
    _, posts = api
    at = _app().run()
    labels = [b.label for b in at.button]
    assert labels.count("Explain this cause") == 1  # only the unexplained cause
    assert labels.count("Explain this rise") == 1
    next(b for b in at.button if b.label == "Explain this cause").click().run()
    assert posts[-1][0] == "/explain/blk_2" and posts[-1][2]["run_id"] == RUN["run_id"]


def test_run_the_agent_explains_everything_missing(api):
    _, posts = api
    at = _app().run()
    next(b for b in at.button if b.label == "Run the agent").click().run()
    assert not at.exception, at.exception
    assert [p[0] for p in posts] == ["/explain/blk_2", "/diff"]
    assert posts[1][1]["suggested"] == 2


def test_empty_database_shows_the_setup_commands(api):
    answers, _ = api
    answers["/report"] = EMPTY
    at = _app().run()
    assert not at.exception, at.exception
    assert "Nothing analysed yet" in at.info[0].value
    assert "log-agent-ingest" in at.code[0].value


def test_down_api_shows_the_reason(monkeypatch):
    def down(*a, **k):
        raise client.ApiError(None, "cannot reach the API")

    monkeypatch.setattr(client, "get", down)
    monkeypatch.setattr(client, "post", down)
    at = _app().run()
    assert not at.exception, at.exception
    assert "cannot reach the API" in at.error[0].value


def test_only_palette_colours_are_used():
    allowed = {c.lower() for c in theme.PALETTE.values()}
    for path in DASHBOARD.rglob("*.py"):
        found = {c.lower() for c in re.findall(r"#[0-9a-fA-F]{6}\b", path.read_text("utf-8"))}
        assert found <= allowed, f"{path.name} uses {found - allowed}"
    for key, value in theme.theme_options().items():
        if key.endswith("Color"):
            assert value.lower() in allowed, key


def test_launcher_passes_the_dark_theme():
    args = launcher.streamlit_args(["--server.port", "8502"])
    assert args[:3] == ["streamlit", "run", str(launcher.APP)]
    assert "--theme.base=dark" in args and args[-2:] == ["--server.port", "8502"]
