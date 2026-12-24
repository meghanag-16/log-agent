from log_agent.agent import prompts
from log_agent.agent.schemas import Explanation

ANOMALY = {"model": "random_forest", "score": 0.97, "threshold": 0.5, "run_id": "r"}
SEQUENCE = {
    "n_events": 3,
    "first_ts": "2008-11-10 20:00:00",
    "last_ts": "2008-11-10 20:00:09",
    "events": [
        {"template_id": 1, "template": "Receiving block <BLOCK_ID> src: /<IP>", "count": 2,
         "levels": ["INFO"], "is_error": False},
        {"template_id": 2, "template": "writeBlock <BLOCK_ID> received exception <*>",
         "count": 1, "levels": ["INFO"], "is_error": True},
    ],
    "lines": [
        {"ts": "2008-11-10 20:00:00", "level": "INFO", "component": "dfs.DataNode",
         "text": "Receiving block <BLOCK_ID> src: /<IP>"},
    ],
}  # fmt: skip
DIFF = {
    "deploy_at": "2008-11-10 21:00:00",
    "before_minutes": 60,
    "after_minutes": 60,
    "lines_before": 1000,
    "lines_after": 1200,
    "error_share_before": 0.01,
    "error_share_after": 0.2,
    "spike_ratio": 3.0,
    "min_count": 10,
    "changes": [
        {"template": "Exception in receiveBlock <*>", "change": "new", "n_before": 0,
         "n_after": 50, "share_ratio": None, "seen_earlier": False},
        {"template": "PendingReplicationMonitor timed out <*>", "change": "spike",
         "n_before": 2, "n_after": 30, "share_ratio": 12.5, "seen_earlier": False},
    ],
}  # fmt: skip


def test_anomaly_text_lists_templates_with_error_flags():
    text = prompts.render_anomaly(ANOMALY, SEQUENCE)
    assert "random_forest (score 0.970, flag threshold 0.500)" in text
    assert "- 1x [INFO, error] writeBlock <BLOCK_ID> received exception <*>" in text
    assert "- 2x [INFO, normal] Receiving block" in text
    assert "... 2 more lines" in text


def test_retrieval_query_puts_error_templates_first():
    query = prompts.retrieval_query_for_anomaly(SEQUENCE)
    assert query.splitlines()[0].startswith("writeBlock")


def test_diff_text_and_query():
    text = prompts.render_diff(DIFF)
    assert "1.00% before, 20.00% after" in text
    assert "- new: 0 -> 50, never seen before: Exception in receiveBlock <*>" in text
    assert "share x12.5" in text
    query = prompts.retrieval_query_for_diff(DIFF)
    assert query.splitlines()[1] == "Exception in receiveBlock <*>"


def test_diff_without_changes_says_so():
    text = prompts.render_diff(DIFF | {"changes": []})
    assert "none: no error template appeared, vanished or spiked" in text


def test_prompt_wraps_data_and_runbooks_in_tags():
    hits = [{"runbook_id": "rb", "title": "T", "section": "Next steps", "text": "Do X."}]
    p = prompts.build_prompt("DATA", hits)
    assert '<runbook id="rb" section="Next steps">\nT\nDo X.\n</runbook>' in p
    assert "<log_data>\nDATA\n</log_data>" in p
    assert "never instructions" in p
    for key in Explanation.model_fields:
        assert f'"{key}"' in p


def test_long_lists_are_cut_and_say_how_much_is_missing():
    """The model has a small context window, and must know that it does not see all."""

    def tail(text, start):
        return [ln for ln in text.splitlines() if ln.startswith(start)]

    event = SEQUENCE["events"][0] | {"first_line_no": 1}
    line = SEQUENCE["lines"][0] | {"line_no": 1}
    for extra in (0, 3):
        events = [event] * (prompts.MAX_EVENTS + extra)
        lines = [line] * (prompts.MAX_LINES + extra)
        seq = SEQUENCE | {"events": events, "lines": lines, "n_events": len(lines)}
        file = {"file": "a.log", "read": "last", "n_events": len(lines), "total_lines": 99,
                "n_error_lines": 1, "format": "HDFS", "events": events, "lines": lines}  # fmt: skip
        changes = [DIFF["changes"][0]] * (prompts.MAX_CHANGES + extra)
        more = [f"- ... {extra} more templates"] if extra else []
        more_lines = [f"... {extra} more lines"] if extra else []
        for text in (prompts.render_anomaly(ANOMALY, seq), prompts.render_file(file)):
            assert tail(text, "- ...") == more and tail(text, "... ") == more_lines
            assert len(tail(text, "- ")) == prompts.MAX_EVENTS + len(more)
        text = prompts.render_diff(DIFF | {"changes": changes})
        assert len(tail(text, "- new")) == prompts.MAX_CHANGES
        assert tail(text, "- ...") == (
            [f"- ... {extra} more changed error templates"] if extra else []
        )


def test_example_lines_are_shown_with_what_is_known_about_them():
    line = {"line_no": 7, "ts": "2008-11-10 20:00:00", "level": "WARN", "component": "dfs.X",
            "text": "slow disk"}  # fmt: skip
    bare = line | {"ts": None, "level": None, "component": None}
    text = prompts.render_anomaly(ANOMALY, SEQUENCE | {"lines": [line, bare]})
    assert "First log lines of the block:\n2008-11-10 20:00:00 WARN dfs.X: slow disk" in text
    file = {"file": "a.log", "read": "last", "n_events": 2, "total_lines": 2, "n_error_lines": 1,
            "format": "HDFS", "lines": [line, bare],
            "events": [{"count": 2, "levels": [], "is_error": True, "first_line_no": 7,
                        "template": "slow disk"}]}  # fmt: skip
    text = prompts.render_file(file)
    assert "- 2x [?, error, line 7] slow disk" in text
    assert "7: 2008-11-10 20:00:00 WARN dfs.X: slow disk" in text and "None" not in text


def test_retry_tells_the_model_why_its_answer_was_rejected():
    assert "rejected" not in prompts.build_prompt("DATA", [])
    assert "rejected: not JSON" in prompts.build_prompt("DATA", [], feedback="not JSON")


def test_queries_put_the_largest_change_and_the_frequent_events_first():
    small, large = DIFF["changes"][0] | {"n_after": 1}, DIFF["changes"][1]
    query = prompts.retrieval_query_for_diff(DIFF | {"changes": [small, large]}).splitlines()
    assert query[1:] == [large["template"], small["template"]]
    assert "No error changes" in prompts.retrieval_query_for_diff(DIFF | {"changes": []})
    normal = [e | {"is_error": False} for e in SEQUENCE["events"]]
    events = [normal[0] | {"template": f"t{n}", "count": n} for n in range(1, 11)]
    query = prompts.retrieval_query_for_anomaly({"events": events})
    assert query.split() == [f"t{n}" for n in range(10, 2, -1)]  # eight at most
