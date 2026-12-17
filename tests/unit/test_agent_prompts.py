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
