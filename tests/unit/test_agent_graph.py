"""The LangGraph flow against a fake MCP server (same tool names, canned data), a fake
model and a fake masker. Checks tool order, masking, validation and error handling."""

import pytest
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from log_agent.agent.graph import LogAgent, ToolCallError
from log_agent.agent.schemas import ExplanationError
from log_agent.config import load_settings

RUN_ID = "8748746a-096e-4032-9781-58955bc8b055"
GOOD = {"summary": "s", "likely_cause": "c", "suggested_next_step": "n", "extra": "dropped"}


@pytest.fixture
def fake_server():
    s = MCPServer("fake")
    calls = []

    @s.tool()
    def get_anomaly(block_id: str, run_id: str | None = None) -> dict:
        calls.append("get_anomaly")
        if block_id == "missing":
            raise ToolError("block missing was not flagged")
        return {"block_id": block_id, "run_id": RUN_ID, "model": "random_forest",
                "score": 0.9, "threshold": 0.5}  # fmt: skip

    @s.tool()
    def get_block_sequence(block_id: str, max_lines: int = 40) -> dict:
        calls.append("get_block_sequence")
        return {
            "block_id": block_id, "n_events": 1, "first_ts": "t0", "last_ts": "t1",
            "events": [{"template_id": 1, "template": "writeBlock <BLOCK_ID> received exception",
                        "count": 1, "levels": ["INFO"], "is_error": True}],
            "lines": [{"ts": "t0", "level": "INFO", "component": "c", "text": "SECRET-NAME"}],
        }  # fmt: skip

    diff = {"deploy_at": "t", "before_minutes": 60, "after_minutes": 60,
            "lines_before": 10, "lines_after": 10, "error_share_before": 0.0,
            "error_share_after": 0.5, "spike_ratio": 3.0, "min_count": 10,
            "changes": []}  # fmt: skip

    @s.tool()
    def get_deploy_diff(diff_id: str) -> dict:
        calls.append("get_deploy_diff")
        return diff

    @s.tool()
    def run_deploy_diff(at: str, before_minutes: int = 60, after_minutes: int = 60) -> dict:
        calls.append("run_deploy_diff")
        return diff

    @s.tool()
    def search_runbooks(query: str, k: int = 4) -> dict:
        calls.append("search_runbooks")
        hit = {"title": "T", "section": "S", "text": "x", "distance": 0.1}
        return {"query": query, "hits": [hit | {"runbook_id": "a"}, hit | {"runbook_id": "b"},
                                         hit | {"runbook_id": "a"}]}  # fmt: skip

    s.calls = calls
    return s


def fake_mask(text):
    return text.replace("SECRET-NAME", "<PERSON>"), text.count("SECRET-NAME")


def make_agent(server, answer=GOOD, prompts=None):
    def generate(prompt):
        if prompts is not None:
            prompts.append(prompt)
        return answer

    return LogAgent(load_settings(), generate=generate, mask=fake_mask, server=server)


def test_anomaly_flow(fake_server):
    seen = []
    result = make_agent(fake_server, prompts=seen).explain_anomaly("blk_1")
    assert fake_server.calls == ["get_anomaly", "get_block_sequence", "search_runbooks"]
    assert result.tools_called == fake_server.calls
    assert result.explanation.summary == "s"
    assert result.runbook_ids == ["a", "b"]
    assert str(result.run_id) == RUN_ID
    assert result.masked_entities == 1
    assert "SECRET-NAME" not in seen[0] and "<PERSON>" in seen[0]
    assert result.prompt_chars == len(seen[0])


def test_saved_diff_and_window_use_different_tools(fake_server):
    agent = make_agent(fake_server)
    agent.explain_diff(diff_id="d1")
    agent.explain_diff(window={"at": "2008-11-10 21:00"})
    assert fake_server.calls == [
        "get_deploy_diff", "search_runbooks", "run_deploy_diff", "search_runbooks",
    ]  # fmt: skip
    with pytest.raises(ValueError):
        agent.explain_diff()


def test_tool_error_is_raised_as_itself(fake_server):
    with pytest.raises(ToolCallError, match="not flagged"):
        make_agent(fake_server).explain_anomaly("missing")


def test_invalid_answer_fails_validation(fake_server):
    with pytest.raises(ExplanationError):
        make_agent(fake_server, answer={"summary": ""}).explain_anomaly("blk_1")


def test_mask_context_masks_log_text_only_and_counts_once_per_use():
    from log_agent.agent.graph import mask_context

    ctx = {
        "anomaly": {"model": "SECRET-NAME"},  # not log text: left alone
        "sequence": {
            "events": [{"template": "a SECRET-NAME"}, {"template": "b"}],
            "lines": [{"text": "a SECRET-NAME"}, {"text": "a SECRET-NAME"}],
        },
    }
    out, n = mask_context(ctx, fake_mask)
    assert n == 3
    assert out["sequence"]["lines"][1]["text"] == "a <PERSON>"
    assert out["anomaly"]["model"] == "SECRET-NAME"
    assert ctx["sequence"]["events"][0]["template"] == "a SECRET-NAME"  # input unchanged
