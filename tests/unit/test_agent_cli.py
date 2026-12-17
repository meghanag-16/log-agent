import uuid

import pytest

from log_agent.agent.cli import (
    DEFAULT_EVAL_CASES,
    build_parser,
    load_eval_cases,
    retrieval_scores,
)
from log_agent.agent.runbooks import load_runbooks
from log_agent.mcp_server.server import TOOL_NAMES, build_server


def test_parser():
    p = build_parser()
    args = p.parse_args(["anomaly", "blk_1", "--stdio"])
    assert args.block_id == "blk_1" and args.stdio and args.k == 4
    args = p.parse_args(["diff", str(uuid.UUID(int=1))])
    assert args.diff_id == uuid.UUID(int=1)
    with pytest.raises(SystemExit):
        p.parse_args(["diff", "not-a-uuid"])


def test_retrieval_scores():
    ranked = [["a", "b"], ["b", "a"], ["c", "d", "a"], ["x"]]
    s = retrieval_scores(ranked, ["a", "a", "a", "a"])
    assert s["hit@1"] == 0.25
    assert s["hit@3"] == 0.75
    assert s["mrr"] == pytest.approx((1 + 0.5 + 1 / 3 + 0) / 4)


def test_eval_cases_point_at_real_runbooks(runbooks_dir):
    cases = load_eval_cases(runbooks_dir.parent / DEFAULT_EVAL_CASES)
    ids = {c.runbook_id for c in load_runbooks(runbooks_dir)}
    assert len(cases) >= 20
    assert {expected for _, expected in cases} == ids


def test_server_lists_read_only_tools():
    import anyio
    from mcp import Client

    async def list_tools():
        async with Client(build_server(embed=lambda texts: [[0.0]] * len(texts))) as client:
            return (await client.list_tools()).tools

    listed = anyio.run(list_tools)
    assert tuple(t.name for t in listed) == TOOL_NAMES
    assert all(t.annotations.read_only_hint for t in listed)
