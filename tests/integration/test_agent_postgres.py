"""Agent pieces against the real PostgreSQL container: runbook storage and vector search,
the read-only MCP tools on ingested sample data, and a whole agent run through the real
MCP server. The embedding model and the LLM are replaced by deterministic fakes, so no
Ollama is needed (tests marked ollama cover the real models). Throwaway schemas only.
"""

import dataclasses
import uuid
from datetime import datetime

import psycopg
import pytest
from psycopg import sql

from emberwatch import db
from emberwatch.agent import runbooks, service
from emberwatch.agent import store as agent_store
from emberwatch.agent.graph import EmberwatchAgent, ToolCallError
from emberwatch.deploy_diff import store as diff_store
from emberwatch.deploy_diff.windows import DiffResult, TemplateChange, WindowSpec
from emberwatch.detection import store as detection_store
from emberwatch.detection.metrics import Metrics
from emberwatch.ingestion.batch import ingest
from emberwatch.llm.router import Routed
from emberwatch.mcp_server import tools
from emberwatch.mcp_server.server import build_server

pytestmark = pytest.mark.integration

FAILING = "blk_-4444444444444444444"
ANSWER = {
    "summary": "A write pipeline for the block failed.",
    "likely_cause": "A DataNode in the pipeline reset the connection.",
    "suggested_next_step": "Check the DataNode logs around the failure.",
}


def _drop(conn, *schemas):
    for s in schemas:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(s)))


@pytest.fixture
def agent_schema(ingest_schema):
    conn, base = ingest_schema
    schema = f"{base}_agent"
    agent_store.create_tables(conn, schema)
    yield conn, schema
    _drop(conn, schema)


@pytest.fixture
def loaded(ingest_schema, fixtures_dir, settings):
    """Sample log loaded; settings point at throwaway schemas for every feature."""
    conn, raw = ingest_schema
    ingest(conn, raw, "HDFS_v1", fixtures_dir / "hdfs_sample.log", log=lambda *_: None)
    s = dataclasses.replace(
        settings,
        raw_schema=raw,
        dbt_schema=f"{raw}_dbt",  # never built here: tools must cope without dbt tables
        detection_schema=f"{raw}_det",
        diff_schema=f"{raw}_diff",
        agent_schema=f"{raw}_agent",
        readonly_database_url=None,  # throwaway schemas: the reader role has no grants there
    )
    agent_store.create_tables(conn, s.agent_schema)
    yield conn, s
    _drop(conn, s.detection_schema, s.diff_schema, s.agent_schema)


def test_index_skips_unchanged_and_replaces_changed(agent_schema, runbooks_dir, fake_embed):
    conn, schema = agent_schema
    chunks = runbooks.load_runbooks(runbooks_dir)
    first = runbooks.index_runbooks(conn, schema, chunks, fake_embed, "fake")
    assert sorted(first.embedded) == sorted({c.runbook_id for c in chunks})
    again = runbooks.index_runbooks(conn, schema, chunks, fake_embed, "fake")
    assert again.embedded == [] and len(again.unchanged) == len(first.embedded)

    edited = [
        dataclasses.replace(c, body=c.body + " Also check the rack switch.")
        if c.runbook_id == "network-timeout" and c.section == "Next steps"
        else c
        for c in chunks
        if c.runbook_id != "block-state-conflict"
    ]
    third = runbooks.index_runbooks(conn, schema, edited, fake_embed, "fake")
    assert third.embedded == ["network-timeout"]
    assert third.removed == ["block-state-conflict"]
    n = conn.execute(
        sql.SQL("SELECT count(*) FROM {}.runbook_chunks").format(sql.Identifier(schema))
    ).fetchone()[0]
    assert n == len(edited)


def test_search_ranks_the_matching_runbook_first(agent_schema, runbooks_dir, fake_embed):
    conn, schema = agent_schema
    runbooks.index_runbooks(conn, schema, runbooks.load_runbooks(runbooks_dir), fake_embed, "fake")
    # The bag-of-words stand-in only ranks well on distinctive words; ranking quality of
    # the real embedding model is measured by `emberwatch explain eval`.
    q = "PendingReplicationMonitor timed out"
    hits = runbooks.search(conn, schema, q, fake_embed, "fake", mode="vector")
    assert hits[0].runbook_id == "replication-timeout"
    assert [h.distance for h in hits] == sorted(h.distance for h in hits)
    for mode in ("keyword", "hybrid"):
        assert runbooks.search(conn, schema, q, fake_embed, "fake", mode=mode)[0].runbook_id == (
            "replication-timeout"
        )


def test_keyword_ranking_finds_the_rare_word(agent_schema, runbooks_dir, fake_embed):
    """The query that vector search alone missed on the real model: only the write
    pipeline runbook says "Interrupted"."""
    conn, schema = agent_schema
    runbooks.index_runbooks(conn, schema, runbooks.load_runbooks(runbooks_dir), fake_embed, "fake")
    q = "PacketResponder <*> for block <BLOCK_ID> Interrupted."
    hits = runbooks.search(conn, schema, q, fake_embed, "fake", mode="keyword")
    assert hits[0].runbook_id == "write-pipeline-exception"
    # Words the english config drops, or none at all, must not break the query.
    assert runbooks.search(conn, schema, "the of <*> 123", fake_embed, "fake", mode="hybrid")
    with pytest.raises(ValueError):
        runbooks.search(conn, schema, q, fake_embed, "fake", mode="bm25")
    with pytest.raises(RuntimeError, match="no runbooks indexed with other-model"):
        runbooks.search(conn, schema, "x", fake_embed, "other-model")


def test_readonly_connection_refuses_writes(settings, ingest_schema):
    _, schema = ingest_schema
    with db.connect_readonly(settings.database_url) as ro:
        assert ro.execute("SHOW default_transaction_read_only").fetchone()[0] == "on"
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            ro.execute(
                sql.SQL(
                    "INSERT INTO {}.templates (template_id, template) VALUES (999, 'x')"
                ).format(sql.Identifier(schema))
            )


def test_block_and_template_tools_return_masked_text(loaded, settings):
    conn, s = loaded
    with db.connect_readonly(settings.database_url) as ro:
        seq = tools.get_block_sequence(ro, s.raw_schema, s.dbt_schema, FAILING, max_lines=5)
        assert seq["n_events"] == 16  # 15 lines name only this block, the last names two
        assert len(seq["lines"]) == 5 and seq["lines_truncated"] == 11
        assert any("exception" in e["template"].lower() for e in seq["events"])
        assert all(e["is_error"] is None for e in seq["events"])  # no dbt tables yet
        text = str(seq["events"]) + str(seq["lines"])
        assert "10.0.1." not in text and "blk_-4444" not in text
        tpl = tools.get_template(ro, s.raw_schema, s.dbt_schema, seq["events"][0]["template_id"])
        assert tpl["example_lines"] and "n_lines" not in tpl
        with pytest.raises(tools.NotFound):
            tools.get_block_sequence(ro, s.raw_schema, s.dbt_schema, "blk_0")
        with pytest.raises(tools.NotFound, match="emberwatch detect train"):
            tools.get_anomaly(ro, s.detection_schema, FAILING)


def _flag_block(conn, schema):
    detection_store.create_tables(conn, schema)
    return detection_store.save_run(
        conn, schema, model="random_forest", split="time", params={}, vocabulary=[1],
        threshold=0.5, n_train=4, n_test=1, n_test_anomalies=1,
        metrics=Metrics(1.0, 1.0, 1.0, 1, 0, 0, 0), train_seconds=0.1, model_path=None,
        flagged=[(FAILING, 0.93, "test", True)],
    )  # fmt: skip


def test_whole_agent_run_through_the_mcp_server(loaded, runbooks_dir, fake_embed):
    conn, s = loaded
    run_id = _flag_block(conn, s.detection_schema)
    runbooks.index_runbooks(
        conn, s.agent_schema, runbooks.load_runbooks(runbooks_dir), fake_embed, s.embed_model
    )
    prompts = []
    agent = EmberwatchAgent(
        s,
        generate=lambda p, *_: prompts.append(p) or Routed(ANSWER, "fake", "model", 0),
        server=build_server(s, embed=fake_embed),
    )
    result, eid = service.explain_anomaly(conn, s, agent, FAILING)
    assert result.tools_called == ["get_anomaly", "get_block_sequence", "search_runbooks"]
    assert result.run_id == run_id
    assert "writeBlock <BLOCK_ID> received exception" in prompts[0]
    assert "blk_-4444" not in prompts[0] and "10.0.1." not in prompts[0]
    row = conn.execute(
        sql.SQL(
            "SELECT kind, target_id, run_id, summary, runbook_ids, tools_called "
            "FROM {}.explanations WHERE explanation_id = %s"
        ).format(sql.Identifier(s.agent_schema)),
        (eid,),
    ).fetchone()
    assert row[:4] == ("anomaly", FAILING, run_id, ANSWER["summary"])
    assert row[4] == result.runbook_ids and len(row[5]) == 3

    with pytest.raises(ToolCallError, match="not flagged"):
        agent.explain_anomaly("blk_1111111111111111111")


def _old_style_diff_table(conn, schema):
    """diff_runs as created before the summary came from the agent (NOT NULL)."""
    diff_store.create_tables(conn, schema)
    conn.execute(
        sql.SQL("ALTER TABLE {}.diff_runs ALTER COLUMN summary SET NOT NULL").format(
            sql.Identifier(schema)
        )
    )


def test_diff_summary_comes_from_the_agent(loaded, runbooks_dir, fake_embed):
    conn, s = loaded
    _old_style_diff_table(conn, s.diff_schema)
    diff_store.create_tables(conn, s.diff_schema)  # must drop NOT NULL again
    at = datetime(2008, 11, 10, 21, 0)
    change = TemplateChange(7, "PendingReplicationMonitor timed out block <BLOCK_ID>", True,
                            "spike", 2, 40, 0.01, 0.2, 20.0, False)  # fmt: skip
    result = DiffResult(WindowSpec(at), 200, 200, 2, 40, [change], 3.0, 10)
    diff_id = diff_store.save_diff(conn, s.diff_schema, result)
    summary_sql = sql.SQL("SELECT summary FROM {}.diff_runs WHERE diff_id = %s").format(
        sql.Identifier(s.diff_schema)
    )
    assert conn.execute(summary_sql, (diff_id,)).fetchone()[0] is None

    runbooks.index_runbooks(
        conn, s.agent_schema, runbooks.load_runbooks(runbooks_dir), fake_embed, s.embed_model
    )
    agent = EmberwatchAgent(
        s,
        generate=lambda *_: Routed(
            ANSWER | {"summary": "Replication timed out after the deploy."}, "fake", "model", 0
        ),
        server=build_server(s, embed=fake_embed),
    )
    out, eid = service.explain_diff(conn, s, agent, diff_id=diff_id)
    assert eid is not None
    assert out.tools_called == ["get_deploy_diff", "search_runbooks"]
    assert out.runbook_ids
    assert conn.execute(summary_sql, (diff_id,)).fetchone()[0] == (
        "Replication timed out after the deploy."
    )
    with pytest.raises(ToolCallError, match="does not exist"):
        agent.explain_diff(diff_id=str(uuid.UUID(int=5)))
