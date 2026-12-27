"""Full agent flow with the real local models:
synthetic log -> batch load -> labels -> dbt build -> random forest -> runbooks embedded in
pgvector -> the agent explains a flagged block through the MCP server started as a
subprocess over stdio -> the explanation is stored. Then a deploy-diff is saved and the
agent writes its summary. Everything runs in throwaway schemas.
"""

from datetime import datetime
from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner
from psycopg import sql

from emberwatch.agent import runbooks, service
from emberwatch.agent import store as agent_store
from emberwatch.agent.graph import EmberwatchAgent
from emberwatch.config import load_settings
from emberwatch.deploy_diff import store as diff_store
from emberwatch.deploy_diff.windows import WindowSpec, run_diff
from emberwatch.detection.runner import run_detection
from emberwatch.ingestion.batch import ingest
from emberwatch.ingestion.labels import load_labels
from emberwatch.mcp_server import tools
from emberwatch.mcp_server.server import ollama_embedder

pytestmark = [pytest.mark.e2e, pytest.mark.ollama]

DBT_DIR = Path(__file__).resolve().parents[2] / "dbt"


def test_agent_explains_a_flagged_block_and_a_diff(
    ingest_schema, synthetic_hdfs, runbooks_dir, monkeypatch, tmp_path
):
    conn, raw = ingest_schema
    log_path, label_path, _, _ = synthetic_hdfs
    ingest(conn, raw, "HDFS_v1", log_path, log=lambda *_: None)
    load_labels(conn, raw, "HDFS_v1", label_path.parent)
    names = {
        "RAW_SCHEMA": raw,
        "DBT_SCHEMA": f"{raw}_analytics",
        "DETECTION_SCHEMA": f"{raw}_det",
        "DIFF_SCHEMA": f"{raw}_diff",
        "AGENT_SCHEMA": f"{raw}_agent",
    }
    for key, value in names.items():
        monkeypatch.setenv(key, value)  # also seen by the MCP server subprocess
    # Throwaway schemas have no grants for the SELECT-only role, so use the main role
    # (still inside read-only transactions).
    monkeypatch.delenv("READONLY_PASSWORD", raising=False)
    monkeypatch.delenv("READONLY_DATABASE_URL", raising=False)
    s = load_settings()
    try:
        res = dbtRunner().invoke(
            [
                "build",
                "--project-dir", str(DBT_DIR),
                "--profiles-dir", str(DBT_DIR),
                "--target-path", str(tmp_path / "target"),
                "--log-path", str(tmp_path / "logs"),
            ]
        )  # fmt: skip
        assert res.success, "dbt build failed; see the dbt output above"
        run_detection(
            conn, s.dbt_schema, s.detection_schema, models=("random_forest",), log=lambda *_: None
        )
        agent_store.create_tables(conn, s.agent_schema)
        runbooks.index_runbooks(
            conn, s.agent_schema, runbooks.load_runbooks(runbooks_dir), ollama_embedder(s),
            s.embed_model,
        )  # fmt: skip

        flagged = tools.list_anomalies(conn, s.detection_schema, limit=1)["blocks"]
        assert flagged
        agent = EmberwatchAgent(s, stdio=True)
        result, eid = service.explain_anomaly(conn, s, agent, flagged[0]["block_id"])
        assert eid is not None
        assert result.tools_called == ["get_anomaly", "get_block_sequence", "search_runbooks"]
        for text in result.explanation.model_dump().values():
            assert text.strip()
        assert result.runbook_ids

        # Synthetic log: 200 blocks, 16 lines each, one per second from 00:00.
        window = WindowSpec(datetime(2008, 11, 10, 0, 30), 20, 20)
        diff = run_diff(conn, s.dbt_schema, window)
        diff_store.create_tables(conn, s.diff_schema)
        diff_id = diff_store.save_diff(conn, s.diff_schema, diff, None, "typed")
        out, _ = service.explain_diff(conn, s, EmberwatchAgent(s), diff_id=diff_id)
        summary = conn.execute(
            sql.SQL("SELECT summary FROM {}.diff_runs WHERE diff_id = %s").format(
                sql.Identifier(s.diff_schema)
            ),
            (diff_id,),
        ).fetchone()[0]
        if out.source == "fallback":  # the model gave no valid answer: no summary stored
            assert summary is None and out.problems
        else:
            assert summary == out.explanation.summary and summary.strip()
    finally:
        for name in list(names.values())[1:]:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))
