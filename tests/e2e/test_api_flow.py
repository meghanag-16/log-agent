"""The API over a full pipeline, through HTTP requests only after the data is built:
synthetic log posted to /ingest -> labels -> dbt build -> random forest -> runbooks indexed
-> every read endpoint -> /explain on a flagged block -> /diff with its summary -> /report
-> the IDE tools analyze_log_file and investigate_log on the same log file.

The LLM and the embedding model are deterministic fakes (the agent flow with the real
models is covered by test_agent_flow), so this runs without Ollama. Throwaway schemas.
"""

import dataclasses
import uuid
from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner
from fastapi.testclient import TestClient
from psycopg import sql

from log_agent.agent import runbooks
from log_agent.agent import store as agent_store
from log_agent.agent.graph import LogAgent
from log_agent.api.app import create_app
from log_agent.detection.runner import run_detection
from log_agent.ingestion.labels import load_labels
from log_agent.llm.router import Routed

pytestmark = pytest.mark.e2e

ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = ROOT / "dbt"
ANSWER = {
    "summary": "The block's write pipeline failed and the block was not replicated.",
    "likely_cause": "A DataNode in the pipeline closed the connection during the write.",
    "suggested_next_step": "Check the DataNode logs for the failed write and its disk.",
}


def test_api_over_the_whole_pipeline(
    ingest_schema, synthetic_hdfs, fake_embed, monkeypatch, tmp_path
):
    hash_embed = fake_embed

    def fake_agent(settings, use_cache):
        return LogAgent(
            settings,
            generate=lambda *_: Routed(dict(ANSWER), "fake", "model", 0),
            embed=hash_embed,
            cache="default" if use_cache else None,
        )

    conn, raw = ingest_schema
    log_path, label_path, n_blocks, _ = synthetic_hdfs
    names = {
        "RAW_SCHEMA": raw,
        "DBT_SCHEMA": f"{raw}_analytics",
        "DETECTION_SCHEMA": f"{raw}_det",
        "DIFF_SCHEMA": f"{raw}_diff",
        "AGENT_SCHEMA": f"{raw}_agent",
    }
    for key, value in names.items():
        monkeypatch.setenv(key, value)  # dbt reads the schema names from the environment
    monkeypatch.delenv("READONLY_PASSWORD", raising=False)
    monkeypatch.delenv("READONLY_DATABASE_URL", raising=False)
    from log_agent.config import load_settings

    s = dataclasses.replace(load_settings(), readonly_database_url=None)
    target = tmp_path / "target"
    app = create_app(
        s,
        agent_factory=fake_agent,
        embed_factory=lambda _s: hash_embed,
        dbt_target=target,
        runbooks_dir=ROOT / "runbooks",
        eval_cases=ROOT / "evals" / "runbook_retrieval.csv",
    )
    client = TestClient(app)
    try:
        # Ingest through the API, in two requests; the second continues the line numbers.
        lines = log_path.read_text(encoding="utf-8").splitlines()
        half = len(lines) // 2
        r1 = client.post(
            "/ingest", json={"dataset": "HDFS_v1", "source": "synthetic.log", "lines": lines[:half]}
        )
        assert r1.status_code == 200, r1.text
        r2 = client.post(
            "/ingest", json={"dataset": "HDFS_v1", "source": "synthetic.log", "lines": lines[half:]}
        )
        assert r2.json()["first_line_no"] == half + 1
        assert r1.json()["rows_inserted"] + r2.json()["rows_inserted"] == len(lines)
        again = client.post(
            "/ingest",
            json={
                "dataset": "HDFS_v1",
                "source": "synthetic.log",
                "lines": lines[:half],
                "first_line_no": 1,
            },
        )
        assert again.json()["rows_inserted"] == 0  # idempotent
        load_labels(conn, raw, "HDFS_v1", label_path.parent)

        status = client.get("/ingest/status").json()
        assert status["counts"]["raw_logs"] == len(lines)
        assert status["counts"]["session_labels"] == n_blocks

        res = dbtRunner().invoke(
            [
                "build",
                "--project-dir", str(DBT_DIR),
                "--profiles-dir", str(DBT_DIR),
                "--target-path", str(target),
                "--log-path", str(tmp_path / "logs"),
            ]
        )  # fmt: skip
        assert res.success
        run_detection(
            conn, s.dbt_schema, s.detection_schema, models=("random_forest",), log=lambda *_: None
        )
        agent_store.create_tables(conn, s.agent_schema)
        runbooks.index_runbooks(
            conn, s.agent_schema, runbooks.load_runbooks(ROOT / "runbooks"), hash_embed,
            s.embed_model,
        )  # fmt: skip

        quality = client.get("/quality").json()
        assert quality["n_tests"] > 0 and quality["tests_failed"] == 0

        templates = client.get("/templates").json()
        assert templates and "is_error" in templates[0]

        runs = client.get("/detection/runs").json()
        assert runs[0]["model"] == "random_forest" and runs[0]["n_flagged"] > 0

        flagged = client.get("/anomalies", params={"limit": 5}).json()
        block_id = flagged["blocks"][0]["block_id"]
        block = client.get(f"/blocks/{block_id}").json()
        assert block["n_events"] > 0 and block["label"] in ("Normal", "Anomaly")
        assert block["flagged_by"][0]["model"] == "random_forest"
        assert client.get("/blocks/blk_does_not_exist").status_code == 404

        explained = client.post(f"/explain/{block_id}")
        assert explained.status_code == 200, explained.text
        e = explained.json()
        assert e["summary"] == ANSWER["summary"] and e["source"] == "model"
        assert e["tools_called"] == ["get_anomaly", "get_block_sequence", "search_runbooks"]
        cached = client.post(f"/explain/{block_id}").json()
        assert cached["source"] == "cache"
        stored = client.get("/explanations", params={"target_id": block_id}).json()
        assert len(stored) == 2
        one = client.get(f"/explanations/{stored[0]['explanation_id']}").json()
        assert one["target_id"] == block_id

        rng = client.get("/diff/range").json()
        assert rng["start"] < rng["end"]
        timeline = client.get("/diff/timeline").json()
        assert sum(m["n_lines"] for m in timeline) == len(lines)
        picks = client.get("/diff/suggest", params={"before_minutes": 5, "after_minutes": 5})
        assert picks.status_code == 200

        body = {"at": rng["start"][:16], "before_minutes": 1, "after_minutes": 30}
        bad = client.post("/diff", json=body)  # nothing before the first minute
        assert bad.status_code == 422
        middle = timeline[len(timeline) // 2]["minute"]
        made = client.post(
            "/diff", json={"at": middle, "before_minutes": 10, "after_minutes": 10}
        ).json()
        assert made["diff_id"] and made["summary"] == ANSWER["summary"]
        assert made["explanation"]["kind"] == "diff"
        saved = client.get(f"/diffs/{made['diff_id']}").json()
        assert saved["summary"] == ANSWER["summary"] and saved["explanations"]
        assert client.get("/diffs").json()[0]["diff_id"] == made["diff_id"]
        again = client.post(f"/explain/{made['diff_id']}", params={"kind": "diff"})
        assert again.status_code == 200

        found = client.post("/runbooks/search", json={"query": "PendingReplicationMonitor"})
        assert found.json()["hits"]
        scores = client.get("/runbooks/eval", params={"mode": "keyword"}).json()
        assert 0 <= scores["scores"]["keyword"]["hit@1"] <= 1
        assert len(client.get("/runbooks").json()["runbooks"]) == 17

        scan = client.get("/guardrails/scan").json()
        assert scan["checked"] == len(templates) and scan["flagged"] == []
        cache = client.get("/guardrails/cache").json()
        assert cache["hits"] >= 1

        report = client.get("/report").json()
        assert report["run"]["model"] == "random_forest"
        assert report["errors"]["n_lines"] == len(lines)
        incidents = report["incidents"]
        assert incidents and sum(i["n_blocks"] for i in incidents) <= report["run"]["n_flagged"]
        explained_ids = [i for i in incidents if i["explanation"]]
        assert any(block_id in i["blocks"] for i in explained_ids)
        assert client.get("/report", params={"run_id": str(uuid.UUID(int=0))}).status_code == 404

        cached = report["cache"]

        overview = client.get("/overview").json()
        assert overview["ingestion"]["counts"]["raw_logs"] == len(lines)
        assert overview["runs"] and overview["quality"]["tests_failed"] == 0

        # The IDE tools: the log file is read on this machine and nothing is stored.
        import anyio
        from mcp import Client

        from log_agent.agent.graph import call_tool
        from log_agent.agent.investigate import Investigator
        from log_agent.mcp_server.server import build_server

        monkeypatch.setenv("LOG_FILES_ROOT", str(log_path.parent))
        report = {
            "summary": "Writes of a block failed.", "likely_cause": "A DataNode reset the link.",
            "confidence": "low", "evidence": ["E1"], "next_steps": ["Check the DataNode logs."],
        }  # fmt: skip

        def investigator(st):
            return Investigator(st, server=server, generate=lambda *_: Routed(report, "f", "m", 0))

        server = build_server(s, embed=hash_embed, agent_factory=investigator)

        async def ide_calls():
            async with Client(server) as mcp_client:
                args = {"path": log_path.name, "max_lines": 5000}
                outside = await mcp_client.call_tool("analyze_log_file", {"path": "/etc/hosts"})
                return (
                    await call_tool(mcp_client, "analyze_log_file", args),
                    await call_tool(mcp_client, "investigate_log", {"log": log_path.name}),
                    outside.is_error,
                )

        facts, answer, refused = anyio.run(ide_calls)
        assert facts["n_events"] == min(5000, len(lines))
        assert answer["report"]["summary"] == report["summary"] and answer["source"] == "model"
        assert [e["check"] for e in answer["evidence"]][:2] == ["get_incident", "past_incidents"]
        assert refused
        assert client.get("/report").json()["cache"] == cached  # nothing stored
    finally:
        for schema in names.values():
            if schema != raw:
                conn.execute(
                    sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema))
                )
