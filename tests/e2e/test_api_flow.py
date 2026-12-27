"""The API over a full pipeline: a synthetic log loaded into PostgreSQL -> the real dbt build ->
incidents, lines and an investigation of the stored dataset, compared with the same log uploaded
as a file. Then the same investigation through the MCP server, as an editor asks for it.

The model is a stand-in (test_agent_flow has the real ones), so this runs without Ollama.
Throwaway schemas.
"""

import dataclasses
from pathlib import Path

import anyio
import pytest
from dbt.cli.main import dbtRunner
from fastapi.testclient import TestClient
from mcp import Client
from psycopg import sql

from emberwatch.agent.graph import call_tool
from emberwatch.agent.investigate import Investigator
from emberwatch.api.app import create_app
from emberwatch.config import load_settings
from emberwatch.ingestion.batch import ingest
from emberwatch.ingestion.labels import load_labels
from emberwatch.llm.router import Routed
from emberwatch.mcp_server.server import build_server

pytestmark = pytest.mark.e2e

DBT_DIR = Path(__file__).resolve().parents[2] / "dbt"
REPORT = {
    "summary": "Writes of a block failed.", "likely_cause": "A DataNode reset the link.",
    "confidence": "low", "evidence": ["E1"], "next_steps": ["Check the DataNode logs."],
}  # fmt: skip


def test_api_over_the_whole_pipeline(
    ingest_schema, synthetic_hdfs, fake_embed, monkeypatch, tmp_path
):
    conn, raw = ingest_schema
    log_path, label_path, _, _ = synthetic_hdfs
    names = {"RAW_SCHEMA": raw, "DBT_SCHEMA": f"{raw}_analytics"}
    for key, value in names.items():
        monkeypatch.setenv(key, value)  # dbt reads the schema names from the environment
    monkeypatch.setenv("EMBERWATCH_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("LOG_FILES_ROOT", str(log_path.parent))
    monkeypatch.delenv("READONLY_PASSWORD", raising=False)
    monkeypatch.delenv("READONLY_DATABASE_URL", raising=False)
    s = dataclasses.replace(load_settings(), readonly_database_url=None)

    def agent(settings, cache):
        return Investigator(
            settings, logs=cache, generate=lambda *_: Routed(REPORT, "f", "m", 0)
        )  # fmt: skip

    try:
        ingest(conn, raw, "HDFS_v1", log_path, log=lambda *_: None)
        load_labels(conn, raw, "HDFS_v1", label_path.parent)
        built = dbtRunner().invoke(
            ["build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
             "--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs")]
        )  # fmt: skip
        assert built.success

        with TestClient(create_app(s, investigator=agent)) as client:
            up = client.post("/logs", params={"name": "a.log"}, content=log_path.read_bytes())
            uploaded = up.json()["id"]
            for path in ("", "/timeline"):
                stored = client.get(f"/logs/HDFS_v1{path}").json()
                file = client.get(f"/logs/{uploaded}{path}").json()
                for key in ("n_lines", "errors_by_layer", "points"):
                    assert stored.get(key) == file.get(key), key
            assert client.get("/logs/HDFS_v1/incidents").json()["total"] >= 1
            affected = client.get("/logs/HDFS_v1/incidents/1").json()["affected"]
            assert affected["blocks"] and affected["blocks"][0][0].startswith("blk_")
            answer = client.post("/logs/HDFS_v1/investigate", json={"incident": 1}).json()
            assert answer["report"]["summary"] == REPORT["summary"] and answer["model"] == "f:m"
            assert "blk_" not in str(answer)

        def investigator(settings):
            return Investigator(
                settings, server=server, generate=lambda *_: Routed(REPORT, "f", "m", 0)
            )  # fmt: skip

        server = build_server(s, embed=fake_embed, agent_factory=investigator)

        async def editor():
            async with Client(server) as client:
                outside = await client.call_tool("log_overview", {"log": "/etc/hosts"})
                return (
                    await call_tool(client, "investigate_log", {"log": log_path.name}),
                    outside.is_error,
                )

        answer, refused = anyio.run(editor)
        assert answer["report"]["summary"] == REPORT["summary"] and refused
        assert [e["check"] for e in answer["evidence"]][:2] == ["get_incident", "past_incidents"]
    finally:
        conn.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(names["DBT_SCHEMA"]))
        )
