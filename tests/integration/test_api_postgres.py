"""Every answer of the API and the MCP tools that comes from PostgreSQL, compared with
numbers counted by hand in the sample HDFS log (tests/fixtures/hdfs_sample.log).

The dbt tables are written by plain SQL here, so the test does not depend on dbt, and the
embedding model and the LLM are fakes. One set of throwaway schemas is filled once and
only read by the tests; tests that write use their own (ingest_schema).
"""

import dataclasses
import uuid
from datetime import datetime

import anyio
import httpx
import pytest
from fastapi.testclient import TestClient
from mcp import Client
from psycopg import sql
from streamlit.testing.v1 import AppTest

from emberwatch import db
from emberwatch.agent.graph import ToolCallError, call_tool
from emberwatch.api.app import create_app
from emberwatch.dashboard import client as dashboard_client
from emberwatch.deploy_diff import store as diff_store
from emberwatch.deploy_diff.windows import WindowSpec, run_diff
from emberwatch.detection import store as detection_store
from emberwatch.detection.metrics import Metrics
from emberwatch.ingestion.batch import ingest
from emberwatch.mcp_server.server import build_server
from emberwatch.sources import FileSource, StoredSource

pytestmark = pytest.mark.integration

N_LINES = 55  # lines of the sample log: 20:36:15 to 20:42:33, one every 7 seconds
FAILING = "blk_-4444444444444444444"  # 16 lines; the last three are its failure
THIRD = "blk_3333333333333333333"  # 14 lines, shares one line with FAILING
NORMAL = "blk_1111111111111111111"
PER_MINUTE = [7, 8, 9, 9, 8, 9, 5]  # lines in 20:36, 20:37, ... 20:42
NO_RUN = str(uuid.UUID(int=0))

# What dbt builds from the raw tables, for the columns the API reads.
DBT_TABLES = """
CREATE SCHEMA {d};
CREATE TABLE {d}.template_error_flags AS
    SELECT dataset, template_id, template, min(component) AS component,
           count(*) AS n_lines, min(ts) AS first_ts,
           max(ts) AS last_ts, array_agg(DISTINCT level) AS levels,
           count(*) FILTER (WHERE template ILIKE '%exception%') AS n_error_lines,
           false AS level_is_error, template ILIKE '%exception%' AS text_is_error,
           template ILIKE '%exception%' AS is_error
    FROM {r}.raw_logs JOIN {r}.templates USING (dataset, template_id)
    GROUP BY dataset, template_id, template;
CREATE TABLE {d}.template_minute_counts AS
    SELECT dataset, date_trunc('minute', ts) AS minute, template_id, count(*) AS n_lines,
           count(*) FILTER (WHERE is_error) AS n_error_lines,
           count(*) FILTER (WHERE level = 'FATAL') AS n_fatal_lines
    FROM {r}.raw_logs JOIN {d}.template_error_flags USING (dataset, template_id)
    GROUP BY 1, 2, 3;
CREATE TABLE {d}.minute_totals AS
    SELECT dataset, minute, sum(n_lines)::bigint AS n_lines,
           sum(n_error_lines)::bigint AS n_error_lines
    FROM {d}.template_minute_counts GROUP BY 1, 2;
CREATE TABLE {d}.session_event_counts AS
    SELECT s.dataset, s.session_id, l.template_id, count(*) AS n_events
    FROM {r}.log_line_sessions AS s JOIN {r}.raw_logs AS l USING (dataset, source, line_no)
    GROUP BY 1, 2, 3;
"""


def _settings(settings, base):
    return dataclasses.replace(
        settings,
        raw_schema=base,
        dbt_schema=f"{base}_dbt",
        detection_schema=f"{base}_det",
        diff_schema=f"{base}_diff",
        agent_schema=f"{base}_agent",
        readonly_database_url=None,  # the reader role has no grants on throwaway schemas
    )


def _save_run(conn, schema, model, f1, flagged):
    metrics = Metrics(precision=0.5, recall=1.0, f1=f1, tp=1, fp=1, fn=0, tn=2)
    return str(
        detection_store.save_run(
            conn, schema, model=model, split="time", params={}, vocabulary=[1, 2, 3],
            threshold=0.5, n_train=4, n_test=4, n_test_anomalies=1, metrics=metrics,
            train_seconds=0.1, model_path=None, flagged=flagged,
        )
    )  # fmt: skip


@pytest.fixture(scope="module")
def served(settings, tmp_path_factory, request):
    """(settings, ids) of a filled database: the sample log, two detection runs and a saved
    diff."""
    base = f"test_{uuid.uuid4().hex[:10]}"
    s = _settings(settings, base)
    conn = db.connect(settings.database_url)
    ids = {}
    try:
        db.create_tables(conn, base)
        ingest(conn, base, "HDFS_v1", request.path.parents[1] / "fixtures" / "hdfs_sample.log",
               log=lambda *_: None)  # fmt: skip
        # Lines of another system must never show up in an answer about HDFS_v1.
        bgl = tmp_path_factory.mktemp("bgl") / "BGL.log"
        bgl.write_text(
            "- 1117838570 2005.06.03 R02-M1 2005-06-03-15.42.50.363779 R02-M1 RAS KERNEL FATAL "
            "machine check exception\n" * 30
        )
        ingest(conn, base, "BGL", bgl, log=lambda *_: None)
        conn.execute(
            sql.SQL(
                "INSERT INTO {}.session_labels (dataset, session_id, label, is_anomaly) VALUES "
                "('HDFS_v1', %s, 'Anomaly', true), ('HDFS_v1', %s, 'Normal', false), "
                "('HDFS_v1', %s, 'Normal', false)"
            ).format(sql.Identifier(base)),
            (FAILING, THIRD, NORMAL),
        )
        conn.execute(
            sql.SQL(DBT_TABLES).format(r=sql.Identifier(base), d=sql.Identifier(s.dbt_schema))
        )
        detection_store.create_tables(conn, s.detection_schema)
        ids["forest"] = _save_run(conn, s.detection_schema, "random_forest", 0.9, [
            (FAILING, 0.93, "test", True), (THIRD, 0.6, "test", False),
            (NORMAL, 0.99, "train", False),
        ])  # fmt: skip
        ids["isolation"] = _save_run(conn, s.detection_schema, "isolation_forest", 0.4, [
            (FAILING, 0.7, "test", True),
        ])  # fmt: skip
        diff_store.create_tables(conn, s.diff_schema)
        window = WindowSpec(datetime(2008, 11, 9, 20, 42), 5, 1)
        result = run_diff(conn, s.dbt_schema, window, spike_ratio=1.5, min_count=1)
        ids["diff"] = str(diff_store.save_diff(conn, s.diff_schema, result, "Writes failed."))
        yield s, ids
    finally:
        for schema in (base, s.dbt_schema, s.detection_schema, s.diff_schema, s.agent_schema):
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        conn.close()


@pytest.fixture
def client(served):
    with TestClient(create_app(served[0])) as c:
        yield c


def test_a_stored_dataset_through_the_api(client):
    info = client.get("/logs/HDFS_v1").json()
    assert (info["n_lines"], info["format"]) == (N_LINES, "HDFS")
    assert list(info["errors_by_layer"]) == ["database and storage"]
    points = client.get("/logs/HDFS_v1/timeline").json()["points"]
    assert [p["n_lines"] for p in points] == PER_MINUTE
    [incident] = client.get("/logs/HDFS_v1/incidents").json()["incidents"]
    assert (incident["severity"], incident["start"]) == ("medium", "2008-11-09 20:42:00")
    # The blocks behind the two error lines, unmasked, and the lines themselves, masked.
    affected = client.get("/logs/HDFS_v1/incidents/1").json()["affected"]
    assert affected["blocks"] == [[FAILING, 2]] and affected["machines"]
    lines = client.get("/logs/HDFS_v1/lines", params={"incident": 1, "errors_only": True}).json()
    assert [ln["line_no"] for ln in lines] == [53, 54] and "blk_" not in str(lines)
    around = client.get("/logs/HDFS_v1/incidents/1/around").json()
    assert [ln["line_no"] for ln in around] == list(range(48, N_LINES + 1))
    assert [ln["line_no"] for ln in around if ln["is_error"]] == [53, 54]
    [bgl] = client.get("/logs/BGL/incidents").json()["incidents"]
    assert bgl["layers"] == {"system": 30}
    assert client.get("/logs/BGL/incidents/1").json()["affected"]["machines"] == [["R02-M1", 30]]


def test_what_the_database_does_not_have_or_cannot_hold(client, served):
    empty = _settings(served[0], "test_never_created")
    missing = TestClient(create_app(empty)).get("/logs/HDFS_v1")
    assert missing.status_code == 404 and "dbt build" in missing.json()["detail"]
    for text in ("a\x00b", "%", "B_OCK", "'; DROP TABLE x --"):
        r = client.get("/logs/HDFS_v1/lines", params={"text": text})
        assert r.status_code in (200, 422) and (r.status_code == 422 or r.json() == []), text


# --- the same facts through the MCP tools ----------------------------------------------


def test_mcp_tools_give_the_counted_facts(served, fake_embed):
    s, ids = served

    async def ask(calls):
        async with Client(build_server(s, embed=fake_embed)) as client:
            return [await call_tool(client, name, args) for name, args in calls]

    window = {"at": "2008-11-09 20:42:59", "before_minutes": 5, "after_minutes": 1,
              "spike_ratio": 1.5, "min_count": 1}  # fmt: skip
    flagged, one, other_run, anomaly, by_run, seq, tpl, fresh, saved = anyio.run(
        ask,
        [
            ("list_anomalies", {}),
            ("list_anomalies", {"limit": 1}),
            ("list_anomalies", {"model": "isolation_forest"}),
            ("get_anomaly", {"block_id": FAILING}),
            ("get_anomaly", {"block_id": FAILING, "run_id": ids["isolation"]}),
            ("get_block_sequence", {"block_id": FAILING, "max_lines": 16}),
            ("get_template", {"template_id": 6}),
            ("run_deploy_diff", window),
            ("get_deploy_diff", {"diff_id": ids["diff"]}),
        ],
    )
    # Test blocks only, highest score first, and no HDFS label: the agent must not see it.
    assert flagged["blocks"] == [
        {"block_id": FAILING, "score": 0.93, "split": "test"},
        {"block_id": THIRD, "score": 0.6, "split": "test"},
    ]
    assert len(one["blocks"]) == 1 and other_run["run_id"] == ids["isolation"]
    assert (anomaly["run_id"], anomaly["score"], anomaly["threshold"]) == (
        ids["forest"], 0.93, 0.5,
    )  # fmt: skip
    assert (anomaly["run_test_precision"], anomaly["run_test_recall"]) == (0.5, 1.0)
    assert anomaly["run_test_f1"] == 0.9 and "is_anomaly" not in anomaly
    assert (by_run["model"], by_run["score"]) == ("isolation_forest", 0.7)
    assert len(seq["lines"]) == 16 and seq["lines_truncated"] == 0
    assert [e["levels"] for e in seq["events"][4:7]] == [["INFO"], ["WARN"], ["INFO"]]
    assert "Got exception while serving" in tpl["template"] and tpl["error_by_keyword"] is True
    assert (tpl["n_lines"], tpl["levels"], tpl["error_by_level"]) == (1, ["WARN"], False)
    # A diff computed now equals the stored one of the same window.
    assert fresh["changes"] and all(fresh[k] == saved[k] for k in fresh)


def test_mcp_tools_say_what_is_missing(served, fake_embed):
    s, _ = served

    async def errors(settings, calls):
        out = []
        async with Client(build_server(settings, embed=fake_embed)) as client:
            for name, args in calls:
                with pytest.raises(ToolCallError) as failed:
                    await call_tool(client, name, args)
                out.append(str(failed.value))
        return out

    got = anyio.run(errors, s, [
        ("get_anomaly", {"block_id": "blk_0"}),
        ("get_block_sequence", {"block_id": "blk_0"}),
        ("get_template", {"template_id": 999}),
        ("get_deploy_diff", {"diff_id": NO_RUN}),
        ("list_anomalies", {"model": "no_such_model"}),
        ("run_deploy_diff", {"at": "yesterday"}),
        ("run_deploy_diff", {"at": "2008-11-09 20:36"}),
        ("run_deploy_diff", {"at": "2008-11-09 20:42", "before_minutes": 0}),
    ])  # fmt: skip
    for text, expected in zip(got, [
        "not flagged", "has no log lines", "template 999 does not exist", "does not exist",
        "no no_such_model runs", "Invalid isoformat", "the before window has no log lines",
        "at least 1 minute",
    ], strict=True):  # fmt: skip
        assert expected in text
    empty = _settings(s, "test_never_created")
    got = anyio.run(errors, empty, [
        ("list_anomalies", {}),
        ("get_anomaly", {"block_id": FAILING}),
        ("run_deploy_diff", {"at": "2008-11-09 20:42"}),
        ("get_deploy_diff", {"diff_id": NO_RUN}),
    ])  # fmt: skip
    for text, expected in zip(
        got, ["detect train", "detect train", "dbt build", "emberwatch diff run"], strict=True
    ):
        assert expected in text


def test_a_stored_log_answers_the_checks_like_its_file(served, fake_embed, fixtures_dir):
    s, _ = served
    stored, file = StoredSource(s, "HDFS_v1"), FileSource(fixtures_dir / "hdfs_sample.log")

    def facts(source):
        [i] = source.incidents
        lines = [ln["line_no"] for ln in source.lines(start=i.start, end=i.end, errors_only=True)]
        before = source.lines(last_line=52, limit=2, newest=True)
        found = source.lines(text="Got exception")
        diff = source.compare(i.start, 5, 1)
        return (
            i.severity, i.start, i.n_lines, i.n_errors, len(i.new), lines,
            [ln["line_no"] for ln in before], [ln["line_no"] for ln in found],
            diff.lines_before, diff.lines_after, len(diff.changes),
        )  # fmt: skip

    assert facts(stored) == facts(file)
    assert facts(stored)[:7] == (
        "medium",
        datetime(2008, 11, 9, 20, 42),
        5,
        2,
        2,
        [53, 54],
        [51, 52],
    )
    for text in ("packetresponder TERMINATING", "terminating", "block <BLOCK_ID> size"):
        numbers = [[ln["line_no"] for ln in s.lines(text=text, limit=50)] for s in (stored, file)]
        assert numbers[0] == numbers[1] != []
    [incident] = stored.incidents
    failing = incident.patterns[0]
    assert [ln["line_no"] for ln in stored.variants(failing, 5, incident)] == [53]
    # A sample is some of the lines, and the same ones each time.
    every = [ln["line_no"] for ln in stored.lines(limit=1000)]
    third = [ln["line_no"] for ln in stored.lines(limit=1000, one_in=3)]
    assert set(third) < set(every) and 0 < len(third) < len(every) * 2 / 3
    assert third == [ln["line_no"] for ln in stored.lines(limit=1000, one_in=3)]
    [bgl] = StoredSource(s, "BGL").incidents  # 30 FATAL lines
    assert (bgl.severity, bgl.n_fatal) == ("high", 30)

    async def ask(name, args):
        async with Client(build_server(s, embed=fake_embed)) as client:
            return await call_tool(client, name, args)

    overview = anyio.run(ask, "log_overview", {"log": "bgl"})
    assert (overview["n_lines"], overview["incidents_by_severity"]) == (30, {"high": 1})

    async def missing():
        async with Client(build_server(s, embed=fake_embed)) as client:
            with pytest.raises(ToolCallError, match="incident 2 does not exist"):
                await call_tool(client, "get_incident", {"log": "HDFS_v1", "incident": 2})

    anyio.run(missing)
    # Runbooks that are not indexed are searched as files, and the answer says so.
    found = anyio.run(ask, "search_runbooks", {"query": "Power Good signal deactivated"})
    assert found["hits"][0]["runbook_id"] == "bgl-hardware-fault"
    query = {"query": "Power Good signal deactivated", "log": "HDFS_v1"}
    for_hdfs = anyio.run(ask, "search_runbooks", query)["hits"]
    assert not [h for h in for_hdfs if h["runbook_id"].startswith("bgl-")]
    assert "emberwatch explain index" in found["note"]


def test_the_bgl_page_shows_every_stored_line(client, monkeypatch, tmp_path):
    """Incidents of a stored log have a start and no line numbers, unlike those of a file."""

    def send(method, url, timeout=None, **kwargs):
        return client.request(method, url.removeprefix(dashboard_client.API_URL), **kwargs)

    def page():
        from emberwatch.dashboard import bgl

        bgl.render()

    monkeypatch.setenv("EMBERWATCH_HOME", str(tmp_path))
    for key in ("GROQ_API_KEY", "GEMINI_API_KEY", "OPENROUTER_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("OLLAMA_DISABLED", "1")
    monkeypatch.setattr(httpx, "request", send)
    at = AppTest.from_function(page, default_timeout=60).run()
    at.toggle(key="bgl_whole").set_value(True).run()
    assert not at.exception and not at.error
    assert [m.value for m in at.metric if m.label == "Error lines"] == ["30"]
    assert "`R02-M1`" in " ".join(m.value for m in at.markdown)
    for label in ("Investigate with the agent", "Play", "Next", "Next", "Next"):
        [b for b in at.button if b.label == label][0].click().run()
        assert not at.exception and not at.error, label
    assert sum("Likely cause" in m.value for m in at.markdown) == 2  # in the demo and below it
