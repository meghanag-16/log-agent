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
import pytest
from fastapi.testclient import TestClient
from mcp import Client
from psycopg import sql

from log_agent import db
from log_agent.agent import runbooks
from log_agent.agent import store as agent_store
from log_agent.agent.graph import LogAgent, ModelUnavailable, ToolCallError, call_tool
from log_agent.agent.schemas import AgentResult, Explanation
from log_agent.api.app import create_app
from log_agent.deploy_diff import store as diff_store
from log_agent.deploy_diff.windows import WindowSpec, run_diff
from log_agent.detection import store as detection_store
from log_agent.detection.metrics import Metrics
from log_agent.ingestion.batch import ingest
from log_agent.llm.router import Routed
from log_agent.mcp_server.server import build_server
from log_agent.sources import FileSource, StoredSource

pytestmark = pytest.mark.integration

N_LINES = 55  # lines of the sample log: 20:36:15 to 20:42:33, one every 7 seconds
FAILING = "blk_-4444444444444444444"  # 16 lines; the last three are its failure
THIRD = "blk_3333333333333333333"  # 14 lines, shares one line with FAILING
NORMAL = "blk_1111111111111111111"
PER_MINUTE = [7, 8, 9, 9, 8, 9, 5]  # lines in 20:36, 20:37, ... 20:42
ANSWER = {
    "summary": "A write pipeline for the block failed.",
    "likely_cause": "A DataNode in the pipeline reset the connection.",
    "suggested_next_step": "Check the DataNode logs around the failure.",
}
NO_RUN = str(uuid.UUID(int=0))

# What dbt builds from the raw tables, for the columns the API reads.
DBT_TABLES = """
CREATE SCHEMA {d};
CREATE TABLE {d}.template_error_flags AS
    SELECT dataset, template_id, template, count(*) AS n_lines, min(ts) AS first_ts,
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


def _explanation(kind, target, summary, source="model", **more):
    return AgentResult(
        kind=kind, target_id=target, explanation=Explanation(**ANSWER | {"summary": summary}),
        runbook_ids=["write-pipeline-exception"], tools_called=["get_anomaly"], masked_entities=0,
        prompt_chars=10, latency_ms=12.0, raw_output={"summary": summary}, source=source, model="m",
        **more,
    )  # fmt: skip


@pytest.fixture(scope="module")
def served(settings, tmp_path_factory, request):
    """(settings, ids) of a filled database: the sample log, two detection runs, two saved
    diffs and three explanations."""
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
        ids["later_diff"] = str(diff_store.save_diff(conn, s.diff_schema, result, None))
        agent_store.create_tables(conn, s.agent_schema)
        for name, answer in (
            ("old", _explanation("anomaly", FAILING, "first answer")),
            ("new", _explanation("anomaly", FAILING, "second answer", "fallback", attempts=3,
                                 problems=["not JSON"], injection_flags=[{"where": "line 1"}])),
            ("diff_answer", _explanation("diff", ids["diff"], "diff answer")),
        ):  # fmt: skip
            ids[name] = str(agent_store.save_explanation(conn, s.agent_schema, answer))
        yield s, ids
    finally:
        for schema in (base, s.dbt_schema, s.detection_schema, s.diff_schema, s.agent_schema):
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        conn.close()


@pytest.fixture
def get(served, tmp_path):
    client = TestClient(create_app(served[0], dbt_target=tmp_path))

    def call(path, status=200, **params):
        r = client.get(path, params=params)
        assert r.status_code == status, f"{path}: {r.status_code} {r.text}"
        return r.json()

    return call


def _agent(s, embed, answer=ANSWER):
    def factory(settings, use_cache):
        def generate(*_):
            if answer is None:
                raise ModelUnavailable("model is not running")
            return Routed(dict(answer), "fake", "model", 0)

        return LogAgent(s, generate=generate, embed=embed, cache=None)

    return factory


# --- reading ---------------------------------------------------------------------------


def test_status_and_templates_count_only_the_served_dataset(get):
    status = get("/ingest/status")
    assert status["counts"] == {
        "raw_logs": N_LINES, "log_line_sessions": N_LINES + 1, "templates": 8, "session_labels": 3,
    }  # fmt: skip
    assert status["labelled_anomalies"] == 1
    assert [(c["source"], c["last_line_no"]) for c in status["checkpoints"]] == [
        ("hdfs_sample.log", N_LINES)
    ]
    templates = get("/templates")
    assert [t["n_lines"] for t in templates] == [12, 12, 12, 12, 4, 1, 1, 1]  # frequent first
    assert sum(t["is_error"] for t in templates) == 2
    allocate = next(t for t in templates if "allocateBlock" in t["template"])
    one = get(f"/templates/{allocate['template_id']}", examples=2)
    assert one["n_lines"] == 4 and len(one["example_lines"]) == 2 and one["is_error"] is False
    assert (one["first_ts"], one["last_ts"]) == ("2008-11-09 20:36:15", "2008-11-09 20:40:48")
    assert "blk_" not in str(one)
    assert "999 does not exist" in get("/templates/999", status=404)["detail"]
    scan = get("/guardrails/scan")
    assert scan == {"checked": 9, "flagged": []}  # the one endpoint over all datasets


def test_anomalies_are_paged_by_score(get, served):
    ids = served[1]
    page = get("/anomalies")
    assert (page["run_id"], page["total"]) == (ids["forest"], 2)
    assert [b["block_id"] for b in page["blocks"]] == [FAILING, THIRD]
    second = get("/anomalies", limit=1, offset=1)
    assert second["total"] == 2 and [b["block_id"] for b in second["blocks"]] == [THIRD]
    everything = get("/anomalies", test_only=False)
    assert [b["block_id"] for b in everything["blocks"]] == [NORMAL, FAILING, THIRD]
    assert get("/anomalies", model="isolation_forest")["run_id"] == ids["isolation"]
    assert get("/anomalies", run_id=ids["isolation"])["total"] == 1  # not the default run
    runs = get("/detection/runs")
    assert [(r["model"], r["n_flagged"]) for r in runs] == [
        ("isolation_forest", 1), ("random_forest", 3),
    ]  # fmt: skip
    assert len(get("/detection/runs", limit=1)) == 1


def test_block_shows_its_lines_label_and_runs(get):
    block = get(f"/blocks/{FAILING}", max_lines=5)
    assert (block["n_events"], len(block["lines"]), block["lines_truncated"]) == (16, 5, 11)
    assert [e["count"] for e in block["events"]] == [1, 3, 3, 3, 3, 1, 1, 1]
    assert [e["is_error"] for e in block["events"]] == [False] * 5 + [True, True, False]
    assert (block["first_ts"], block["last_ts"]) == ("2008-11-09 20:40:48", "2008-11-09 20:42:33")
    assert block["label"] == "Anomaly"
    assert [(f["model"], f["score"]) for f in block["flagged_by"]] == [
        ("isolation_forest", 0.7), ("random_forest", 0.93),
    ]  # fmt: skip
    whole = get(f"/blocks/{FAILING}")
    assert len(whole["lines"]) == 16 and whole["lines_truncated"] == 0
    unlabelled = get("/blocks/blk_-2222222222222222222")
    assert unlabelled["label"] is None and unlabelled["flagged_by"] == []


def test_explanations_are_filtered_and_newest_first(get, served):
    ids = served[1]

    def found(**filters):
        return [e["explanation_id"] for e in get("/explanations", **filters)]

    assert found() == [ids["diff_answer"], ids["new"], ids["old"]]
    assert found(target_id=FAILING) == [ids["new"], ids["old"]]
    assert found(kind="anomaly", source="model") == [ids["old"]]
    assert found(limit=1) == [ids["diff_answer"]] and found(target_id="blk_0") == []
    assert get(f"/explanations/{ids['old']}")["raw_output"] == {"summary": "first answer"}
    get(f"/explanations/{NO_RUN}", status=404)
    stats = get("/guardrails/cache")
    assert stats["explanations_with_flags"] == stats["explanations_with_rejected_answers"] == 1
    assert stats["mean_model_calls"] == 1.67  # (1 + 3 + 1) / 3


def test_minutes_and_saved_diffs(get, served):
    ids = served[1]
    assert get("/diff/range") == {"start": "2008-11-09 20:36:00", "end": "2008-11-09 20:42:00"}
    minutes = get("/diff/timeline")
    assert [m["n_lines"] for m in minutes] == PER_MINUTE
    assert [m["n_error_lines"] for m in minutes] == [0, 0, 0, 0, 0, 0, 2]
    part = get("/diff/timeline", start="2008-11-09 20:37", end="2008-11-09 20:39")
    assert [m["n_lines"] for m in part] == PER_MINUTE[1:3]  # the end minute is not included
    picks = get("/diff/suggest", before_minutes=2, after_minutes=1, min_error_lines=2)
    assert [(p["rank"], p["at"], p["jump_points"]) for p in picks] == [
        (1, "2008-11-09 20:42:00", 40.0)
    ]
    assert get("/diff/suggest", before_minutes=2, after_minutes=1, min_error_lines=3) == []

    assert [d["diff_id"] for d in get("/diffs")] == [ids["later_diff"], ids["diff"]]
    assert get("/diffs", limit=1)[0]["n_error_changes"] == 2
    saved = get(f"/diffs/{ids['diff']}")
    assert (saved["lines_before"], saved["lines_after"]) == (sum(PER_MINUTE[1:6]), PER_MINUTE[6])
    assert (saved["error_share_before"], saved["error_share_after"]) == (0.0, 0.4)
    assert [c["change"] for c in saved["changes"]] == ["new", "new"]
    assert saved["hidden_non_error_changes"] == 6 and saved["summary"] == "Writes failed."
    assert [e["explanation_id"] for e in saved["explanations"]] == [ids["diff_answer"]]
    every = get(f"/diffs/{ids['diff']}", all_templates=True)
    assert len(every["changes"]) == 8 and every["hidden_non_error_changes"] == 0
    get(f"/diffs/{NO_RUN}", status=404)


def test_report_and_overview_put_the_parts_together(get, served):
    ids = served[1]
    report = get("/report")
    assert report["run"]["run_id"] == ids["forest"]  # the best F1, not the newest
    assert report["errors"] == {
        "n_lines": N_LINES, "n_error_lines": 2,
        "start": "2008-11-09 20:36:00", "end": "2008-11-09 20:42:00",
    }  # fmt: skip
    by_block = {i["example_block"]: i for i in report["incidents"]}
    assert set(by_block) == {FAILING, THIRD}  # NORMAL was flagged in the training part only
    failed = by_block[FAILING]
    assert len(failed["templates"]) == 2 and failed["n_confirmed"] == 1
    assert all("exception" in t["template"].lower() for t in failed["templates"])
    assert failed["explanation"]["summary"] == "second answer"  # the newest one
    assert by_block[THIRD]["explanation"] is None and by_block[THIRD]["templates"] == []
    assert report["rises"] == []  # the sample is shorter than the two hours compared
    other = get("/report", run_id=ids["isolation"], incidents=1, rises=0)
    assert [i["example_block"] for i in other["incidents"]] == [FAILING]
    assert other["rises"] is None
    get("/report", status=404, run_id=NO_RUN)
    overview = get("/overview")
    assert overview["log_range"]["end"] == "2008-11-09 20:42:00"
    assert len(overview["runs"]) == len(overview["diffs"]) == 2
    assert overview["quality"] is None and overview["runbooks"] == []


def test_runbook_search_and_its_score(ingest_schema, settings, tmp_path, runbooks_dir, fake_embed):
    conn, base = ingest_schema
    s = _settings(settings, base)
    agent_store.create_tables(conn, s.agent_schema)
    try:
        chunks = runbooks.load_runbooks(runbooks_dir)
        runbooks.index_runbooks(conn, s.agent_schema, chunks, fake_embed, s.embed_model)
        cases = tmp_path / "cases.csv"
        cases.write_text(
            "query,expected_runbook\n"
            "PendingReplicationMonitor timed out,replication-timeout\n"
            "PendingReplicationMonitor timed out,no-such-runbook\n"
        )
        app = create_app(s, embed_factory=lambda _s: fake_embed, eval_cases=cases)
        client = TestClient(app)
        body = {"query": "PendingReplicationMonitor timed out", "k": 2, "mode": "keyword"}
        found = client.post("/runbooks/search", json=body).json()
        assert found["mode"] == "keyword" and len(found["hits"]) <= 2
        assert found["hits"][0]["runbook_id"] == "replication-timeout"
        score = client.get("/runbooks/eval", params={"mode": "keyword"}).json()
        assert score["scores"]["keyword"]["hit@1"] == 0.5  # one of the two is right
        assert [q["rank"] for q in score["queries"]] == [1, None]
        listed = client.get("/runbooks").json()
        assert len(listed["indexed"]) == len(chunks)
    finally:
        conn.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(s.agent_schema))
        )


# --- what goes wrong -------------------------------------------------------------------


def test_nothing_built_yet_names_the_command_to_run(served, tmp_path, fake_embed):
    s = _settings(served[0], "test_never_created")
    app = create_app(s, dbt_target=tmp_path, embed_factory=lambda _s: fake_embed)
    client = TestClient(app)
    at = "2008-11-09 20:42"
    for method, path, body, command in (
        ("GET", "/templates", None, "Load data"),
        ("GET", "/anomalies", None, "train the detectors"),
        ("GET", "/diff/range", None, "dbt build"),
        ("GET", "/diff/suggest", None, "dbt build"),
        ("GET", f"/diffs/{NO_RUN}", None, "log-agent-diff run"),
        ("POST", "/diff", {"at": at, "save": False}, "dbt build"),
        ("POST", "/diff", {"suggested": 1}, "dbt build"),
        ("POST", "/runbooks/search", {"query": "x"}, "log-agent-explain index"),
        ("GET", "/runbooks/eval", None, "log-agent-explain index"),
        ("POST", "/explain/blk_1", None, "log-agent-detect train"),
    ):
        r = client.request(method, path, json=body)
        assert r.status_code == 404 and command in r.json()["detail"], f"{path}: {r.text}"
    # The two pages that collect everything still answer, with empty parts.
    assert client.get("/report").json()["run"] is None
    assert client.get("/overview").json()["ingestion"] is None


def test_values_the_database_cannot_hold_are_422(served, tmp_path):
    client = TestClient(create_app(served[0], dbt_target=tmp_path))
    huge = 10**20
    for method, path, body in (
        ("GET", "/blocks/%00", None),
        ("GET", "/explanations?target_id=%00", None),
        ("GET", f"/anomalies?offset={huge}", None),
        ("POST", "/diff", {"at": "0001-01-01 00:00"}),
        ("POST", "/diff", {"at": "9999-12-31 23:59"}),
    ):
        r = client.request(method, path, json=body)
        assert r.status_code == 422, f"{path} {body}: {r.status_code} {r.text}"


def test_explain_and_diff_when_the_model_works_and_when_not(served, tmp_path, fake_embed):
    s, ids = served
    works = TestClient(create_app(s, agent_factory=_agent(s, fake_embed), dbt_target=tmp_path))
    broken = TestClient(
        create_app(s, agent_factory=_agent(s, fake_embed, None), dbt_target=tmp_path)
    )
    answer = works.post(f"/explain/{FAILING}", params={"save": False}).json()
    assert answer["summary"] == ANSWER["summary"] and answer["explanation_id"] is None
    assert works.post("/explain/blk_0").status_code == 404  # never flagged
    assert works.post("/explain/not-a-uuid", params={"kind": "diff"}).status_code == 422
    # Without the model the rules answer, and the answer says so.
    fallback = broken.post(f"/explain/{FAILING}", params={"save": False}).json()
    assert fallback["source"] == "fallback" and fallback["problems"]

    body = {"at": "2008-11-09 20:42:30", "before_minutes": 5, "after_minutes": 1,
            "spike_ratio": 1.5, "min_count": 1, "save": False}  # fmt: skip
    made = works.post("/diff", json=body).json()
    assert made["deploy_at"] == "2008-11-09 20:42:00"  # whole minutes
    assert made["diff_id"] is None and made["summary"] == ANSWER["summary"]
    assert (made["error_lines_before"], made["error_lines_after"]) == (0, 2)
    assert len(made["changes"]) == 2
    quiet = broken.post("/diff", json=body).json()
    assert quiet["summary"] is None and len(quiet["changes"]) == 2  # the numbers still come
    plain = works.post("/diff", json=body | {"explain": False, "all_templates": True}).json()
    assert plain["explanation"] is None and len(plain["changes"]) == 8
    empty = works.post("/diff", json=body | {"at": "2008-11-09 20:36"})
    assert empty.status_code == 422 and "the before window has no log lines" in empty.text

    pick = {k: v for k, v in body.items() if k != "at"} | {
        "suggested": 1, "before_minutes": 2, "min_error_lines": 1, "explain": False,
    }  # fmt: skip
    chosen = works.post("/diff", json=pick).json()
    assert chosen["deploy_at"] == "2008-11-09 20:42:00" and chosen["time_source"] == "suggested"
    too_many = works.post("/diff", json=pick | {"suggested": 2})
    assert too_many.status_code == 422 and "there are 1 suggestions" in too_many.text
    assert [d["diff_id"] for d in works.get("/diffs").json()] == [ids["later_diff"], ids["diff"]]


def test_posted_lines_continue_the_source_and_wait_for_the_lock(ingest_schema, settings, tmp_path):
    conn, raw = ingest_schema
    client = TestClient(create_app(_settings(settings, raw), dbt_target=tmp_path))
    line = "081109 2036{:02d} 143 INFO dfs.DataNode: {}"

    def post(messages, **more):
        lines = [line.format(i, m) for i, m in enumerate(messages)]
        body = {"dataset": "HDFS_v1", "source": "app.log", "lines": lines} | more
        return client.post("/ingest", json=body)

    keys = ("first_line_no", "last_line_no", "rows_inserted", "lines_skipped", "templates_new",
            "templates_total")  # fmt: skip
    first = post(["Deleting block blk_1 file /a", "Starting periodic scan", "Starting up now ok"])
    assert [first.json()[k] for k in keys] == [1, 3, 3, 0, 3, 3]
    second = post(["Deleting block blk_2 file /b"])
    assert [second.json()[k] for k in keys] == [4, 4, 1, 0, 0, 3]
    again = post(["Deleting block blk_1 file /a", "x"], first_line_no=4)  # line 4 is stored
    assert [again.json()[k] for k in keys] == [4, 5, 1, 1, 1, 4]
    assert (again.json()["lines_seen"], again.json()["session_links_inserted"]) == (2, 0)
    assert first.json()["session_links_inserted"] == 1 and "dbt build" in first.json()["next"]
    own = post(["disk is full"], dataset="my-app").json()
    assert own["first_line_no"] == 1 and "HDFS_v1 and BGL only" in own["next"]
    with db.connect(settings.database_url) as other:
        assert db.try_ingest_lock(other)
        busy = post(["x"])
    assert busy.status_code == 409 and "another ingest is running" in busy.json()["detail"]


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
        got, ["detect train", "detect train", "dbt build", "log-agent-diff run"], strict=True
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
    assert "log-agent-explain index" in found["note"]
