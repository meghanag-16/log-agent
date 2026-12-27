"""With a small web server in the place of Langfuse and Confident AI, which reads the entries
as the real ones do: OpenTelemetry over HTTP."""

import gzip
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest
from fastapi.testclient import TestClient
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from emberwatch import checks, cli, tracing
from emberwatch.agent.investigate import Investigator
from emberwatch.agent.model import ModelUnavailable
from emberwatch.alerts import IncidentWatch
from emberwatch.api import answers
from emberwatch.api.app import create_app
from emberwatch.config import Settings
from emberwatch.memory import IncidentMemory
from emberwatch.sources import FileSource, SourceCache

LANGFUSE, CONFIDENT = "/langfuse/api/public/otel/v1/traces", "/confident/v1/traces"
LOG = [f"2026-01-31 10:{m:02d}:00 INFO request {m} served" for m in range(30)]
LOG += ["2026-01-31 10:30:00 ERROR connection to 10.1.2.3 refused"] * 3
SETTINGS = Settings("postgresql://127.0.0.1:1/none", "http://127.0.0.1:1", "m", "e")


@pytest.fixture
def services(monkeypatch, tmp_path):
    """The entries each service got, as (name, attributes, id of the step around it)."""
    got = {LANGFUSE: [], CONFIDENT: [], "headers": {}, "status": 200}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            request = ExportTraceServiceRequest.FromString(gzip.decompress(body))
            got["headers"][self.path] = {k.lower(): v for k, v in self.headers.items()}
            got[self.path] += [
                (s.name, {a.key: a.value.string_value for a in s.attributes}, s)
                for r in request.resource_spans for scope in r.scope_spans for s in scope.spans
            ]  # fmt: skip
            self.send_response(got["status"])
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    for name, value in {
        "LANGFUSE_PUBLIC_KEY": "pk", "LANGFUSE_SECRET_KEY": "sk",
        "LANGFUSE_BASE_URL": f"{base}/langfuse", "CONFIDENT_API_KEY": "confident_us_1",
        "CONFIDENT_OTEL_URL": f"{base}/confident", "EMBERWATCH_HOME": str(tmp_path / "home"),
    }.items():  # fmt: skip
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(tracing, "_recorders", {})
    yield got
    for provider in tracing._recorders.values():
        provider.shutdown()
    server.shutdown()


def names(entries):
    return [name for name, *_ in entries]


@pytest.fixture
def path(tmp_path):
    path = tmp_path / "app.log"
    path.write_text("\n".join(LOG))
    return path


def test_an_investigation_is_one_trace_in_both_services(services, path, tmp_path):
    def no_model(*args):
        raise ModelUnavailable("none")

    logs = SourceCache(SETTINGS, lambda name: path)
    logs.add(FileSource(path))
    memory = IncidentMemory(tmp_path / "memory.json")
    agent = Investigator(SETTINGS, logs=logs, generate=no_model, memory=memory)
    agent.investigate("app.log", 1)
    tracing.flush()
    for service in (LANGFUSE, CONFIDENT):
        entries = services[service]
        [(_, about, root)] = [e for e in entries if e[0] == "investigate"]
        assert not root.parent_span_id and "get_incident" in names(entries)
        assert {s.trace_id for *_, s in entries} == {root.trace_id}
        assert all(s.parent_span_id == root.span_id for *_, s in entries if s is not root)
        assert "refused" in str(entries) and "10.1.2.3" not in str(entries)
    assert about["langfuse.observation.type"] == about["confident.span.type"] == "agent"
    assert json.loads(about["confident.trace.input"])["log"] == "app.log"
    assert json.loads(about["confident.trace.output"])["likely_cause"]
    assert services["headers"][CONFIDENT]["x-confident-api-key"] == "confident_us_1"
    assert services["headers"][LANGFUSE]["authorization"].startswith("Basic ")


def test_what_is_done_on_the_dashboard_is_recorded(services, monkeypatch):
    kept = {"report": {"summary": "s"}, "model": "groq", "recorded": "2026-12-26",
            "checks": [{"check": "get_incident", "args": {}, "text": "found"}]}  # fmt: skip
    monkeypatch.setattr(answers, "recorded", lambda log_id, number: kept)
    with TestClient(create_app(SETTINGS)) as client:
        assert client.get("/logs/hdfs-sample").status_code == 200
        for _ in range(3):  # a page asks again with every change on it
            client.get("/logs/hdfs-sample/lines?text=mail bob@example.org password=hunter22")
        client.get("/logs/hdfs-sample/recorded/1")
        log_id = client.post("/logs?name=mine.log", content="\n".join(LOG)).json()["id"]
        client.get(f"/logs/{log_id}/incidents/1")
    for service in (LANGFUSE, CONFIDENT):
        entries = services[service]
        assert names(entries).count("open log") == 2 and names(entries).count("search") == 1
        assert {"play a recorded answer", "get_incident", "look at an incident"} <= {
            *names(entries)
        }
        assert "bob@example" not in str(entries) and "hunter22" not in str(entries)
        assert "10.1.2.3" not in str(entries)
        [opened] = [a for n, a, _ in entries if n == "open log" and "HDFS" in str(a)]
        assert json.loads(opened["langfuse.observation.output"])["n_lines"] == 2000


def test_a_new_incident_of_a_live_log_is_recorded_once(services, path):
    source = FileSource(path)
    watch = IncidentWatch("Kubernetes: shop", None)
    for _ in range(2):
        watch.update(source.incidents, source.patterns)
    tracing.flush()
    [(name, about, _)] = services[CONFIDENT]
    assert name == "new incident" and "refused" in about["confident.span.output"]
    assert "Kubernetes: shop" in about["confident.span.input"]


def test_commands_are_recorded_without_folders(services, path, capsys):
    assert cli.main(["analyze", str(path)]) == 0
    entries = services[LANGFUSE]
    [(_, about, root)] = [e for e in entries if e[0] == "emberwatch analyze"]
    assert about["langfuse.observation.input"] == "analyze app.log"
    assert [s.parent_span_id for n, _, s in entries if n == "open log"] == [root.span_id]
    cli.main(["usage"])  # shows numbers, does nothing to a log
    assert "emberwatch usage" not in names(entries)


def test_a_refused_key_is_told_and_costs_nothing(services, path, capsys, caplog):
    services["status"] = 401
    assert cli.main(["analyze", str(path)]) == 0 and "INCIDENT" in capsys.readouterr().out.upper()
    assert "Langfuse records nothing: the key is refused" in caplog.text
    out = checks.check_recording()
    assert [ok for ok, _ in out.values()] == [False, False] and "refused" in out["Confident AI"][1]
    services["status"] = 200
    out = checks.check_recording("emberwatch up")
    assert all(ok for ok, _ in out.values())
    # Pages to open in a browser, not the addresses that take the entries.
    assert out["Confident AI"][1].endswith("see https://app.confident-ai.com")
    assert out["Langfuse"][1].endswith(f"see {os.environ['LANGFUSE_BASE_URL']}")
    assert names(services[CONFIDENT])[-1] == "emberwatch up"


def test_the_region_of_the_account_is_found(monkeypatch):
    def get(url, **options):
        return httpx.Response(200 if url.startswith("https://us.") else 401)

    monkeypatch.setattr(httpx, "get", get)
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    assert tracing.langfuse_url() == "https://us.cloud.langfuse.com"
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://langfuse.example.org")
    assert tracing.langfuse_url() == "https://langfuse.example.org"
