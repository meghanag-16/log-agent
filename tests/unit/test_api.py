"""The API on example logs, uploads and live logs, with no database, no model and no cluster."""

import dataclasses
import gzip
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from emberwatch.api import answers
from emberwatch.api.app import create_app
from emberwatch.api.main import main
from emberwatch.config import load_settings

ROOT = Path(__file__).resolve().parents[2]
LOG = "".join(
    f"2026-12-19 10:{m:02d}:00 INFO order {m} paid by user a{m}@shop.example\n" for m in range(30)
) + "".join(f"2026-12-19 10:30:{s:02d} ERROR connection refused to 10.0.0.7\n" for s in range(20))


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.chdir(ROOT)  # the example logs are found from the project folder
    monkeypatch.setenv("EMBERWATCH_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("LOG_FILES_ROOT", str(tmp_path))
    monkeypatch.setenv("OLLAMA_DISABLED", "1")
    monkeypatch.setenv("OLLAMA_HOST", "http://127.0.0.1:9")
    for key in ("GROQ_API_KEY", "GEMINI_API_KEY", "OPENROUTER_API_KEY", "ALERT_WEBHOOK_URL"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(answers, "PATH", tmp_path / "answers.json")
    s = dataclasses.replace(
        load_settings(),
        database_url="postgresql://x:y@127.0.0.1:1/none",
        readonly_database_url=None,
    )
    with TestClient(create_app(s)) as c:
        yield c


def _upload(client, data=None, name="shop.log", status=201):
    r = client.post("/logs", params={"name": name}, content=LOG if data is None else data)
    assert r.status_code == status, r.text
    return r.json().get("id")


def test_an_uploaded_log_is_analysed_masked_and_not_listed(client):
    for data, name in ((LOG.encode(), "../../shop.log"), (gzip.compress(LOG.encode()), "s.log.gz")):
        log = f"/logs/{_upload(client, data, name)}"
        info = client.get(log).json()
        assert (info["n_lines"], info["n_errors"]) == (50, 20)
        assert info["errors_by_layer"] == {"application": 20}
        found = client.get(f"{log}/incidents").json()
        assert found["total"] == 1 and found["incidents"][0]["n_errors"] == 20
        times = client.get(f"{log}/timeline").json()["points"]
        assert sum(p["n_errors"] for p in times) == 20 and sum(p["n_lines"] for p in times) == 50
        lines = client.get(f"{log}/lines", params={"incident": 1, "errors_only": True}).json()
        assert len(lines) == 20
        [first] = client.get(f"{log}/lines", params={"limit": 1}).json()
        assert "shop.example" not in first["text"]
        # Machines of an incident are for the screen, so this one answer has the real address.
        detail = client.get(f"{log}/incidents/1").json()
        assert detail["affected"]["machines"] == [["10.0.0.7", 20]]
        assert "10.0.0.7" not in str(detail["error_patterns"])
    assert "shop.log" not in client.get("/logs").text


def test_uploads_that_cannot_be_read_are_refused(client, monkeypatch):
    _upload(client, b"", status=422)
    _upload(client, b"not gzip", "a.gz", status=422)
    _upload(client, gzip.compress(LOG.encode())[:-20], "cut.gz", status=422)
    monkeypatch.setenv("UPLOAD_MAX_MB", "1")
    with TestClient(create_app(load_settings())) as small:
        _upload(small, b"x" * (1024**2 + 1), status=413)


def test_the_report_is_written_by_rules_without_a_model_and_the_fix_is_remembered(client):
    log = f"/logs/{_upload(client)}"
    a = client.post(f"{log}/investigate", json={"incident": 1}).json()
    assert a["model"] is None and a["notes"] and a["checks"]
    assert "10.0.0.7" not in str(a) and "connection refused to <IP>" in a["markdown"]
    body = {"problem_id": a["problem_id"], "text": "restarted the database"}
    assert client.post("/fixes", json=body).json()["fix"] == "restarted the database"
    again = client.post(f"/logs/{_upload(client)}/investigate", json={"incident": 1}).json()
    assert "restarted the database" in str(again["checks"])
    unknown = {"problem_id": "0" * 12, "text": "x"}
    assert client.post("/fixes", json=unknown).status_code == 404


def test_a_recorded_answer_replaces_the_rules_for_an_example_only(client):
    url = "/logs/hdfs-sample/investigate"
    first = client.post(url, json={"incident": 1}).json()
    assert client.get("/logs/hdfs-sample/recorded/1").status_code == 404
    answers.record("hdfs-sample", 1, first | {"model": "groq:some-model"})
    kept = client.post(url, json={"incident": 1}).json()
    assert kept["model"] == "groq:some-model" and kept["recorded"] and kept["why_recorded"]
    assert client.get("/logs/hdfs-sample/recorded/1").json()["model"] == "groq:some-model"


def test_one_line_of_an_example_step_by_step(client):
    s = client.get("/logs/hdfs-sample/steps/5").json()
    raw = (ROOT / "demo/HDFS_sample.log").read_text().splitlines()[4]
    assert s["raw"] == raw and s["message"] in raw and s["layer"] == "database and storage"
    assert "blk_" in s["raw"] and "blk_" not in s["masked"] and "<BLOCK_ID>" in s["pattern"]
    assert client.get("/logs/hdfs-sample/steps/9999").status_code == 404
    # Raw lines of a private log are never given out.
    assert client.get(f"/logs/{_upload(client)}/steps/1").status_code == 422


def test_a_file_is_followed_until_it_is_stopped(client, tmp_path):
    path = tmp_path / "live.log"
    path.write_text("")
    outside = client.post("/live", json={"kind": "file", "target": "/etc/hosts"})
    assert outside.status_code == 422
    log_id = client.post("/live", json={"kind": "file", "target": "live.log"}).json()["id"]
    time.sleep(0.5)  # it reads what is added from now on
    with path.open("a") as fh:
        fh.write(LOG)

    def state(done):
        for _ in range(60):
            info = client.get(f"/logs/{log_id}").json()
            if done(info):
                return info
            time.sleep(0.1)
        raise AssertionError(info)

    info = state(lambda i: i["n_lines"] == 50 and i["live"]["alerts"])
    [alert] = info["live"]["alerts"]
    assert "connection refused to <IP>" in alert["template"]
    assert client.delete(f"/live/{log_id}").status_code == 200
    state(lambda i: not i["live"]["running"])
    assert client.get(f"/logs/{log_id}/incidents").json()["total"] == 1  # still there to look at


def test_an_example_is_replayed_without_alerts(client, monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "http://127.0.0.1:9/hook")
    made = client.post("/live", json={"kind": "replay", "target": "hdfs-sample"}).json()
    for _ in range(80):
        info = client.get(f"/logs/{made['id']}").json()
        if info["n_lines"]:
            break
        time.sleep(0.1)
    assert info["n_lines"] and info["live"]["notes"] == []


@pytest.mark.parametrize(
    ("method", "path", "body", "status"),
    [
        ("GET", "/logs/nothing", None, 404),
        ("GET", "/logs/..%2Fetc%2Fhosts", None, 404),
        ("GET", "/logs/hdfs-sample/incidents/999", None, 404),
        ("GET", "/logs/hdfs-sample/lines?limit=0", None, 422),
        ("GET", "/logs/hdfs-sample/compare?at=yesterday", None, 422),
        ("GET", "/logs/BGL", None, 503),
        ("POST", "/live", {"kind": "kubernetes", "target": "Not A Name"}, 422),
        ("POST", "/live", {"kind": "replay", "target": "nothing"}, 404),
        ("DELETE", "/live/nothing", None, 404),
        ("POST", "/demo/faults/nothing", None, 422),
        ("POST", "/logs/hdfs-sample/ask", {"question": ""}, 422),
    ],
)
def test_wrong_requests_say_what_is_wrong(client, monkeypatch, method, path, body, status):
    monkeypatch.setattr("shutil.which", lambda name: f"/bin/{name}")  # kubectl is never started
    r = client.request(method, path, json=body)
    assert (r.status_code, bool(r.json()["detail"])) == (status, True), r.text


def test_other_websites_are_refused(client):
    own = client.get("/logs", headers={"origin": "http://testserver"})
    other = client.get("/logs", headers={"origin": "https://example.com"})
    assert (own.status_code, other.status_code) == (200, 403)


def test_with_a_token_every_request_has_to_send_it(monkeypatch):
    monkeypatch.setenv("API_TOKEN", "long-secret")
    with TestClient(create_app(load_settings())) as api:
        for headers in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": "long-secret"}):
            assert api.get("/logs", headers=headers).status_code == 401
        good = {"Authorization": "Bearer long-secret", "Host": "logs.example.org"}
        assert api.get("/logs", headers=good).status_code == 200


def test_the_network_needs_a_token_and_other_names_are_refused(client, monkeypatch):
    monkeypatch.setenv("API_HOST", "0.0.0.0")
    monkeypatch.delenv("API_TOKEN", raising=False)
    with pytest.raises(ValueError, match="set API_TOKEN"):
        main([])
    # A website that points its own name at this machine.
    assert client.get("/logs", headers={"Host": "evil.example.org"}).status_code == 403
    for host in ("localhost:8000", "127.0.0.1:8000", "[::1]:8000"):
        assert client.get("/logs", headers={"Host": host}).status_code == 200


def test_an_upload_may_not_unpack_to_far_more_than_the_limit(monkeypatch):
    monkeypatch.setenv("UPLOAD_MAX_MB", "1")
    with TestClient(create_app(load_settings())) as small:
        _upload(small, gzip.compress(b"x" * (6 * 1024**2)), "bomb.gz", status=422)


def test_a_followed_file_knows_its_earlier_errors(client, tmp_path):
    path = tmp_path / "old.log"
    path.write_text(LOG)
    log_id = client.post("/live", json={"kind": "file", "target": "old.log"}).json()["id"]
    for _ in range(60):
        info = client.get(f"/logs/{log_id}").json()
        if info["live"]["notes"]:
            break
        time.sleep(0.1)
    assert info["n_lines"] == 0 and "50 lines before" in info["live"]["notes"][0]
