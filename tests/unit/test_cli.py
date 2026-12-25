"""The log-agent command: analyse a file, watch a program or a file, remember problems."""

import json
import queue
import re
import socket
import sys
import threading
import time

import pytest

from log_agent import cli
from log_agent.memory import IncidentMemory
from log_agent.pipeline.analysis import analyse

ERROR = "2026-12-19 10:00:0{} ERROR connection refused to 10.0.0.{}"


@pytest.fixture(autouse=True)
def _home(tmp_path, monkeypatch):
    monkeypatch.setenv("LOG_AGENT_HOME", str(tmp_path / "home"))


def _log(path, day=19, n=2):
    lines = [ERROR.format(i, i).replace("-19 ", f"-{day} ") for i in range(n)]
    path.write_text("\n".join(lines) + "\n")
    return str(path)


def test_problem_is_remembered_with_its_fix(tmp_path, capsys):
    log = _log(tmp_path / "a.log")
    assert cli.main(["analyze", log]) == 0
    out = capsys.readouterr().out
    assert "a.log:1: ERROR: connection refused to <IP>" in out and "seen" not in out
    cli.main(["analyze", log])  # the same log again is not a second sighting
    assert "seen" not in capsys.readouterr().out
    cli.main(["analyze", log, "--json"])
    doc = json.loads(capsys.readouterr().out)
    fingerprint = doc["patterns"][0]["fingerprint"]
    assert cli.main(["fixed", fingerprint, "restarted the database"]) == 0
    capsys.readouterr()
    cli.main(["analyze", _log(tmp_path / "b.log", day=20)])
    out = capsys.readouterr().out
    assert "seen 1 time(s) before, last in a.log (2026-12-19 10:00:00)" in out
    assert "fixed before by: restarted the database" in out
    assert cli.main(["fixed", "unknown", "x"]) == 2


def test_no_memory_and_missing_file(tmp_path, capsys):
    cli.main(["analyze", _log(tmp_path / "a.log"), "--no-memory"])
    assert not (tmp_path / "home" / "incidents.json").exists()
    assert cli.main(["analyze", str(tmp_path / "none.log")]) == 2
    assert "not a file" in capsys.readouterr().err


def test_damaged_memory_is_kept_aside(tmp_path, capsys):
    path = tmp_path / "incidents.json"
    path.write_text('{"abc": ')
    assert IncidentMemory(path).entries == {}
    assert (tmp_path / "incidents.damaged.json").exists()
    assert "damaged" in capsys.readouterr().err


def test_watch_a_program(capfd):
    code = (
        "import sys; print('starting'); t = '2026-12-19 10:00:00'; "
        "[print(t, 'INFO ready', file=sys.stderr) for _ in range(9)]; "
        "print(t, 'ERROR disk is full', file=sys.stderr); int('x')"
    )
    status = cli.main(["watch", "--quiet", "0.2", "--", sys.executable, "-c", code])
    out, err = capfd.readouterr()
    assert status == 1 and "starting" in out  # the program's exit code and output
    assert "ERROR: disk is full" in err
    assert "ValueError: invalid literal" in err and "thrown at <string>:1" in err
    assert "2 error lines in 2 patterns" in err


def test_watch_needs_one_source(capsys):
    assert cli.main(["watch"]) == 2
    assert cli.main(["watch", "--", "no-such-program-xyz"]) == 2


def test_error_is_reported_once_while_the_stream_goes_on():
    q, seen = queue.Queue(), []
    t = threading.Thread(
        target=cli.watch, args=(q, 1, seen.append), kwargs={"quiet": 0.1}, daemon=True
    )
    t.start()
    for i in range(3):
        q.put(ERROR.format(i, i))
        time.sleep(0.3)
    assert len(seen) == 1  # reported before the stream ended, and not again
    q.put(None)
    t.join(5)
    assert not t.is_alive() and len(seen) == 1


def test_follow_reads_new_lines_whole_and_survives_rotation(tmp_path):
    path = tmp_path / "live.log"
    path.write_text("old line that must not be read\n")
    q, stop = queue.Queue(), threading.Event()
    t = threading.Thread(target=cli._follow, args=(path, q, stop), daemon=True)
    t.start()
    time.sleep(0.4)
    with path.open("a") as fh:
        fh.write("half")
        fh.flush()
        time.sleep(0.4)
        assert q.empty()
        fh.write(" line\n")
    assert q.get(timeout=3) == "half line"
    path.write_text("new\n")  # rotated
    assert q.get(timeout=3) == "new"
    stop.set()
    t.join(3)
    assert not t.is_alive()


def test_memory_without_times_or_an_earlier_sighting(tmp_path):
    """A log without times is recognised by its first error line; a noted fix is shown even
    when the same log is all that was seen; the fix survives a new start."""
    path = tmp_path / "incidents.json"
    errors = analyse(["job started", "job failed"]).errors
    assert IncidentMemory(path).record(errors, "a.log") == {}
    memory = IncidentMemory(path)
    assert memory.record(errors, "a.log") == {}  # the same line of the same log
    fp = errors[0].fingerprint
    memory.set_fix(fp, " restart the job ")
    again = IncidentMemory(path).record(errors, "a.log")
    assert again[fp] == {"times_before": 0, "last": None, "fix": "restart the job"}
    other = IncidentMemory(path).record(errors, "b.log")[fp]
    assert other["times_before"] == 1 and other["last"]["source"] == "a.log"
    path.write_text("[1, 2]")  # valid JSON of the wrong kind
    assert IncidentMemory(path).entries == {} and not path.exists()


def test_parts_of_one_file_are_one_sighting(tmp_path, capsys):
    """--last reads another part of the same file: its first error has another time (or line),
    but nothing new happened. Errors at another time in that file are a new sighting."""
    timed = [f"2005-12-0{d} 10:00:00 ERROR Link has been severed" for d in range(1, 7)]
    path = tmp_path / "app.log"
    path.write_text("\n".join(timed) + "\n")
    fp = analyse(timed).errors[0].fingerprint
    for part in (["--last", "3"], ["--last", "2"], []):  # the end, less of it, the whole file
        cli.main(["analyze", str(path), *part])
        assert "seen" not in capsys.readouterr().out, part
    entry = IncidentMemory().entries[fp]
    assert entry["times_seen"] == 1 and len(entry["seen"]) == 1
    assert (entry["seen"][0]["first"], entry["seen"][0]["last"], entry["seen"][0]["lines"]) == (
        "2005-12-01 10:00:00", "2005-12-06 10:00:00", 6,
    )  # fmt: skip
    # The log went on: the new part begins where the last one ended.
    IncidentMemory().record(analyse([timed[-1], timed[-1].replace("-06", "-07")]).errors, "app.log")
    assert IncidentMemory().entries[fp]["times_seen"] == 1
    path.write_text("2005-12-09 10:00:00 ERROR Link has been severed\n")
    cli.main(["analyze", str(path)])
    assert "seen 1 time(s) before, last in app.log (2005-12-01" in capsys.readouterr().out

    memory = IncidentMemory(tmp_path / "untimed.json")
    lines = ["job failed", "ok", "job failed", "job failed"]
    assert memory.record(analyse(lines).errors, "job.log") == {}
    assert memory.record(analyse(lines[2:], first_line=3).errors, "job.log") == {}
    rerun = memory.record(analyse(["ok", *lines, "ok", "job failed"]).errors, "job.log")
    assert [k["times_before"] for k in rerun.values()] == [1]  # other lines: another run


def test_memory_written_before_is_read_and_its_double_count_removed(tmp_path):
    """Sightings used to be known by their first time only, so two parts of one file
    counted twice. Reading the file again puts that right and keeps the fix."""
    lines = [f"2005-12-0{d} 10:00:00 ERROR Link has been severed" for d in range(1, 7)]
    errors = analyse(lines).errors
    old = [
        {"key": f"{src}|2005-12-0{d} 10:00:00", "source": src, "when": f"2005-12-0{d} 10:00:00",
         "lines": n}
        for src, d, n in (("a.log", 2, 5), ("b.log", 3, 1), ("a.log", 4, 3))
    ]  # fmt: skip
    entry = {"pattern": "x", "times_seen": 3, "fix": "replaced the cable", "seen": old}
    path = tmp_path / "incidents.json"
    path.write_text(json.dumps({errors[0].fingerprint: entry}))
    known = IncidentMemory(path).record(errors, "a.log")[errors[0].fingerprint]
    assert known["times_before"] == 1 and known["last"]["source"] == "b.log"
    assert known["fix"] == "replaced the cable"
    after = IncidentMemory(path).entries[errors[0].fingerprint]
    assert after["times_seen"] == 2 and [s["source"] for s in after["seen"]] == ["b.log", "a.log"]


def test_two_patterns_with_the_same_words_are_one_problem(tmp_path):
    """They differ only in how many values they hold, and share an id."""
    lines = [
        "2005-12-01 10:00:00 ERROR parity error 7",
        "2005-12-02 10:00:00 ERROR parity error 7 9",
    ]
    errors = analyse(lines).errors
    assert len(errors) == 2 and errors[0].fingerprint == errors[1].fingerprint
    memory = IncidentMemory(tmp_path / "incidents.json")
    assert memory.record(errors, "a.log") == {}
    assert memory.entries[errors[0].fingerprint]["times_seen"] == 1


API_WITHOUT_DATABASE = """
import os, threading, time, urllib.error, urllib.request
from log_agent.api.main import main
threading.Thread(target=main, daemon=True).start()
url = f"http://127.0.0.1:{os.environ['API_PORT']}/ingest/status"
for _ in range(100):
    try:
        urllib.request.urlopen(url, timeout=30)
    except urllib.error.HTTPError as exc:
        print("the API answered", exc.code, flush=True)
        break
    except OSError:
        time.sleep(0.2)  # not listening yet
"""


def test_watch_reports_a_failed_request_to_the_own_api(capfd, monkeypatch):
    """The real API, started under watch with no database behind it, answers 503. Its web
    server logs that line as INFO; watch must report it all the same."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        monkeypatch.setenv("API_PORT", str(s.getsockname()[1]))
    monkeypatch.setenv("API_HOST", "127.0.0.1")
    monkeypatch.setenv("DATABASE_URL", "postgresql://x:y@127.0.0.1:1/none")
    monkeypatch.setenv("READONLY_DATABASE_URL", "")
    monkeypatch.setenv("READONLY_PASSWORD", "")
    code = API_WITHOUT_DATABASE
    assert cli.main(["watch", "--quiet", "0.3", "--", sys.executable, "-c", code]) == 0
    out, err = capfd.readouterr()
    assert "the API answered 503" in out
    assert '"GET /ingest/status HTTP/1.1" 503' in err and "ERROR" in err
    assert "1 error lines in 1 patterns" in err


def test_a_burst_is_counted_in_full_before_it_is_reported():
    q, counts = queue.Queue(), []
    for i in range(8):
        q.put(ERROR.format(i, i))
    t = threading.Thread(
        target=cli.watch,
        args=(q, 1, lambda p: counts.append(p.n_errors)),
        kwargs={"quiet": 0.1},
        daemon=True,
    )
    t.start()
    time.sleep(0.6)
    q.put(None)
    t.join(5)
    assert counts == [8]


def test_incidents_questions_and_comparisons_from_the_command_line(tmp_path, capsys, monkeypatch):
    """The whole way of a log through every command, with no model to ask."""
    monkeypatch.setenv("OLLAMA_DISABLED", "1")
    monkeypatch.setenv("OLLAMA_HOST", "http://127.0.0.1:9")
    monkeypatch.setenv("DATABASE_URL", "postgresql://x@127.0.0.1:9/x?connect_timeout=1")
    for key in ("GROQ_API_KEY", "GEMINI_API_KEY", "OPENROUTER_API_KEY", "READONLY_PASSWORD"):
        monkeypatch.delenv(key, raising=False)
    path = tmp_path / "BGL.log"
    line = "- 1 2005.06.03 R02-M1 2005-06-03-15.{:02d}.01.000000 R02-M1 RAS KERNEL {} {}\n"
    path.write_text(
        "".join(line.format(m, "INFO", "job started") for m in range(40))
        + line.format(40, "FATAL", "machine check interrupt")
    )

    def run(*args):
        assert cli.main([str(a) for a in args]) == 0
        return capsys.readouterr().out

    text = run("analyze", path)
    assert "1 incident(s): 1 high" in text and "1 FATAL, 1 new" in text
    [incident] = json.loads(run("analyze", path, "--json"))["incidents"]
    assert incident["start"] == "2005-06-03 15:40:00"
    text = run("investigate", path)
    assert "rules, because no model" in text and "*E1 get_incident" in text
    problem = re.search(r"log-agent fixed (\w+)", text)[1]
    run("fixed", problem, "replaced the node card")
    assert "fixed before by: replaced the node card" in run("investigate", path)
    assert json.loads(run("ask", path, "any machine check?", "--json"))["source"] == "fallback"
    text = run("compare", path, "--at", "2005-06-03 15:40", "--minutes", 30)
    assert "30 -> 1 lines" in text and "new" in text and "machine check interrupt" in text
    # One minute unlike all others is reported although no line in it is an error.
    calm = [line.format(m, "INFO", "job started") for m in range(60)] * 5
    calm += [line.format(30, "INFO", f"{w} finished") for w in ("scan", "copy", "boot")] * 900
    path.write_text("".join(sorted(calm)))
    text = run("analyze", path)
    assert "No error lines found." in text and "1 incident(s): 1 low" in text
    for bad in (
        ["investigate", path, "--incident", 5],
        ["investigate", tmp_path / "nothing.log"],
        ["compare", path, "--at", "yesterday"],
        ["analyze", "BGL"],  # a stored log without a database
    ):
        assert cli.main([str(a) for a in bad]) == 1
        assert capsys.readouterr().err.startswith("log-agent: ")
