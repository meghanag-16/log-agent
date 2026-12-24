"""The log-agent command: analyse a file, watch a program or a file, remember problems."""

import json
import queue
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
