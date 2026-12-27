"""One command for everything: what it starts, and what it does when a part cannot start."""

import re
import signal
import socket
import threading
import time

import pytest

from emberwatch import cli, demo, down, up
from emberwatch.evals import cli as evals
from emberwatch.kubernetes import KubectlError


def _port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(autouse=True)
def _alone(tmp_path, monkeypatch):
    monkeypatch.setenv("EMBERWATCH_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("EMBERWATCH_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setenv("OLLAMA_HOST", "http://127.0.0.1:9")
    for name in ("GROQ_API_KEY", "GEMINI_API_KEY", "OPENROUTER_API_KEY", "API_TOKEN"):
        monkeypatch.delenv(name, raising=False)


def test_env_is_made_once_with_passwords_of_its_own(tmp_path):
    assert up.create_env() and not up.create_env()
    text = (tmp_path / ".env").read_text()
    found = re.findall(r"(?m)^(?:POSTGRES|READONLY)_PASSWORD=(.+)$", text)
    assert len(set(found)) == 2 and min(map(len, found)) >= 20
    assert "POSTGRES_PORT=5433" in text


def test_both_programs_start_the_rest_is_explained_and_an_end_is_noticed(monkeypatch, capsys):
    """Without Docker and without a cluster the pages still run. When one program dies, the
    command says why and stops the other one."""
    monkeypatch.setenv("API_PORT", str(_port()))
    monkeypatch.setenv("DASHBOARD_PORT", str(_port()))
    monkeypatch.setattr(up, "start_containers", lambda: "Docker is not running")

    def no_cluster(*args):
        raise KubectlError("kubectl is not installed or not on the PATH")

    monkeypatch.setattr(up, "kubectl", no_cluster)
    started, out, code = [], [], []
    program = up.Program

    def remember(*args, **kwargs):
        started.append(program(*args, **kwargs))
        return started[-1]

    monkeypatch.setattr(up, "Program", remember)
    monkeypatch.setattr(signal, "signal", lambda *a: None)  # refused outside the main thread
    t = threading.Thread(target=lambda: code.append(cli.main(["up", "--no-browser"])))
    t.start()
    for _ in range(600):
        out.append(capsys.readouterr().out)
        if "is up" in "".join(out) or not t.is_alive():
            break
        time.sleep(0.1)
    time.sleep(0.3)
    text = "".join(out) + capsys.readouterr().out
    assert "stored logs    off: Docker is not running" in text
    assert "live shop      off: kubectl is not installed" in text
    assert "no model, so reports are written by rules" in text
    assert [p.process.poll() for p in started] == [None, None]
    started[0].process.kill()
    t.join(15)
    assert code == [1] and "the api ended" in capsys.readouterr().err
    assert started[1].process.poll() is not None


def test_a_second_ctrl_c_does_not_leave_a_program_running(monkeypatch):
    class Slow:
        """Ends only when waited for, and Ctrl+C is pressed again just then."""

        def __init__(self, *args, env):
            self.process, self.ended = self, False
            programs.append(self)

        def poll(self):
            return 0 if self.ended else None

        def check(self):
            signal.raise_signal(signal.SIGINT)

        def wait_for(self, url):
            pass

        def terminate(self):
            self.asked = True

        def wait(self, seconds):
            signal.raise_signal(signal.SIGINT)
            self.ended = self.asked

    programs = []
    before = signal.getsignal(signal.SIGINT)
    monkeypatch.setattr(up, "Program", Slow)
    monkeypatch.setattr(up, "_free", lambda port: True)
    monkeypatch.setattr(up, "_start_the_rest", lambda args: {})
    assert up.main(["--no-browser"]) == 0
    assert [p.ended for p in programs] == [True, True]
    assert signal.getsignal(signal.SIGINT) is before


def test_a_port_in_use_is_told_before_anything_starts(monkeypatch, capsys):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen()
        monkeypatch.setenv("API_PORT", str(s.getsockname()[1]))
        monkeypatch.setattr(up, "Program", lambda *a, **k: pytest.fail("started"))
        assert cli.main(["up"]) == 1
    assert "is in use" in capsys.readouterr().err


def test_the_shop_starts_on_a_local_cluster_only(monkeypatch):
    answers = {"config": "production-eu\n", "get": "namespace/default\nnamespace/shop\n"}
    done = []
    monkeypatch.setattr(up, "kubectl", lambda *a: answers[a[0]])
    monkeypatch.setattr(demo, "repair_shop", lambda: done.append("repaired"))
    monkeypatch.setattr(demo, "start_shop", lambda: done.append("started"))
    assert "production-eu" in up.start_shop() and done == []
    answers["config"] = "docker-desktop\n"
    assert up.start_shop() is None and done == ["repaired"]  # it was there already
    answers["get"] = "namespace/default\nnamespace/workshop\n"
    assert up.start_shop() is None and done == ["repaired", "started"]


def test_down_goes_on_without_a_shop(monkeypatch, capsys):
    def no_shop():
        raise KubectlError("not found")

    calls = []
    monkeypatch.setattr(demo, "stop_shop", no_shop)
    monkeypatch.setattr(up, "docker", lambda *a: calls.append(a))
    assert down.main([]) == 0 and calls == [("compose", "stop")]
    assert "nothing to remove" in capsys.readouterr().out


def test_all_scores_skip_what_is_missing_and_fail_below_the_limit(monkeypatch, capsys):
    results = {"accuracy": OSError("no network"), "train": RuntimeError("run dbt build first")}
    ran = []

    class Module:
        @staticmethod
        def main(command):
            ran.append(command[0])
            if isinstance(r := results.get(command[0], 0), Exception):
                raise r
            return r

    monkeypatch.setattr(evals.importlib, "import_module", lambda name: Module)
    assert evals.main(["all"]) == 0
    out = capsys.readouterr().out
    assert ran == ["incidents", "accuracy", "train", "windows", "eval", "reports"]
    assert "skipped: no network" in out and "4 of 6 scores measured" in out
    results["incidents"] = 1
    assert evals.main(["all"]) == 1 and "FAILED: Incidents on BGL" in capsys.readouterr().out
