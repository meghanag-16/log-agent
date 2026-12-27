"""Start everything with one command and open the dashboard:  uv run emberwatch up

  1. .env with random passwords, when there is none
  2. the API and the dashboard, which opens in the browser
  3. PostgreSQL and Ollama in Docker, with the reader role and the runbook index
  4. the demo shop, when kubectl points at a local cluster

Only the first two are needed for the example logs, uploads and live files. What cannot start is
named with the reason, and the rest runs without it. Ctrl+C stops the API and the dashboard;
emberwatch down stops the shop and the containers. Stored data is kept.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import secrets
import signal
import socket
import subprocess
import sys
import time
import webbrowser
from collections import deque
from contextlib import redirect_stdout

import httpx
import psycopg

from emberwatch import checks, demo
from emberwatch.config import Settings, load_settings, number
from emberwatch.kubernetes import KubectlError, kubectl
from emberwatch.state import PROJECT, env_file, load_config_env, state_dir

START_SECONDS = 90  # the first start on a slow disk


def create_env() -> bool:
    """.env from .env.example, with passwords of its own."""
    path, example = env_file(), PROJECT / ".env.example"
    if path.exists() or not example.is_file():
        return False
    text = example.read_text(encoding="utf-8")
    for name in ("POSTGRES_PASSWORD", "READONLY_PASSWORD"):
        text = re.sub(rf"(?m)^{name}=.*$", f"{name}={secrets.token_urlsafe(18)}", text)
    path.write_text(text, encoding="utf-8")
    return True


# --- Docker and what lives in it ----------------------------------------------------------


def docker(*args: str, quiet: bool = False) -> str | None:
    """Runs docker in the project folder; the reason when it did not work."""
    try:
        r = subprocess.run(
            ["docker", *args], cwd=PROJECT, text=True, encoding="utf-8", errors="replace",
            stdout=subprocess.DEVNULL if quiet else None, stderr=subprocess.PIPE if quiet else None,
        )  # fmt: skip
    except FileNotFoundError:
        return "Docker is not installed"
    if r.returncode == 0:
        return None
    last = (r.stderr or "").strip().splitlines()[-1:]
    return last[0][:200] if last else f"docker {args[0]} failed, see above"


def start_containers() -> str | None:
    if docker("info", quiet=True):
        return "Docker is not running"
    return docker("compose", "up", "-d", "--wait", "--wait-timeout", "180")


def pull_models(s: Settings) -> str | None:
    """Downloads the local models that are missing; the reason when that did not work."""
    ok, text = checks.check_ollama(s)
    if ok:
        print(text)
        return None
    if "not pulled" not in text:
        return text
    for model in text.rpartition(": ")[2].split(", "):
        print(f"pulling {model}...", flush=True)
        try:
            with httpx.stream(
                "POST", f"{s.ollama_host}/api/pull", json={"model": model}, timeout=600
            ) as r:
                last = deque(r.iter_lines(), maxlen=1)
            result = json.loads(last[0]) if last else {}
        except (httpx.HTTPError, ValueError) as exc:
            return f"{model}: {type(exc).__name__}: {exc}"
        if result.get("status") != "success":  # Ollama reports a failure in the last line
            return f"{model}: {result.get('error') or 'the download broke off'}"
    return None


def prepare_agent(s: Settings) -> list[str]:
    """The reader role and the runbook index, which both skip what is already there. Returns
    what did not work."""
    from emberwatch.agent import cli as agent
    from emberwatch.guardrails import cli as guard

    failed = []
    steps = [("runbook index", agent, ["index"])]
    if os.getenv("READONLY_PASSWORD"):
        steps.insert(0, ("reader role", guard, ["reader-role"]))
    for name, module, command in steps:
        said = io.StringIO()
        try:
            with redirect_stdout(said):
                code = module.main(command)
        except (LookupError, ValueError, RuntimeError, OSError, psycopg.Error) as exc:
            failed.append(f"{name}: {exc}")
        else:
            if code:
                failed.append(f"{name}: {(said.getvalue().strip().splitlines() or ['failed'])[-1]}")
    return failed


def start_shop() -> str | None:
    """The demo shop, unbroken; the reason when there is no place for it."""
    try:
        context = kubectl("config", "current-context").strip()
        if not (context in demo.LOCAL or context.startswith("kind-")):
            return f"the current cluster is {context}, and the shop starts only on a local one"
        there = kubectl("get", "namespaces", "-o", "name").split()
        if f"namespace/{demo.NAMESPACE}" in there:
            demo.repair_shop()
        else:
            demo.start_shop()
    except KubectlError as exc:
        return str(exc)
    return None


# --- the two programs ---------------------------------------------------------------------


def _free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", port)) != 0


class Program:
    """A command of Emberwatch in a process of its own, with its output in a file."""

    def __init__(self, name: str, *args: str, env: dict[str, str]) -> None:
        self.name = name
        self.log = state_dir() / "logs" / f"{name}.log"
        self.log.parent.mkdir(parents=True, exist_ok=True)
        with self.log.open("w", encoding="utf-8") as out:
            self.process = subprocess.Popen(
                [sys.executable, "-m", "emberwatch.cli", name, *args],
                stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                env=os.environ | env,
            )  # fmt: skip

    def check(self) -> None:
        if self.process.poll() is not None:
            tail = self.log.read_text(encoding="utf-8", errors="replace").splitlines()[-15:]
            raise RuntimeError(f"the {self.name} ended:\n" + "\n".join(tail))

    def wait_for(self, url: str) -> None:
        end = time.monotonic() + START_SECONDS
        while True:
            self.check()
            try:
                httpx.get(url, timeout=2)
                return
            except httpx.HTTPError:
                if time.monotonic() >= end:
                    raise RuntimeError(
                        f"the {self.name} did not answer within {START_SECONDS} s; see {self.log}"
                    ) from None
                time.sleep(0.3)


def stop(programs: list[Program]) -> None:
    """Ends all of them."""
    for program in programs:
        if program.process.poll() is None:
            program.process.terminate()
    for program in programs:
        try:
            program.process.wait(10)
        except subprocess.TimeoutExpired:
            program.process.kill()


def _interrupt(*_) -> None:
    """Only the first Ctrl+C counts: another one while stopping would leave a program running."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    raise KeyboardInterrupt


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="emberwatch up", description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )  # fmt: skip
    p.add_argument("--no-docker", action="store_true", help="leave PostgreSQL and Ollama alone")
    p.add_argument("--no-shop", action="store_true", help="do not start the demo shop")
    p.add_argument("--no-browser", action="store_true", help="do not open the dashboard")
    args = p.parse_args(argv)
    if create_env():
        print(f"created {env_file()} with new passwords")
        load_config_env()
    port, dashboard = number("API_PORT", "8000"), number("DASHBOARD_PORT", "8501")
    for what, taken in (("API", port), ("dashboard", dashboard)):
        if not _free(taken):
            raise RuntimeError(f"port {taken} of the {what} is in use; is Emberwatch up already?")
    api_url, page = f"http://127.0.0.1:{port}", f"http://localhost:{dashboard}"
    programs: list[Program] = []
    before = signal.signal(signal.SIGINT, _interrupt)
    try:
        programs.append(Program("api", env={}))
        options = ("--server.headless=true", f"--server.port={dashboard}")
        programs.append(Program("dashboard", *options, env={"API_URL": api_url}))
        print("starting the API and the dashboard...", flush=True)
        programs[0].wait_for(f"{api_url}/docs")
        programs[1].wait_for(f"http://127.0.0.1:{dashboard}/_stcore/health")
        print(f"dashboard: {page}", flush=True)
        if not args.no_browser:
            webbrowser.open(page)
        state = _start_the_rest(args)
        print(f"\nEmberwatch is up: {page}")
        for name, text in state.items():
            print(f"  {name:<14} {text}")
        print("Ctrl+C stops the API and the dashboard, emberwatch down the rest.", flush=True)
        while True:
            for program in programs:
                program.check()
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nstopping the API and the dashboard")
        return 0
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        stop(programs)
        signal.signal(signal.SIGINT, before)


def _start_the_rest(args: argparse.Namespace) -> dict[str, str]:
    """What runs and, for what does not, why and what is missing without it."""
    s = load_settings()
    state = {"example logs": "ready", "stored logs": "off: --no-docker", "agent": ""}
    if not args.no_docker:
        print("starting PostgreSQL and Ollama (the first time downloads them)...", flush=True)
        problem = start_containers()
        if problem is None:
            for failed in prepare_agent(s):
                print(f"left out, {failed}")
            state["stored logs"] = (
                "PostgreSQL runs; emberwatch data load fills it with BGL and HDFS"
            )
        else:
            state["stored logs"] = f"off: {problem}"
    cloud = [name for name, (ok, _) in checks.check_models().items() if ok and " " not in name]
    if cloud:
        state["agent"] = f"models of {', '.join(cloud)}"
    elif checks.check_ollama(s)[0]:
        state["agent"] = f"local model {s.llm_model}, slow without a GPU"
    else:
        state["agent"] = (
            "no model, so reports are written by rules; add a free key: emberwatch setup"
        )
    for service, (_, text) in checks.check_recording("emberwatch up").items():
        state[service] = text
    state["live shop"] = "off: --no-shop"
    if not args.no_shop:
        print("starting the demo shop...", flush=True)
        problem = start_shop()
        state["live shop"] = (
            f"off: {problem}" if problem else "runs; break it on the page Live logs"
        )
    return state


if __name__ == "__main__":
    sys.exit(main())
