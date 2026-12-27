"""Live logs of every container in a Kubernetes namespace, through kubectl.

`kubectl logs -f` ends when a container restarts and never sees pods that start later, so
the pods are looked up again every few seconds and each new container (or restart) gets its
own stream. A container that was killed, for example for using too much memory, writes
nothing about it, so its state and the events of the cluster are added as lines of their own.
"""

from __future__ import annotations

import json
import queue
import re
import shutil
import subprocess
import threading
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

from emberwatch.live import Lines, stream_into
from emberwatch.logs.layers import KUBERNETES_EVENTS

NAME = re.compile(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?")  # what Kubernetes allows
LOOKUP_SECONDS = 3.0
# Warnings of the cluster that mean something is broken, not only slow.
BROKEN = re.compile(r"Failed.*|Evicted|NodeNotReady|SystemOOM|OOMKilling|.*Exceeded")
Key = tuple[str, str, str]  # pod, container, id of this run of the container


class KubectlError(RuntimeError):
    pass


def now() -> datetime:
    """The time for lines without one. Containers log in UTC, so this does too."""
    return datetime.now(UTC).replace(tzinfo=None)


def kubectl(*args: str) -> str:
    try:
        r = subprocess.run(
            ["kubectl", *args], capture_output=True, text=True, encoding="utf-8",
            errors="replace", timeout=30,
        )  # fmt: skip
    except FileNotFoundError as exc:
        raise KubectlError("kubectl is not installed or not on the PATH") from exc
    except subprocess.TimeoutExpired as exc:
        raise KubectlError("the cluster did not answer within 30 s; is it running?") from exc
    if r.returncode:
        said = r.stderr.strip().splitlines()  # the last line sums it up
        raise KubectlError(said[-1][:300] if said else f"kubectl failed ({r.returncode})")
    return r.stdout


def _get(kind: str, namespace: str) -> list[dict[str, Any]]:
    if not NAME.fullmatch(namespace):
        raise ValueError(f"{namespace!r} is not a valid namespace name")
    return json.loads(kubectl("get", kind, "-n", namespace, "-o", "json"))["items"]


def pods(namespace: str) -> list[dict[str, Any]]:
    return _get("pods", namespace)


def check(namespace: str) -> int:
    """How many pods there are to follow; an error when the cluster cannot be read or the
    namespace has none."""
    if shutil.which("kubectl") is None:
        raise KubectlError("kubectl is not installed or not on the PATH")
    found = len(pods(namespace))
    if not found:
        raise KubectlError(f"namespace {namespace} has no pods")
    return found


def line(pod: str, container: str, text: str) -> str:
    """The form `kubectl logs --prefix` writes, which emberwatch.logs.formats reads."""
    return f"[pod/{pod}/{container}] {text}"


def containers(pod: dict[str, Any]) -> list[dict[str, Any]]:
    """The state of every container; an init container that fails keeps the pod from starting."""
    status = pod.get("status", {})
    return [*status.get("initContainerStatuses", []), *status.get("containerStatuses", [])]


def _cluster_line(name: str, text: str, at: str | None = None) -> str:
    return line(name, KUBERNETES_EVENTS, f"{at or f'{now():%Y-%m-%dT%H:%M:%SZ}'} {text}")


class PodStates:
    """Turns what kubectl says about containers and events into log lines, once each."""

    def __init__(self) -> None:
        self._seen: set[tuple[str, ...]] = set()

    def news(self, items: list[dict[str, Any]], first: bool = False) -> list[str]:
        """Lines for states not told before. With first, what is already so is only noted:
        a restart from yesterday is not news."""
        out = []
        for pod in items:
            name = pod["metadata"]["name"]
            if pod["metadata"].get("deletionTimestamp"):  # stopped on purpose
                continue
            for c in containers(pod):
                for key, text in self._states(c):
                    if (name, c["name"], *key) in self._seen:
                        continue
                    self._seen.add((name, c["name"], *key))
                    if not first:
                        out.append(_cluster_line(name, text))
        return out

    def events(self, items: list[dict[str, Any]], first: bool = False) -> list[str]:
        """An event that repeats keeps its id and counts up. BackOff events are left out:
        news() tells the same with the reason."""
        out = []
        for e in sorted(items, key=lambda e: _event_time(e) or ""):
            count = e.get("count") or (e.get("series") or {}).get("count")
            key = ("event", e["metadata"]["uid"], str(count))
            if key in self._seen:
                continue
            self._seen.add(key)
            if not first and e.get("reason") != "BackOff":
                reason = str(e.get("reason"))
                level = "ERROR" if BROKEN.fullmatch(reason) else "WARN"
                if e.get("type") != "Warning":
                    level = "INFO"
                name = e["involvedObject"].get("name") or "cluster"
                text = f"{level} {reason}: {' '.join(str(e.get('message')).split())}"
                out.append(_cluster_line(name, text, _event_time(e)))
        return out

    @staticmethod
    def _states(c: dict[str, Any]):
        ended = c.get("lastState", {}).get("terminated") or c.get("state", {}).get("terminated")
        if ended and ended.get("reason") != "Completed":
            text = f"{ended.get('reason') or 'Error'}: container {c['name']} was terminated"
            code = ended.get("exitCode")
            yield ("ended", str(ended.get("containerID"))), f"FATAL {text} (exit code {code})"
        waiting = c.get("state", {}).get("waiting") or {}
        # ContainerCreating and PodInitializing are a normal start.
        if waiting.get("reason", "").endswith(("BackOff", "Error", "InvalidImageName")):
            text = f"ERROR {waiting['reason']}: container {c['name']} cannot start"
            yield ("waiting", waiting["reason"], str(c.get("restartCount"))), text


def _event_time(e: dict[str, Any]) -> str | None:
    """Newer parts of Kubernetes fill in eventTime or series instead of lastTimestamp."""
    series = e.get("series") or {}
    return e.get("lastTimestamp") or series.get("lastObservedTime") or e.get("eventTime")


def follow_pods(namespace: str, q: Lines, stop: threading.Event) -> None:
    """Every new line of every container into the queue, until stop is set."""
    with stream_into(q):
        _follow_pods(namespace, q, stop)


def _follow_pods(namespace: str, q: Lines, stop: threading.Event) -> None:
    states = PodStates()
    streams: dict[Key, subprocess.Popen] = {}
    opened: set[Key] = set()
    newest: dict[Key, str] = {}  # the time of the last line read
    first, down = True, False
    try:
        while not stop.is_set():
            try:
                items = pods(namespace)
                events = _get("events", namespace)
                down = False
            except (KubectlError, ValueError) as exc:
                if not down:  # told once, then tried again until the cluster is back
                    q.put(_cluster_line("emberwatch", f"ERROR cannot read the cluster: {exc}"))
                down = True
                stop.wait(LOOKUP_SECONDS)
                continue
            for text in [*states.events(events, first), *states.news(items, first)]:
                q.put(text)
            for pod in items:
                for c in containers(pod):
                    state = c.get("state", {})
                    key = (pod["metadata"]["name"], c["name"], str(c.get("containerID")))
                    if state.get("running") is not None and (
                        key not in streams or streams[key].poll() is not None
                    ):
                        # At the start only new lines, and when a stream broke off those after
                        # the last one read; of a container that appears later, all.
                        options = ["-f"]
                        if key in newest:
                            options.append(f"--since-time={newest[key]}")
                        elif first or key in opened:
                            options.append("--tail=0")
                        streams[key] = _stream(namespace, key, options, q, newest)
                        opened.add(key)
                    elif state.get("terminated") and key not in opened:  # a short job
                        opened.add(key)
                        if not first:
                            _stream(namespace, key, [], q, newest)
                    ended = c.get("lastState", {}).get("terminated") or {}
                    before = (*key[:2], str(ended.get("containerID")))
                    if ended and before not in opened:  # it came and went between two lookups
                        opened.add(before)
                        if not first:
                            _stream(namespace, before, ["--previous"], q, newest)
            first = False
            stop.wait(LOOKUP_SECONDS)
    finally:
        for p in streams.values():
            p.terminate()


def _order(time: str) -> tuple[str, str]:
    """Kubernetes leaves out zeros at the end of a second's fraction."""
    whole, _, fraction = time.rstrip("Z").partition(".")
    return whole, fraction


def _after(newest: str | None, lines: Iterator[str]) -> Iterator[tuple[str, str]]:
    """Time and text of the lines newer than that: --since-time counts in whole seconds."""
    skip = newest is not None
    for raw in lines:
        time = raw.split(" ", 1)[0]
        if skip and _order(time) <= _order(newest):
            continue
        skip = False
        yield time, raw.rstrip("\r\n")


def _stream(
    namespace: str, key: Key, options: list[str], q: queue.Queue, newest: dict[Key, str]
) -> subprocess.Popen:
    pod, container, _ = key
    p = subprocess.Popen(
        ["kubectl", "logs", "--timestamps", "-n", namespace, pod, "-c", container, *options],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
        errors="replace", bufsize=1,
    )  # fmt: skip

    def read() -> None:
        for time, text in _after(newest.get(key), iter(p.stdout.readline, "")):
            newest[key] = time
            q.put(line(pod, container, text))
        why = " ".join(p.stderr.read().split())[:300]
        # Not allowed to read logs stays so; "not found" only means that the pod has gone.
        if p.wait() > 0 and "forbidden" in why.lower() and key not in newest:
            newest[key] = f"{now():%Y-%m-%dT%H:%M:%SZ}"  # told once; go on from here if it changes
            text = f"ERROR cannot read the log of container {container}: {why}"
            q.put(_cluster_line("emberwatch", text))

    threading.Thread(target=read, daemon=True).start()
    return p
