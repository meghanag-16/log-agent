"""The logs the API can show: the example logs of the project, the stored datasets, uploads
and live logs.

A client names a log by its id and never by a path, except for a live file, which has to lie
under LOG_FILES_ROOT. Uploads and live logs get an id that cannot be guessed; they are kept in
a temporary folder until the API stops.
"""

from __future__ import annotations

import queue
import shutil
import tempfile
import threading
import uuid
from collections import OrderedDict
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from emberwatch import kubernetes, live, tracing
from emberwatch.alerts import IncidentWatch, load_webhook
from emberwatch.config import Settings
from emberwatch.mcp_server import log_checks
from emberwatch.mcp_server.tools import NotFound, resolve_path
from emberwatch.pipeline.analysis import check_unpacked_size
from emberwatch.sources import FileSource, LogSource, SourceCache, StoredSource
from emberwatch.state import project_path

EXAMPLES = {
    "bgl-sample": ("BGL sample", Path("demo/BGL_sample.log.gz")),
    "hdfs-sample": ("HDFS_v1 sample", Path("demo/HDFS_sample.log")),
    "shop-recording": ("Shop recording", Path("demo/shop_recording.log.gz")),
}
DATASETS = ("BGL", "HDFS_v1")
MAX_KEPT = 20  # uploads and finished live logs; the oldest makes room
MAX_LIVE = 5  # logs followed at the same time


def opened(source: LogSource) -> LogSource:
    tracing.event("open log", {"log": source.name}, lambda: log_checks.log_overview(source))
    return source


@dataclass
class Live:
    """A log that is being followed in a thread of its own."""

    log: live.LiveLog
    stop: threading.Event = field(default_factory=threading.Event)
    running: bool = True
    notes: list[str] = field(default_factory=list)
    alerts: list[dict[str, Any]] = field(default_factory=list)  # new incidents, in order
    n_sent: int = 0

    def state(self) -> dict[str, Any]:
        last = self.log.last_line_at
        dropped = (
            f"started over after {self.log.n_dropped:,} lines; the patterns in them stay known"
        )
        return {
            "running": self.running,
            "last_line_at": last.isoformat(sep=" ", timespec="seconds") if last else None,
            "notes": self.notes + ([dropped] if self.log.n_dropped else []),
            "alerts": self.alerts[-20:],
            "alerts_sent": self.n_sent,
        }


class Logs:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._folder = Path(tempfile.mkdtemp(prefix="emberwatch-api-"))
        self._lock = threading.Lock()
        self._sources: dict[str, LogSource] = {}  # opened examples and datasets
        self._opening: dict[str, threading.Lock] = {k: threading.Lock() for k in
                                                    (*EXAMPLES, *DATASETS)}  # fmt: skip
        self._uploads: OrderedDict[str, FileSource] = OrderedDict()
        self._live: OrderedDict[str, Live] = OrderedDict()

    def list(self) -> list[dict[str, Any]]:
        """Uploads are left out: only who sent one knows its id."""
        out = [
            {"id": key, "name": name, "kind": "example"}
            for key, (name, path) in EXAMPLES.items()
            if project_path(path).is_file()
        ]
        out += [{"id": key, "name": f"{key}, all lines", "kind": "dataset"} for key in DATASETS]
        out += [
            {"id": key, "name": entry.log.name, "kind": "live", "running": entry.running}
            for key, entry in [*self._live.items()]  # another request may add one meanwhile
        ]
        return out

    def get(self, log_id: str) -> LogSource:
        if log_id in self._live:
            return self._live[log_id].log.view()
        if log_id in self._uploads:
            return self._uploads[log_id]
        if log_id not in self._opening:
            raise NotFound(f"log {log_id} does not exist (uploads end when the API stops)")
        with self._opening[log_id]:  # opened once, although several requests ask for it
            if log_id not in self._sources:
                self._sources[log_id] = self._open(log_id)
            return self._sources[log_id]

    def _open(self, log_id: str) -> LogSource:
        if log_id in DATASETS:
            return opened(StoredSource(self._settings, log_id))
        name, path = EXAMPLES[log_id][0], project_path(EXAMPLES[log_id][1])
        if not path.is_file():
            raise NotFound(f"{path} not found; start the API in the project folder")
        return opened(FileSource(path, name))

    def live(self, log_id: str) -> Live | None:
        return self._live.get(log_id)

    # --- uploads ---------------------------------------------------------------------------

    @contextmanager
    def new_file(self, name: str) -> Iterator[Path]:
        """An empty file for an upload; it is removed when the upload fails."""
        folder = Path(tempfile.mkdtemp(dir=self._folder))
        try:
            yield folder / ("log.gz" if name.lower().endswith(".gz") else "log")
        except BaseException:
            shutil.rmtree(folder, ignore_errors=True)
            raise

    def add_upload(self, path: Path, name: str, max_unpacked: int) -> str:
        check_unpacked_size(path, max_unpacked)
        source = FileSource(path, name)
        if not source.windows:
            raise ValueError("the file has no log lines")
        opened(source)
        log_id = uuid.uuid4().hex
        with self._lock:
            self._uploads[log_id] = source
            while len(self._uploads) > MAX_KEPT:
                _, old = self._uploads.popitem(last=False)
                shutil.rmtree(old.path.parent, ignore_errors=True)
        return log_id

    # --- live logs --------------------------------------------------------------------------

    def start_live(self, kind: str, target: str) -> str:
        q: live.Lines = queue.Queue()
        stop = threading.Event()
        name, now = target, datetime.now
        if kind == "kubernetes":
            kubernetes.check(target)
            name, now = f"Kubernetes: {target}", kubernetes.now
            follow, args = kubernetes.follow_pods, (target, q, stop)
        elif kind == "file":
            path = resolve_path(target, any_size=True)  # only what is added is read
            start = live.size_now(path)
            name, follow, args = path.name, live.follow, (path, q, stop, start)
        else:
            if target not in EXAMPLES or not project_path(EXAMPLES[target][1]).is_file():
                raise NotFound(f"example {target} does not exist")
            title, path = EXAMPLES[target][0], project_path(EXAMPLES[target][1])
            name, follow, args = f"{title}, replayed", live.replay, (path, q, stop)
        with self._lock:
            if sum(e.running for e in self._live.values()) >= MAX_LIVE:
                raise ValueError(f"{MAX_LIVE} live logs are followed already; stop one first")
            entry = Live(live.LiveLog(name, now=now), stop)
            log_id = uuid.uuid4().hex
            self._live[log_id] = entry
            for key in [k for k, e in self._live.items() if not e.running][:-MAX_KEPT]:
                self._live.pop(key).log.close()
        tracing.event("follow a live log", {"kind": kind, "log": name})
        threading.Thread(target=follow, args=args, daemon=True).start()
        # A replayed log is old news, so it sends no alerts.
        webhook = None if kind == "replay" else load_webhook()
        earlier = (path, start) if kind == "file" else None
        threading.Thread(target=self._read, args=(entry, q, webhook, earlier), daemon=True).start()
        return log_id

    def _read(
        self, entry: Live, q: live.Lines, webhook: Any, earlier: tuple[Path, int] | None
    ) -> None:
        watch = IncidentWatch(entry.log.name, webhook, entry.notes.append)

        def on_change() -> None:
            view = entry.log.view()
            for i in watch.update([i for i in view.incidents if i.n_errors], view.patterns):
                entry.alerts.append(
                    {"severity": i.severity, "start": str(i.start) if i.start else None,
                     "template": view.patterns[i.patterns[0]].template}
                )  # fmt: skip
            entry.n_sent = watch.n_sent

        try:
            if earlier:
                known = live.earlier_lines(*earlier)
                entry.log.learn(known)
                entry.notes.append(f"the {len(known):,} lines before are known as its usual state")
            live.run(q, 1, entry.log, on_change)
        except Exception as exc:  # shown on the page; a thread has nobody to raise to
            entry.notes.append(f"following stopped: {type(exc).__name__}: {exc}")
            entry.stop.set()
        finally:
            entry.running = False
            view = entry.log.view
            tracing.event(
                "live log ended", {"log": entry.log.name}, lambda: log_checks.log_overview(view())
            )

    def stop_live(self, log_id: str) -> None:
        if log_id not in self._live:
            raise NotFound(f"live log {log_id} does not exist")
        self._live[log_id].stop.set()

    def close(self) -> None:
        for entry in [*self._live.values()]:
            entry.stop.set()
            entry.log.close()
        shutil.rmtree(self._folder, ignore_errors=True)

    # --- for the agent ----------------------------------------------------------------------

    def frozen(self, log_id: str) -> tuple[SourceCache, LogSource]:
        """The log as it is now, for an agent that can open no other one."""
        source = self.get(log_id)

        def refuse(name: str) -> Path:
            raise ValueError(f"{name} is not the log of this investigation")

        cache = SourceCache(self._settings, refuse)
        cache.add(source)
        return cache, source
