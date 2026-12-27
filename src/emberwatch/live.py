"""Live logs: follow a file or the output of a program, and look at what came in so far.

LiveLog collects the lines and gives a LogSource of the moment (view), so that a log that is
still growing has the same incidents, search and agent as a finished one. A view does not
change while an investigation runs on it.
"""

from __future__ import annotations

import copy
import os
import queue
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, suppress
from datetime import datetime
from pathlib import Path
from typing import Protocol, TextIO

from emberwatch.pipeline.analysis import Analyzer, encoding_of, read_lines
from emberwatch.sources import IndexedSource, LineIndex

Lines = queue.Queue  # of text lines; None marks the end of one stream, an error its failure
EARLIER_BYTES = 5_000_000  # of a followed file: read in a few seconds
MAX_LINES = 1_000_000  # lines a LiveLog keeps


class Sink(Protocol):
    def feed(self, lines: Iterable[str]) -> None: ...
    def flush(self) -> None: ...


@contextmanager
def stream_into(q: Lines) -> Iterator[None]:
    """A stream that breaks says so: run() raises its error after the lines that came in."""
    try:
        yield
    except Exception as exc:
        q.put(exc)
    finally:
        q.put(None)


def pump(stream: TextIO, out: TextIO, q: Lines) -> None:
    """The output of a program, passed on to the terminal and to the queue."""
    with stream_into(q):
        for raw in iter(stream.readline, ""):
            out.write(raw)
            out.flush()
            q.put(raw.rstrip("\r\n"))


def size_now(path: Path) -> int:
    """Where follow() starts: at the end of the file, or at 0 when it does not exist yet."""
    if path.suffix.lower() == ".gz":
        raise ValueError(f"{path.name} is compressed and does not grow; analyse it instead")
    return path.stat().st_size if path.exists() else 0


def earlier_lines(path: Path, end: int, max_bytes: int = EARLIER_BYTES) -> list[str]:
    """The last lines a file had when it was `end` bytes long: what is usual in it."""
    if end < 2:
        return []
    encoding = encoding_of(path)
    start = max(0, end - max_bytes) // 2 * 2  # UTF-16 has two bytes a character
    with path.open("rb") as fh:
        mark = fh.read(2)
        fh.seek(start)
        data = fh.read(end - start)
    if encoding == "utf-16" and start:
        data = mark + data
    lines = data.decode(encoding, "replace").splitlines()
    return lines[1:] if start else lines  # the first one is cut


def follow(path: Path, q: Lines, stop: threading.Event, start: int | None = None) -> None:
    """Lines added to a file from now on, or after its first `start` bytes. A file that gets
    shorter was rotated or cleared, so it is read from its start again. A half-written last
    line waits for its end. An empty file is opened when it has its first bytes, which tell
    how its text is encoded."""
    with stream_into(q):
        _follow(path, q, stop, size_now(path) if start is None else start)


def _follow(path: Path, q: Lines, stop: threading.Event, start: int) -> None:
    fh, half = None, ""
    try:
        while not stop.is_set():
            if fh is None:
                if not path.exists() or path.stat().st_size < 2:
                    start = 0
                    stop.wait(0.25)
                    continue
                fh = path.open(encoding=encoding_of(path), errors="replace", newline="\n")
                if 0 < start <= path.stat().st_size:
                    fh.readline(1)  # the mark at the start of the file sets the byte order
                    fh.seek(start)
            line = fh.readline()
            if line:
                half += line
                if half.endswith("\n"):
                    q.put(half.rstrip("\r\n"))
                    half = ""
                continue
            stop.wait(0.25)
            size = path.stat().st_size if path.exists() else -1
            if size < os.fstat(fh.fileno()).st_size or size < fh.buffer.tell():
                fh.close()
                fh, half, start = None, "", 0
    finally:
        if fh is not None:
            fh.close()


def replay(path: Path, q: Lines, stop: threading.Event, seconds: float = 120) -> None:
    """A finished log as if it were written now, all of it within the given time."""
    with stream_into(q):
        lines = list(read_lines(path))
        steps = max(1, int(seconds * 2))
        size = -(-len(lines) // steps) or 1
        for at in range(0, len(lines), size):
            if stop.is_set():
                break
            for line in lines[at : at + size]:
                q.put(line)
            stop.wait(0.5)


def run(
    q: Lines,
    n_streams: int,
    sink: Sink,
    on_change: Callable[[], None],
    quiet: float = 1.0,
) -> None:
    """Give the lines of the queue to the sink until every stream has ended, and call
    on_change as soon as they pause for `quiet` seconds or, on a stream that never pauses,
    every 5 * quiet seconds. A stream that failed raises its error at the end."""
    new: list[str] = []
    failed: Exception | None = None
    waiting = False  # lines fed but not flushed
    last_line = last_told = time.monotonic()
    while n_streams:
        try:
            item = q.get(timeout=min(0.25, quiet))
            if item is None:
                n_streams -= 1
            elif isinstance(item, Exception):
                failed = failed or item
            else:
                new.append(item)
                last_line = time.monotonic()
        except queue.Empty:
            pass
        now = time.monotonic()
        paused = now - last_line >= quiet
        if new and (paused or now - last_told >= 5 * quiet):
            sink.feed(new)
            new, waiting = [], True
            last_told = now
            if not paused:
                on_change()
        if waiting and paused:
            sink.flush()
            waiting = False
            on_change()
    if new:
        sink.feed(new)
    sink.flush()
    on_change()
    if failed is not None:
        raise failed


class LiveLog:
    """The lines of a log that is still being written. They are kept in a temporary file,
    which close() removes; the counts and the index stay in memory. After max_lines lines it
    starts over: the lines so far are dropped, but their patterns stay known, so it can go on
    for weeks."""

    def __init__(
        self,
        name: str,
        minutes: int = 1,
        now: Callable[[], datetime] = datetime.now,
        max_lines: int = MAX_LINES,
    ) -> None:
        self.name = name
        self.minutes = minutes
        self.max_lines = max_lines
        self.n_dropped = 0  # lines
        self._analyzer = Analyzer(minutes, now=now)
        self._old: Path | None = None  # the file before; an investigation may still read it
        self._new_file()
        self._lock = threading.Lock()
        self._view: IndexedSource | None = None
        self.last_line_at: datetime | None = None

    def _new_file(self) -> None:
        fd, path = tempfile.mkstemp(prefix="emberwatch-live-", suffix=".log")
        self.path = Path(path)
        self._file = os.fdopen(fd, "w", encoding="utf-8", newline="\n")
        self._index = LineIndex()
        self._analyzer.on_event = self._index.add

    def learn(self, lines: Iterable[str]) -> None:
        """What is usual, before the first line: earlier lines of the same log."""
        with self._lock:
            self._analyzer.on_event = None
            self._analyzer.feed(lines)
            self._analyzer.start_over()
            self._analyzer.on_event = self._index.add

    def _start_over(self) -> None:
        self.n_dropped += self._analyzer.n_lines
        self._analyzer.start_over()
        self._file.close()
        if self._old is not None:
            _remove(self._old)
        self._old = self.path
        self._new_file()

    def feed(self, lines: Iterable[str]) -> None:
        # A lone surrogate cannot be written, a line break inside a line would shift the
        # line numbers of the file.
        clean = [
            ln.encode("utf-8", "replace").decode("utf-8").replace("\r", " ").replace("\n", " ")
            for ln in lines
        ]
        with self._lock:
            if self._analyzer.n_lines >= self.max_lines:
                self._start_over()
            self._file.writelines(ln + "\n" for ln in clean)
            self._file.flush()
            self._analyzer.feed(clean)
            self._view = None
            self.last_line_at = datetime.now()

    def flush(self) -> None:
        with self._lock:
            self._analyzer.flush()
            self._view = None

    def view(self) -> IndexedSource:
        with self._lock:
            if self._view is None:
                analysis = copy.deepcopy(self._analyzer.result())
                index = copy.deepcopy(self._index)
                self._view = IndexedSource(self.path, self.name, self.minutes, analysis, index)
            return self._view

    def close(self) -> None:
        self._file.close()
        for path in (self.path, self._old):
            if path is not None:
                _remove(path)


def _remove(path: Path) -> None:
    with suppress(OSError):  # Windows: somebody still reads it; it is a temporary file
        path.unlink()
