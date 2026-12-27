"""Breaks that no other test sees: work that grows faster than the log, lines lost under
load, answers that differ when many people ask at once. The limits are far above what a slow
machine needs, so that only a real change of behaviour fails them; the exact speed is measured
by loadtests/run.py.
"""

from __future__ import annotations

import queue
import random
import threading
import time
import tracemalloc
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from emberwatch.api import logs as api_logs
from emberwatch.api.app import create_app
from emberwatch.config import Settings
from emberwatch.live import LiveLog, run
from emberwatch.pipeline.analysis import analyse
from emberwatch.sources import FileSource

pytestmark = pytest.mark.performance


def stamp(i: int) -> str:
    return f"2026-01-31 {i // 3600 % 24:02d}:{i // 60 % 60:02d}:{i % 60:02d}"


def ordinary(n: int) -> list[str]:
    """One error in 50 lines, a few patterns, one line per second."""
    return [
        f"{stamp(i)} ERROR db connection {i} to 10.0.0.{i % 250} refused"
        if i % 50 == 0
        else f"{stamp(i)} INFO web request {i} served in {i % 90} ms"
        for i in range(n)
    ]


def seconds(lines: list[str]) -> float:
    started = time.perf_counter()
    analyse(lines)
    return time.perf_counter() - started


def test_four_times_the_lines_take_about_four_times_as_long():
    seconds(ordinary(1_000))  # imports and caches
    assert seconds(ordinary(40_000)) < 8 * seconds(ordinary(10_000))


def test_messages_that_all_differ_do_not_slow_reading_down():
    pick = random.Random(1)
    words = ["".join(pick.choices("abcdefghijklmnopqrstuvwxyz", k=7)) for _ in range(5_000)]
    lines = [f"{stamp(i)} ERROR {' '.join(pick.choices(words, k=8))}" for i in range(4_000)]
    assert seconds(lines) < 10  # was 28 s when every line was compared with every pattern


def test_one_huge_line_is_read_in_reasonable_time():
    assert seconds([f"{stamp(0)} ERROR " + "a b=1 " * 200_000]) < 20


def test_memory_grows_with_patterns_and_not_with_the_text(tmp_path):
    """The index keeps about 21 bytes per line; the lines themselves are about 55."""
    used = []
    for n in (5_000, 25_000):
        path = tmp_path / f"{n}.log"
        # All in one minute, so that the number of time windows stays the same.
        path.write_text("\n".join(f"{stamp(i % 60)} INFO request {i} served" for i in range(n)))
        tracemalloc.start()
        source = FileSource(path)
        used.append(tracemalloc.get_traced_memory()[0])
        tracemalloc.stop()
        assert sum(w.n_lines for w in source.windows) == n
    assert (used[1] - used[0]) / 20_000 < 40


def test_a_burst_on_a_live_log_loses_and_changes_nothing():
    lines = ordinary(30_000)
    q: queue.Queue = queue.Queue()
    log = LiveLog("burst")
    looks = []

    def write() -> None:
        for line in lines:
            q.put(line)
        q.put(None)

    try:
        threading.Thread(target=write).start()
        run(q, 1, log, lambda: looks.append(log.view().analysis.n_lines), quiet=0.05)
        seen, whole = log.view(), analyse(lines)
        assert looks[-1] == seen.analysis.n_lines == whole.n_lines == 30_000
        assert seen.analysis.n_errors == whole.n_errors == 600
        assert [w.as_dict() for w in seen.windows] == [w.as_dict() for w in whole.windows]
    finally:
        log.close()


def test_forty_requests_at_once_get_the_same_answers_as_one(tmp_path, monkeypatch):
    """And the log they all ask for is opened once, not forty times."""
    path = tmp_path / "app.log"
    path.write_text("\n".join(ordinary(5_000)))
    monkeypatch.setattr(api_logs, "EXAMPLES", {"bgl-sample": ("Test", path)})
    opened = []

    class Counted(FileSource):
        def __init__(self, *args, **kwargs):
            opened.append(1)
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(api_logs, "FileSource", Counted)
    urls = [
        f"/logs/bgl-sample{end}"
        for end in ("", "/timeline", "/incidents", "/patterns", "/lines?text=refused")
    ]
    app = create_app(Settings("postgresql://127.0.0.1:1/none", "http://127.0.0.1:1", "m", "e"))
    with TestClient(app) as client, ThreadPoolExecutor(40) as pool:
        together = list(pool.map(client.get, urls * 8))
        assert len(opened) == 1
        alone = [client.get(url) for url in urls]
    assert [r.status_code for r in together] == [200] * 40
    assert [r.json() for r in together] == [r.json() for r in alone] * 8


def test_uploads_at_the_same_time_do_not_mix():
    app = create_app(Settings("postgresql://127.0.0.1:1/none", "http://127.0.0.1:1", "m", "e"))
    sizes = [100 * n for n in range(1, 13)]

    def upload(n: int) -> int:
        r = client.post("/logs?name=a.log", content="\n".join(ordinary(n)))
        return client.get(f"/logs/{r.json()['id']}").json()["n_lines"]

    with TestClient(app) as client, ThreadPoolExecutor(12) as pool:
        assert list(pool.map(upload, sizes)) == sizes
