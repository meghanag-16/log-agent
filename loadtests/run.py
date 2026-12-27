"""Measure how fast Emberwatch is and where it stops keeping up:

    uv run --group load --env-file .env python loadtests/run.py            # about 6 minutes
    uv run --group load --env-file .env python loadtests/run.py read live  # only these parts

  read      lines per second and memory for one file of growing size
  live      a live log that is written faster and faster, until the reader falls behind
  api       more and more dashboard users at the same time on the BGL sample
  database  the same users on all of BGL in PostgreSQL (left out when BGL is not loaded)

The results go to loadtests/results.json, with the machine they were measured on. Close other
programs first: the numbers depend on what else is running.
"""

from __future__ import annotations

import argparse
import csv
import json
import multiprocessing
import os
import platform
import queue
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from itertools import chain, islice, repeat
from pathlib import Path
from typing import Any

import httpx
import psutil

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "loadtests" / "results.json"
BGL = ROOT / "data" / "raw" / "BGL" / "BGL.log"
SAMPLE = ROOT / "demo" / "BGL_sample.log.gz"

READ_SIZES = (10_000, 100_000, 500_000)
LIVE_RATES = (1_000, 5_000, 10_000, 15_000, 20_000, 30_000)  # lines per second
LIVE_SECONDS = 10
LIVE_MAX_DELAY = 5.0  # seconds; an unbroken stream is looked at every 5 seconds
API_USERS = (10, 25, 50, 100, 200)
DATABASE_USERS = (10, 50)
API_SECONDS = 25
TOKEN = secrets.token_hex(16)  # for this run only, whatever .env says


def bgl_lines(n: int) -> list[str]:
    """The first n lines of BGL; without the full log, the sample over and over."""
    from emberwatch.pipeline.analysis import read_lines

    if BGL.is_file():
        return list(islice(read_lines(BGL), n))
    sample = list(read_lines(SAMPLE))
    return list(islice(chain.from_iterable(repeat(sample)), n))


# --- read -------------------------------------------------------------------------------


def _read_one(path: Path, out: Any) -> None:
    """Runs in a process of its own, so that the memory is that of this file alone."""
    from emberwatch.sources import FileSource

    me = psutil.Process()
    before = me.memory_info().rss
    started = time.perf_counter()
    source = FileSource(path)
    seconds = time.perf_counter() - started
    started = time.perf_counter()
    n = len(source.incidents)
    out.put(
        {
            "seconds": round(seconds, 1),
            "incidents": n,
            "incident_seconds": round(time.perf_counter() - started, 1),
            "memory_mb": round((me.memory_info().rss - before) / 2**20),
        }
    )


def read() -> list[dict[str, Any]]:
    rows = []
    with tempfile.TemporaryDirectory() as folder:
        for size in READ_SIZES:
            path = Path(folder) / f"{size}.log"
            path.write_text("\n".join(bgl_lines(size)) + "\n", encoding="utf-8")
            out: Any = multiprocessing.get_context("spawn").Queue()
            args = (path, out)
            p = multiprocessing.get_context("spawn").Process(target=_read_one, args=args)
            p.start()
            row = {"lines": size, "mb": round(path.stat().st_size / 1e6, 1)}
            row |= out.get(timeout=600)
            p.join()
            row["lines_per_second"] = round(size / row["seconds"])
            rows.append(row)
            print(f"  {size:>9,} lines ({row['mb']} MB): {row['seconds']} s, "
                  f"{row['lines_per_second']:,} lines/s, {row['memory_mb']} MB of memory, "
                  f"incidents in {row['incident_seconds']} s")  # fmt: skip
    return rows


# --- live -------------------------------------------------------------------------------


def live() -> list[dict[str, Any]]:
    """The reader does what the API does for a live log: feed, then look for incidents."""
    from emberwatch.live import LiveLog, run

    lines = bgl_lines(max(LIVE_RATES) * LIVE_SECONDS)
    rows = []
    for rate in LIVE_RATES:
        q: queue.Queue = queue.Queue()
        log = LiveLog("load test")
        written = [0.0]

        def write(rate: int = rate, q: queue.Queue = q, written: list[float] = written) -> None:
            started = time.perf_counter()
            for tick in range(LIVE_SECONDS * 10):
                for line in lines[tick * rate // 10 : (tick + 1) * rate // 10]:
                    q.put(line)
                time.sleep(max(0.0, started + (tick + 1) / 10 - time.perf_counter()))
            written[0] = time.perf_counter()
            q.put(None)

        writer = threading.Thread(target=write)
        writer.start()
        run(q, 1, log, lambda log=log: log.view().incidents)
        writer.join()
        delay = time.perf_counter() - written[0]
        n = log.view().analysis.n_lines
        log.close()
        rows.append(
            {
                "lines_per_second": rate,
                "lines_lost": rate * LIVE_SECONDS - n,
                "seconds_behind": round(delay, 1),
                "keeps_up": delay <= LIVE_MAX_DELAY,
            }
        )
        print(f"  {rate:>6,} lines/s written for {LIVE_SECONDS} s: {delay:.1f} s behind at the "
              f"end, {rows[-1]['lines_lost']} lines lost")  # fmt: skip
        if not rows[-1]["keeps_up"]:
            break
    return rows


# --- api and database -------------------------------------------------------------------


def get(url: str, timeout: float = 300) -> httpx.Response:
    return httpx.get(url, timeout=timeout, headers={"Authorization": f"Bearer {TOKEN}"})


@contextmanager
def api_server() -> Iterator[str]:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    env = os.environ | {"API_HOST": "127.0.0.1", "API_PORT": str(port), "API_TOKEN": TOKEN}
    # Thousands of requests would use up the free limits of the services that record activity.
    env |= {"LANGFUSE_PUBLIC_KEY": "", "LANGFUSE_SECRET_KEY": "", "CONFIDENT_API_KEY": ""}
    with tempfile.TemporaryFile() as log:
        server = subprocess.Popen(
            [sys.executable, "-m", "emberwatch.api.main"], cwd=ROOT, env=env, stdout=log, stderr=log
        )
        try:
            for _ in range(240):
                try:
                    get(f"{url}/logs", timeout=5).raise_for_status()
                    break
                except httpx.TransportError:
                    if server.poll() is not None:
                        log.seek(0)
                        raise RuntimeError(f"the API stopped: {log.read().decode()}") from None
                    time.sleep(0.25)
            else:
                raise RuntimeError("the API did not start within a minute")
            yield url
        finally:
            server.terminate()
            try:
                server.wait(30)
            except subprocess.TimeoutExpired:  # still busy with requests nobody waits for
                server.kill()
                server.wait()


def users(url: str, log: str, counts: tuple[int, ...]) -> list[dict[str, Any]]:
    rows = []
    for n in counts:
        # What is left of the step before is finished first, so it does not slow this one.
        get(f"{url}/logs/{log}").raise_for_status()
        time.sleep(3)
        with tempfile.TemporaryDirectory() as folder:
            done = subprocess.run(
                [
                    sys.executable, "-m", "locust", "-f", str(ROOT / "loadtests/locustfile.py"),
                    "--headless", "--host", url, "--users", str(n), "--spawn-rate", str(n),
                    "--run-time", f"{API_SECONDS}s", "--reset-stats", "--only-summary",
                    "--csv", f"{folder}/out",
                ],
                env=os.environ | {"LOADTEST_LOG": log, "API_TOKEN": TOKEN},
                capture_output=True, text=True, encoding="utf-8", errors="replace",
            )  # fmt: skip
            try:
                with open(f"{folder}/out_stats.csv", encoding="utf-8") as fh:
                    stats = {r["Name"]: r for r in csv.DictReader(fh)}
            except FileNotFoundError:
                raise RuntimeError(f"Locust failed: {done.stderr[-2000:]}") from None
        total = stats.pop("Aggregated")
        slowest = max(stats.values(), key=lambda r: float(r["95%"] or 0), default=total)
        rows.append(
            {
                "users": n,
                "requests": int(total["Request Count"]),
                "failed": int(total["Failure Count"]),
                "requests_per_second": round(float(total["Requests/s"]), 1),
                "median_ms": round(float(total["50%"])),
                "p95_ms": round(float(total["95%"])),
                "p99_ms": round(float(total["99%"])),
                "slowest": slowest["Name"],
                "slowest_p95_ms": round(float(slowest["95%"])),
            }
        )
        r = rows[-1]
        print(f"  {n:>4} users: {r['requests_per_second']} requests/s, median {r['median_ms']} ms, "
              f"95% under {r['p95_ms']} ms, {r['failed']} of {r['requests']} failed; slowest: "
              f"{r['slowest']} ({r['slowest_p95_ms']} ms)")  # fmt: skip
    return rows


def api() -> list[dict[str, Any]]:
    with api_server() as url:
        get(f"{url}/logs/bgl-sample").raise_for_status()  # opened once
        return users(url, "bgl-sample", API_USERS)


def database() -> dict[str, Any] | None:
    with api_server() as url:
        started = time.perf_counter()
        r = get(f"{url}/logs/BGL")
        if r.status_code != 200:
            print(f"  left out: {r.json().get('detail')}")
            return None
        seconds = round(time.perf_counter() - started, 1)
        print(f"  {r.json()['n_lines']:,} lines opened in {seconds} s")
        return {
            "lines": r.json()["n_lines"],
            "open_seconds": seconds,
            "users": users(url, "BGL", DATABASE_USERS),
        }


PARTS = {"read": read, "live": live, "api": api, "database": database}


def machine() -> dict[str, Any]:
    name = platform.processor()
    if Path("/proc/cpuinfo").is_file():
        info = Path("/proc/cpuinfo").read_text(encoding="utf-8")
        name = next((ln.split(": ", 1)[1] for ln in info.splitlines() if "model name" in ln), name)
    return {
        "processor": name,
        "cores": psutil.cpu_count(),
        "memory_gb": round(psutil.virtual_memory().total / 2**30),
        "system": f"{platform.system()} {platform.release()}",
        "python": platform.python_version(),
    }


def main() -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("parts", nargs="*", metavar="part", help=f"{', '.join(PARTS)} (default: all)")
    chosen = p.parse_args().parts or list(PARTS)
    if unknown := set(chosen) - set(PARTS):
        p.error(f"no part named {', '.join(sorted(unknown))}")
    out: dict[str, Any] = {}
    if RESULTS.is_file():
        old = json.loads(RESULTS.read_text(encoding="utf-8"))
        if old["machine"] == machine():  # parts measured elsewhere do not belong next to these
            out = old
    out |= {"machine": machine(), "measured": str(date.today())}
    print(", ".join(str(v) for v in out["machine"].values()))
    for name in chosen:
        print(name)
        out[name] = PARTS[name]()
        RESULTS.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(f"saved to {RESULTS.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
