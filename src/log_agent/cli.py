"""log-agent: find the problems in a log file or a running program.

  log-agent analyze app.log            # a log file of any format, or - for stdin
  log-agent watch --file server.log    # follow a log file
  log-agent watch -- python app.py     # run a program and watch what it prints
  log-agent fixed 3f2a9c81d0be "restarted the database"   # note what fixed a problem
  log-agent usage                      # cloud model use today, per model
  log-agent providers                  # configured models and limits
  log-agent setup                      # create the settings file for API keys

analyze and watch need no database and no model. Settings are read from the environment
and from ~/.log-agent/config.env (KEY=VALUE lines).
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any, TextIO

from log_agent.llm.budget import Budget
from log_agent.llm.catalog import CATALOG
from log_agent.llm.providers import load_providers
from log_agent.memory import IncidentMemory
from log_agent.pipeline.analysis import (
    Analysis,
    Analyzer,
    Pattern,
    analyse,
    analyse_file,
    encoding_of,
)
from log_agent.state import state_dir

CONFIG_TEMPLATE = """# log-agent settings. Lines are KEY=VALUE; the environment overrides them.
# Cloud models are optional. Leave a key empty to not use that provider.
GROQ_API_KEY=
GEMINI_API_KEY=
OPENROUTER_API_KEY=
# Each provider tries several free-tier models, best first (list and limits in
# log_agent/llm/catalog.py). To change the list, uncomment and edit; an entry may add
# its own limits as model=rpm/rpd/tpm/tpd (- = no limit).
{model_lists}
# Local model (Ollama).
OLLAMA_HOST=http://localhost:11434
LLM_MODEL=qwen3:1.7b
""".replace(
    "{model_lists}",
    "\n".join(
        f"# {name.upper()}_MODELS={','.join(m.model for m in models)}"
        for name, models in CATALOG.items()
    ),
)


def load_config_env(path: Path | None = None) -> None:
    path = path or state_dir() / "config.env"
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip().strip('"').strip("'")
        if value and key not in os.environ:
            os.environ[key] = value


# --- output -----------------------------------------------------------------------------


def _time(ts: datetime | None) -> str:
    return ts.strftime("%Y-%m-%d %H:%M:%S") if ts else "-"


def print_problem(p: Pattern, source: str, known: dict[str, Any] | None, out: TextIO) -> None:
    share = f" (of {p.count:,} lines like it)" if p.count > p.n_errors else ""
    print(f"\n{source}:{p.error_lines[0]}: {p.level or 'error'}: {p.example[:300]}", file=out)
    print(f"  pattern: {p.template[:300]}", file=out)
    when = f", {_time(p.first_ts)} to {_time(p.last_ts)}" if p.first_ts else ""
    print(f"  {p.n_errors:,} time(s){share}{when}", file=out)
    if p.trace:
        where = f" in {p.trace['function']}" if p.trace["function"] else ""
        print(f"  thrown at {p.trace['at'] or 'an unknown place'}{where}", file=out)
        for cause in p.trace["causes"]:
            print(f"  wrapped by {cause}", file=out)
    if known and known["last"]:
        last = known["last"]
        print(f"  seen {known['times_before']} time(s) before, last in {last['source']} "
              f"({last['when'][:19]})", file=out)  # fmt: skip
    if known and known["fix"]:
        print(f"  fixed before by: {known['fix']}", file=out)
    print(f"  id: {p.fingerprint}", file=out)


def print_analysis(
    a: Analysis, source: str, known: dict[str, Any], limit: int, window_minutes: int
) -> None:
    print(
        f"{source}: {a.n_lines:,} lines, format {a.format}, {len(a.patterns):,} patterns, "
        f"{a.n_errors:,} error lines in {len(a.errors):,} patterns"
    )
    if a.first_ts:
        print(f"from {_time(a.first_ts)} to {_time(a.last_ts)}, {len(a.windows):,} time windows "
              f"of {window_minutes} min with lines")  # fmt: skip
    if not a.errors:
        print("No error lines found.")
        return
    worst = max(a.windows, key=lambda w: w.n_errors, default=None)
    if worst is not None and worst.n_errors and len(a.windows) > 1:
        at = _time(worst.start) if worst.start else f"lines {worst.first_line}-{worst.last_line}"
        print(f"most errors in one window: {worst.n_errors:,} of {worst.n_lines:,} lines, {at}")
    for p in a.errors[:limit]:
        print_problem(p, source, known.get(p.fingerprint), sys.stdout)
    if len(a.errors) > limit:
        print(f"\n{len(a.errors) - limit} more error patterns (--limit shows more)")


# --- analyze ----------------------------------------------------------------------------


def cmd_analyze(args: argparse.Namespace) -> int:
    started = time.perf_counter()
    if args.file == "-":
        source = "stdin"
        a = analyse((line.rstrip("\r\n") for line in sys.stdin), args.window)
    else:
        path = Path(args.file)
        if not path.is_file():
            print(f"log-agent: {path} is not a file", file=sys.stderr)
            return 2
        source = path.name
        a = analyse_file(path, args.window, args.last)
    known = {} if args.no_memory else IncidentMemory().record(a.errors, source)
    if args.json:
        seconds = round(time.perf_counter() - started, 2)
        print(json.dumps({"source": source, "seconds": seconds, "known": known, **a.as_dict()}))
    else:
        print_analysis(a, source, known, args.limit, args.window)
    return 0


# --- watch ------------------------------------------------------------------------------


def _pump(stream: TextIO, out: TextIO, q: queue.Queue) -> None:
    for raw in iter(stream.readline, ""):
        out.write(raw)
        out.flush()
        q.put(raw.rstrip("\r\n"))
    q.put(None)


def _follow(path: Path, q: queue.Queue, stop: threading.Event) -> None:
    """Lines added to a file from now on. A file that gets shorter was rotated or cleared,
    so it is read from its start again. A half-written last line waits for its end."""
    fh, half = None, ""
    from_start = not path.exists()  # a file that appears later is new: read all of it
    try:
        while not stop.is_set():
            if fh is None:
                if not path.exists():
                    stop.wait(0.5)
                    continue
                fh = path.open(encoding=encoding_of(path), errors="replace", newline="\n")
                if not from_start:
                    fh.seek(0, os.SEEK_END)
            line = fh.readline()
            if line:
                half += line
                if half.endswith("\n"):
                    q.put(half.rstrip("\r\n"))
                    half = ""
                continue
            stop.wait(0.25)
            size = path.stat().st_size if path.exists() else -1
            if size < os.fstat(fh.fileno()).st_size or size < _position(fh):
                fh.close()
                fh, half, from_start = None, "", True
    finally:
        if fh is not None:
            fh.close()


def _position(fh: TextIO) -> int:
    return fh.buffer.tell()


def watch(
    q: queue.Queue,
    n_streams: int,
    report: Callable[[Pattern], None],
    window_minutes: int = 1,
    quiet: float = 1.0,
) -> Analysis:
    """Read lines from the queue until every stream has ended (None), and report each
    error pattern once, as soon as the stream pauses for `quiet` seconds or, on a stream
    that never pauses, every 5 * quiet seconds."""
    analyzer = Analyzer(window_minutes, now=datetime.now)
    reported: set[int] = set()

    def tell() -> None:
        for p in analyzer.result().errors:
            if p.template_id not in reported:
                reported.add(p.template_id)
                report(p)

    new: list[str] = []
    waiting = False  # lines fed but not flushed
    last_line = last_told = time.monotonic()
    while n_streams:
        try:
            item = q.get(timeout=min(0.25, quiet))
            if item is None:
                n_streams -= 1
            else:
                new.append(item)
                last_line = time.monotonic()
        except queue.Empty:
            pass
        now = time.monotonic()
        paused = now - last_line >= quiet
        if new and (paused or now - last_told >= 5 * quiet):
            analyzer.feed(new)
            new, waiting = [], True
            last_told = now
            if not paused:
                tell()
        if waiting and paused:
            analyzer.flush()
            waiting = False
            tell()
    if new:
        analyzer.feed(new)
    analyzer.flush()
    tell()
    return analyzer.result()


def cmd_watch(args: argparse.Namespace) -> int:
    q: queue.Queue = queue.Queue()
    memory = None if args.no_memory else IncidentMemory()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if bool(args.file) == bool(command):
        print("log-agent watch: give either --file PATH or a command after --", file=sys.stderr)
        return 2
    proc = None
    stop = threading.Event()
    if args.file:
        source = Path(args.file).name
        threading.Thread(target=_follow, args=(Path(args.file), q, stop), daemon=True).start()
        print(f"log-agent: following {args.file} (Ctrl+C to stop)", file=sys.stderr)
    else:
        source = " ".join(command)[:60]
        try:
            proc = subprocess.Popen(
                command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                encoding="utf-8", errors="replace", bufsize=1,
            )  # fmt: skip
        except OSError as exc:
            print(f"log-agent: cannot run {command[0]}: {exc}", file=sys.stderr)
            return 2
        for stream, out in ((proc.stdout, sys.stdout), (proc.stderr, sys.stderr)):
            threading.Thread(target=_pump, args=(stream, out, q), daemon=True).start()

    def report(p: Pattern) -> None:
        known = memory.record([p], source) if memory else {}
        print_problem(p, source, known.get(p.fingerprint), sys.stderr)

    try:
        a = watch(q, 1 if args.file else 2, report, args.window, args.quiet)
    except KeyboardInterrupt:
        stop.set()
        if proc is None:
            return 0
        proc.terminate()
        return proc.wait()
    print(f"\nlog-agent: {a.n_lines:,} lines, {a.n_errors:,} error lines in "
          f"{len(a.errors):,} patterns", file=sys.stderr)  # fmt: skip
    return proc.wait() if proc else 0


# --- memory and models ------------------------------------------------------------------


def cmd_fixed(args: argparse.Namespace) -> int:
    try:
        entry = IncidentMemory().set_fix(args.id, args.text)
    except KeyError:
        print(f"log-agent: no remembered problem has the id {args.id}", file=sys.stderr)
        return 2
    print(f"{entry['pattern'][:200]}\n  fixed by: {entry['fix'] or '(note removed)'}")
    return 0


def cmd_usage(args: argparse.Namespace) -> int:
    # One row per quota: per model for Groq and Gemini, one for all OpenRouter models.
    quotas = {p.budget_key: p.limits for p in load_providers().values() if p.cloud}
    rows = Budget().report(quotas)
    if args.json:
        print(json.dumps(rows, indent=1))
        return 0
    if not rows:
        print("No cloud provider is configured (see `log-agent setup`).")
    for r in rows:
        cool = f", cooling down {r['cooldown_s']} s" if r["cooldown_s"] else ""
        print(
            f"{r['provider']:<44} today {r['requests_today']}/{r['requests_per_day'] or '-'} "
            f"requests, {r['tokens_today']:,}/{r['tokens_per_day'] or '-'} tokens; this minute "
            f"{r['requests_this_minute']}/{r['requests_per_minute'] or '-'}; "
            f"resets {r['resets_at']}{cool}"
        )
    return 0


def cmd_providers(args: argparse.Namespace) -> int:
    out = [
        {"provider": p.name, "model": p.model, "cloud": p.cloud, "lite": not p.strong,
         "limits": p.limits.__dict__}
        for p in load_providers().values()
    ]  # fmt: skip
    if args.json:
        print(json.dumps(out, indent=1))
        return 0
    for p in out:
        lim = p["limits"]
        print(f"{p['provider']:<44} {'cloud' if p['cloud'] else 'local':<6} rpm={lim['rpm']} "
              f"rpd={lim['rpd']} tpm={lim['tpm']} tpd={lim['tpd']}")  # fmt: skip
    return 0


def cmd_setup(args: argparse.Namespace) -> int:
    path = state_dir() / "config.env"
    if path.exists():
        print(f"{path} already exists; edit it to change keys or limits.")
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(CONFIG_TEMPLATE, encoding="utf-8")
    print(f"Created {path}. Add your API keys there (they stay on this machine).")
    return 0


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be 1 or more")
    return value


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="log-agent", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    def common(sp: argparse.ArgumentParser) -> None:
        sp.add_argument(
            "--window", type=_positive, default=1, help="time window length in minutes (1)"
        )
        sp.add_argument(
            "--no-memory", action="store_true", help="do not remember or look up past problems"
        )

    a = sub.add_parser("analyze", help="find the problems in a log file")
    a.add_argument("file", help="log file, or - for stdin")
    a.add_argument("--last", type=_positive, help="read only the last N lines of the file")
    a.add_argument("--limit", type=_positive, default=10, help="error patterns to print (10)")
    a.add_argument("--json", action="store_true", help="print everything as one JSON document")
    common(a)
    a.set_defaults(func=cmd_analyze)

    w = sub.add_parser("watch", help="follow a log file, or run a program, and report problems")
    w.add_argument("--file", help="follow this log file instead of running a program")
    w.add_argument("--quiet", type=float, default=1.0, help="seconds of silence before reporting")
    common(w)
    w.add_argument("command", nargs=argparse.REMAINDER, help="-- program to run")
    w.set_defaults(func=cmd_watch)

    f = sub.add_parser("fixed", help="note what fixed a problem; shown when it comes back")
    f.add_argument("id", help="the id printed with the problem")
    f.add_argument("text", help="what fixed it (empty text removes the note)")
    f.set_defaults(func=cmd_fixed)

    for name, func, text in (
        ("usage", cmd_usage, "cloud model use today, per model"),
        ("providers", cmd_providers, "configured models and their limits"),
    ):
        sp = sub.add_parser(name, help=text)
        sp.add_argument("--json", action="store_true")
        sp.set_defaults(func=func)
    sub.add_parser("setup", help="create ~/.log-agent/config.env").set_defaults(func=cmd_setup)
    return p


def main(argv: list[str] | None = None) -> int:
    load_config_env()
    args = build_parser().parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
