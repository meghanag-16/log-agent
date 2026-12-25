"""log-agent: find the problems in a log file or a running program.

  log-agent analyze app.log            # incidents and errors of a log file, or - for stdin
  log-agent investigate app.log        # the agent explains the most severe incident
  log-agent investigate BGL --incident 3
  log-agent ask app.log "when did the disk errors start?"
  log-agent compare app.log --at "2026-01-31 14:00"   # before and after a release
  log-agent watch --file server.log    # follow a log file
  log-agent watch -- python app.py     # run a program and watch what it prints
  log-agent fixed 3f2a9c81d0be "restarted the database"   # note what fixed a problem
  log-agent usage                      # cloud model use today, per model
  log-agent providers                  # configured models and limits
  log-agent setup                      # create the settings file for API keys

A log is a file of any format, or one of the stored datasets HDFS_v1 and BGL. analyze,
compare and watch need no model. Settings are read from the environment and from
~/.log-agent/config.env (KEY=VALUE lines).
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

import psycopg

from log_agent.config import load_settings
from log_agent.detection.incidents import SEVERITIES, Incident, find_incidents
from log_agent.llm.budget import Budget
from log_agent.llm.catalog import CATALOG
from log_agent.llm.providers import load_providers
from log_agent.mcp_server import log_checks, tools
from log_agent.memory import IncidentMemory
from log_agent.pipeline.analysis import (
    Analysis,
    Analyzer,
    Pattern,
    analyse,
    analyse_file,
    encoding_of,
)
from log_agent.sources import FileSource, LogSource, SourceCache, StoredSource, dataset_name
from log_agent.state import load_config_env, state_dir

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
# Which models write reports, and which cloud models pick the agent's checks:
# LLM_FIX_ORDER=groq,gemini,openrouter,ollama
# LLM_PLAN_ORDER=groq,gemini,openrouter
""".replace(
    "{model_lists}",
    "\n".join(
        f"# {name.upper()}_MODELS={','.join(m.model for m in models)}"
        for name, models in CATALOG.items()
    ),
)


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


def print_incidents(incidents: list[Incident], patterns: dict[int, Pattern], limit: int) -> None:
    if not incidents:
        print("No incidents: no FATAL lines, new error patterns, spikes or unusual windows.")
        return
    count = {s: sum(i.severity == s for i in incidents) for s in SEVERITIES}
    print(f"\n{len(incidents):,} incident(s): "
          + ", ".join(f"{n:,} {s}" for s, n in count.items() if n))  # fmt: skip
    for i in incidents[:limit]:
        at = (
            f"{_time(i.start)} to {_time(i.end)}"
            if i.start
            else f"lines {i.first_line}-{i.last_line}"
        )
        why = [f"{i.n_fatal:,} FATAL"] if i.n_fatal else []
        why += [f"{len(i.new)} new"] if i.new else []
        why += [f"{len(i.spike)} spiking"] if i.spike else []
        why += ["unusual volume or mix"] if i.unusual else []
        print(f"  {i.number}. {i.severity:<8} {at}  {i.n_errors:,} error lines ({', '.join(why)})")
        if i.patterns:
            print(f"     {patterns[i.patterns[0]].template[:150]}")
    if len(incidents) > limit:
        print(f"  {len(incidents) - limit:,} more (--limit shows more)")


def print_analysis(
    a: Analysis,
    incidents: list[Incident],
    source: str,
    known: dict[str, Any],
    limit: int,
    window_minutes: int,
) -> None:
    print(
        f"{source}: {a.n_lines:,} lines, format {a.format}, {len(a.patterns):,} patterns, "
        f"{a.n_errors:,} error lines in {len(a.errors):,} patterns"
    )
    if a.first_ts:
        print(f"from {_time(a.first_ts)} to {_time(a.last_ts)}, {len(a.windows):,} time windows "
              f"of {window_minutes} min with lines")  # fmt: skip
    by_id = {p.template_id: p for p in a.patterns}
    if not a.errors:
        print("No error lines found.")
        if incidents:  # windows that stand out without an error line
            print_incidents(incidents, by_id, limit)
        return
    worst = max(a.windows, key=lambda w: w.n_errors, default=None)
    if worst is not None and worst.n_errors and len(a.windows) > 1:
        at = _time(worst.start) if worst.start else f"lines {worst.first_line}-{worst.last_line}"
        print(f"most errors in one window: {worst.n_errors:,} of {worst.n_lines:,} lines, {at}")
    print_incidents(incidents, by_id, limit)
    print("\nError patterns, the most frequent first:")
    for p in a.errors[:limit]:
        print_problem(p, source, known.get(p.fingerprint), sys.stdout)
    if len(a.errors) > limit:
        print(f"\n{len(a.errors) - limit} more error patterns (--limit shows more)")


# --- analyze ----------------------------------------------------------------------------


def cmd_analyze(args: argparse.Namespace) -> int:
    started = time.perf_counter()
    if dataset_name(args.file) and not Path(args.file).is_file():
        return _analyze_stored(args)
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
    incidents = find_incidents(a.windows, args.window)
    if args.json:
        seconds = round(time.perf_counter() - started, 2)
        print(
            json.dumps(
                {
                    "source": source,
                    "seconds": seconds,
                    "known": known,
                    **a.as_dict(),
                    "incidents": [i.as_dict() for i in incidents],
                }
            )
        )
    else:
        print_analysis(a, incidents, source, known, args.limit, args.window)
    return 0


def _analyze_stored(args: argparse.Namespace) -> int:
    source = open_log(args)
    if args.json:
        incidents = [i.as_dict() for i in source.incidents]
        print(json.dumps(log_checks.log_overview(source) | {"incidents": incidents}))
        return 0
    o = log_checks.log_overview(source)
    print(f"{source.name}: {o['n_lines']:,} lines, {o['n_patterns']:,} patterns, "
          f"{o['n_errors']:,} error lines in {o['n_error_patterns']:,} patterns, "
          f"from {o['first_ts']} to {o['last_ts']}")  # fmt: skip
    print_incidents(source.incidents, source.patterns, args.limit)
    return 0


# --- investigate, ask, compare ------------------------------------------------------------


def open_log(args: argparse.Namespace) -> LogSource:
    """The log the command names: a file, or a stored dataset by its name."""
    path = Path(args.file)
    if path.is_file():
        return FileSource(path, minutes=args.window, last=args.last)
    if name := dataset_name(args.file):
        return StoredSource(load_settings(), name, args.window)
    raise ValueError(f"{args.file} is not a file, and not HDFS_v1 or BGL")


def _run_agent(args: argparse.Namespace, run: Callable[[Any, str], Any]) -> int:
    from log_agent.agent.investigate import Investigator  # slow to import

    source = open_log(args)
    settings = load_settings()
    logs = SourceCache(settings, tools.resolve_path, args.window)
    logs.add(source)
    if not args.json:
        print("Running the checks and asking a model (a local one can take a few minutes)...")
    result = run(Investigator(settings, logs=logs), source.name)
    if args.json:
        print(json.dumps(result.as_dict()))
    else:
        print_investigation(result)
    return 0


def cmd_investigate(args: argparse.Namespace) -> int:
    return _run_agent(args, lambda agent, log: agent.investigate(log, args.incident))


def cmd_ask(args: argparse.Namespace) -> int:
    return _run_agent(args, lambda agent, log: agent.ask(log, args.question))


def print_investigation(r: Any) -> None:
    report = r.report
    if r.question:
        print(f"\n{report.answer}")
    else:
        print(f"\nIncident {r.incident} of {r.log}")
        print(f"summary:      {report.summary}")
        print(f"likely cause: {report.likely_cause}")
        print(f"confidence:   {report.confidence}")
        print("next steps:")
        for n, step in enumerate(report.next_steps, start=1):
            print(f"  {n}. {step}")
        past = next((e.result for e in r.evidence if e.check == "past_incidents"), {})
        for k in past.get("known", []):
            seen = k["last_seen"] and f"seen in {k['seen_in_other_logs']} other log(s), last in "
            notes = [f"{seen}{k['last_seen']}"] if seen else []
            notes += [f"fixed before by: {k['fixed_by']}"] if k["fixed_by"] else []
            if notes:
                print(f"known problem: {k['template'][:100]}: {'; '.join(notes)}")
        if r.problem_id:
            print(f'when solved:  log-agent fixed {r.problem_id} "what fixed it"')
    print("\nchecks (* = used in the answer):")
    for e in r.evidence:
        mark = "*" if e.id in report.evidence else " "
        shown = ", ".join(f"{k}={' '.join(str(v).split())[:60]}" for k, v in e.args.items())
        failed = "" if e.ok else f"  FAILED: {e.text}"
        print(f" {mark}{e.id} {e.check}({shown}), chosen by: {e.chosen_by}{failed}")
    by = r.model or "rules, because no model gave a valid answer"
    print(f"\nanswered by {by} in {r.seconds:.1f} s; runbooks: {', '.join(r.runbook_ids) or '-'}; "
          f"{r.masked_values} values masked")  # fmt: skip
    for flag in r.injection_flags:
        print(f"WITHHELD from the model ({', '.join(flag['rules'])}): {flag['text'][:120]}")
    for note in [*r.problems, *r.warnings]:
        print(f"note: {note}")


def cmd_compare(args: argparse.Namespace) -> int:
    out = log_checks.compare_before_after(open_log(args), args.incident, args.at, args.minutes)
    if args.json:
        print(json.dumps(out))
        return 0
    print(f"{args.minutes} minutes before and after {out['compared_at']}: "
          f"{out['lines_before']:,} -> {out['lines_after']:,} lines, error lines "
          f"{out['error_share_before']:.2%} -> {out['error_share_after']:.2%}")  # fmt: skip
    if not out["changes"]:
        print("No error pattern is new, gone or far more frequent.")
    for c in out["changes"]:
        ratio = f", share of lines x{c['share_ratio']:g}" if c["share_ratio"] else ""
        print(f"  {c['change']:<8} {c['n_before']:,} -> {c['n_after']:,}{ratio}: "
              f"{c['template'][:150]}")  # fmt: skip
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

    def window(sp: argparse.ArgumentParser) -> None:
        sp.add_argument(
            "--window", type=_positive, default=1, help="time window length in minutes (1)"
        )

    def common(sp: argparse.ArgumentParser) -> None:
        window(sp)
        sp.add_argument(
            "--no-memory", action="store_true", help="do not remember or look up past problems"
        )

    a = sub.add_parser("analyze", help="find the incidents and errors of a log")
    a.add_argument("file", help="log file, HDFS_v1 or BGL, or - for stdin")
    a.add_argument("--last", type=_positive, help="read only the last N lines of the file")
    a.add_argument(
        "--limit", type=_positive, default=10, help="incidents and patterns to print (10)"
    )
    a.add_argument("--json", action="store_true", help="print everything as one JSON document")
    common(a)
    a.set_defaults(func=cmd_analyze)

    def on_log(name: str, func: Callable[[argparse.Namespace], int], text: str):
        sp = sub.add_parser(name, help=text)
        sp.add_argument("file", help="log file, HDFS_v1 or BGL")
        sp.add_argument("--last", type=_positive, help="read only the last N lines of a file")
        sp.add_argument("--json", action="store_true", help="print one JSON document")
        window(sp)
        sp.set_defaults(func=func)
        return sp

    i = on_log("investigate", cmd_investigate, "let the agent explain an incident of a log")
    i.add_argument("--incident", type=_positive, default=1, help="its number in analyze (1)")
    q = on_log("ask", cmd_ask, "ask a question about a log in plain words")
    q.add_argument("question")
    c = on_log("compare", cmd_compare, "error patterns before and after a time or an incident")
    where = c.add_mutually_exclusive_group(required=True)
    where.add_argument("--at", help='a time such as a release, "YYYY-MM-DD HH:MM"')
    where.add_argument("--incident", type=_positive, help="the start of this incident")
    c.add_argument("--minutes", type=_positive, default=60, help="minutes on each side (60)")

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
    try:
        return args.func(args)
    except (LookupError, ValueError, RuntimeError, OSError, psycopg.Error) as exc:
        print(f"log-agent: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
