"""Emberwatch: find the problems in a log file or a running program.

  emberwatch up                         # start everything and open the dashboard
  emberwatch down                       # stop the demo shop and the containers

  emberwatch analyze server.log         # incidents and errors of a log file, or - for stdin
  emberwatch investigate server.log     # the agent explains the most severe incident
  emberwatch investigate BGL --incident 3
  emberwatch ask server.log "when did the disk errors start?"
  emberwatch search server.log "connection refused"
  emberwatch compare server.log --at "2026-01-31 14:00"   # before and after a release
  emberwatch watch --file server.log    # follow a log file
  emberwatch watch --kubernetes shop    # follow every container of a namespace
  emberwatch watch -- docker compose logs -f postgres   # watch what a program prints
  emberwatch alert-test                 # send a test message to the alert webhook
  emberwatch fixed 3f2a9c81d0be "restarted the database"   # note what fixed a problem
  emberwatch usage                      # cloud model use today, per model
  emberwatch providers                  # configured models and limits
  emberwatch setup                      # create the settings file for API keys

  emberwatch api | dashboard            # the web page and the service behind it
  emberwatch data | detect | diff | explain | evals | demo | guard | check | mcp
                                        # see: emberwatch X --help

A log is a file of any format (also .gz), or one of the stored datasets HDFS_v1 and BGL.
analyze, search, compare and watch need no model. In a short log every error is new; --baseline
usual.log tells what is ordinary there. Settings are read from the environment, from .env in the
project folder and from ~/.emberwatch/config.env (KEY=VALUE lines).
"""

from __future__ import annotations

import argparse
import importlib
import json
import queue
import re
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from typing import Any, TextIO

import psycopg

from emberwatch import kubernetes, live, tracing
from emberwatch.alerts import IncidentWatch, describe, load_webhook
from emberwatch.config import load_settings
from emberwatch.detection.incidents import SEVERITIES, Incident, find_incidents
from emberwatch.llm.budget import Budget
from emberwatch.llm.catalog import CATALOG
from emberwatch.llm.providers import load_providers
from emberwatch.logs.timestamps import NO_YEAR
from emberwatch.mcp_server import log_checks, tools
from emberwatch.memory import IncidentMemory
from emberwatch.pipeline.analysis import (
    Analysis,
    Analyzer,
    Pattern,
    analyse,
    analyse_file,
    read_lines,
)
from emberwatch.report import incident_report
from emberwatch.sources import (
    Affected,
    FileSource,
    LogSource,
    SourceCache,
    StoredSource,
    dataset_name,
)
from emberwatch.state import load_config_env, state_dir

CONFIG_TEMPLATE = """# Emberwatch settings. Lines are KEY=VALUE; the environment overrides them.
# Cloud models are optional. Leave a key empty to not use that provider.
GROQ_API_KEY=
GEMINI_API_KEY=
OPENROUTER_API_KEY=
# Each provider tries several free-tier models, best first (list and limits in
# emberwatch/llm/catalog.py). To change the list, uncomment and edit; an entry may add
# its own limits as model=rpm/rpd/tpm/tpd (- = no limit).
{model_lists}
# Local model (Ollama).
OLLAMA_HOST=http://localhost:11434
LLM_MODEL=qwen3:1.7b
# Which models write reports, and which cloud models pick the agent's checks:
# LLM_FIX_ORDER=groq,gemini,openrouter,ollama
# LLM_PLAN_ORDER=groq,gemini,openrouter
# Which cloud models score the reports; their provider writes none of them:
# LLM_JUDGE_ORDER=gemini
# Alerts for new incidents: an incoming webhook of Slack or Discord, or any address that
# takes a JSON POST, and the lowest severity to send (critical, high, medium, low).
ALERT_WEBHOOK_URL=
ALERT_MIN_SEVERITY=high
# Langfuse records what is done: opened logs, searches, new incidents, commands and each step
# of the agent (masked text). Empty = off. The address of your region is found by itself.
LANGFUSE_PUBLIC_KEY=
LANGFUSE_SECRET_KEY=
LANGFUSE_BASE_URL=https://cloud.langfuse.com
# Faults closer together than this many minutes are one incident:
# INCIDENT_GAP_MINUTES=10
# Words of your logs that mean an error, for lines without a level:
# ERROR_WORDS=
# Confident AI records the same, and shows the scores of `emberwatch evals reports`. Empty = off.
CONFIDENT_API_KEY=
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
        if a.first_ts.year == NO_YEAR:
            print(f"(the log writes no year, so {NO_YEAR} is shown)")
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
        a = analyse((line.rstrip("\r\n") for line in sys.stdin), args.window, _baseline(args))
    else:
        path = Path(args.file)
        if not path.is_file():
            print(f"emberwatch: {path} is not a file", file=sys.stderr)
            return 2
        source = path.name
        a = analyse_file(path, args.window, args.last, baseline=_baseline(args))
    known = {} if args.no_memory else _remember(IncidentMemory(), a.errors, source)
    incidents = find_incidents(a.windows, args.window, a.before)
    by_id = {p.template_id: p for p in a.patterns}
    tracing.event(
        "open log", {"log": source},
        lambda: {"n_lines": a.n_lines, "n_errors": a.n_errors, "n_patterns": len(a.patterns),
                 "n_incidents": len(incidents),
                 "top_incidents": [describe(i, by_id, source) for i in incidents[:5]]},
    )  # fmt: skip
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


def _baseline(args: argparse.Namespace) -> Iterator[str] | None:
    if args.baseline is None:
        return None
    if not args.baseline.is_file():
        raise ValueError(f"{args.baseline} is not a file")
    return read_lines(args.baseline)


def _remember(memory: IncidentMemory, errors: list[Pattern], source: str) -> dict[str, Any]:
    """What was known before; a memory that cannot be written must not cost the result."""
    try:
        return memory.record(errors, source)
    except OSError as exc:
        print(f"emberwatch: not kept in the memory of past problems: {exc}", file=sys.stderr)
        return {}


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


# --- investigate, ask, search, compare ----------------------------------------------------


def open_log(args: argparse.Namespace) -> LogSource:
    """The log the command names: a file, or a stored dataset by its name."""
    path = Path(args.file)
    if path.is_file():
        _baseline(args)  # a wrong path is told before the log is read
        source = FileSource(path, minutes=args.window, last=args.last, baseline=args.baseline)
    elif name := dataset_name(args.file):
        source = StoredSource(load_settings(), name, args.window)
    else:
        raise ValueError(f"{args.file} is not a file, and not HDFS_v1 or BGL")
    tracing.event("open log", {"log": source.name}, lambda: log_checks.log_overview(source))
    return source


def _run_agent(args: argparse.Namespace, run: Callable[[Any, str], Any]) -> int:
    from emberwatch.agent.investigate import Investigator  # slow to import

    source = open_log(args)
    settings = load_settings()
    logs = SourceCache(settings, tools.resolve_path, args.window)
    logs.add(source)
    if not args.json:
        print("Running the checks and asking a model (a local one can take a few minutes)...")
    result = run(Investigator(settings, logs=logs), source.name)
    affected = None
    if result.incident:
        # Read after the investigation and only for the screen: real names never reach a model.
        affected = source.affected(source.incident(result.incident))
    if args.json:
        names = {"affected": affected.__dict__} if affected else {}
        print(json.dumps(result.as_dict() | names))
    else:
        print_investigation(result)
        if affected:
            print_affected(affected)
    if save := getattr(args, "save", None):
        Path(save).write_text(incident_report(source, result), encoding="utf-8")
        print(f"report saved to {save} (without the real names)", file=sys.stderr)
    return 0


def print_affected(a: Affected) -> None:
    for what, found, total in (
        ("machines", a.machines, a.n_machines),
        ("blocks", a.blocks, a.n_blocks),
    ):
        if found:
            more = f" and {total - len(found):,} more" if total > len(found) else ""
            print(f"affected {what} ({total:,}, with their error lines): "
                  + ", ".join(f"{name} ({n:,})" for name, n in found) + more)  # fmt: skip
    if a.note:
        print(f"note: {a.note}")


def cmd_investigate(args: argparse.Namespace) -> int:
    return _run_agent(args, lambda agent, log: agent.investigate(log, args.incident))


def cmd_ask(args: argparse.Namespace) -> int:
    return _run_agent(args, lambda agent, log: agent.ask(log, args.question))


def cmd_search(args: argparse.Namespace) -> int:
    out = log_checks.search_lines(open_log(args), args.text, args.incident, args.limit)
    if args.json:
        print(json.dumps(out))
        return 0
    for ln in out["lines"]:
        print(f"{ln['line_no']}: {ln['ts'] or '-'} {ln['level'] or '-'} {ln['text']}")
    if not out["lines"]:
        print("No line has all of these words.")
    elif len(out["lines"]) == args.limit:
        print(f"(the first {args.limit}; --limit shows more, up to {log_checks.MAX_LINES})")
    return 0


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
            print(f'when solved:  emberwatch fixed {r.problem_id} "what fixed it"')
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


def cmd_watch(args: argparse.Namespace) -> int:
    q: queue.Queue = queue.Queue()
    memory = None if args.no_memory else IncidentMemory()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if sum(map(bool, (args.file, args.kubernetes, command))) != 1:
        print("emberwatch watch: give one of --file PATH, --kubernetes NAMESPACE or a command "
              "after --", file=sys.stderr)  # fmt: skip
        return 2
    webhook = load_webhook()
    proc = None
    stop = threading.Event()
    now = datetime.now
    earlier: list[str] = []
    if args.file:
        path = Path(args.file)
        source, n_streams, start = path.name, 1, live.size_now(path)
        threading.Thread(target=live.follow, args=(path, q, stop, start), daemon=True).start()
        earlier = live.earlier_lines(path, start)
        known = f"; the {len(earlier):,} lines before are known as its usual state"
        print(f"emberwatch: {'following' if path.exists() else 'waiting for'} {path} (Ctrl+C to "
              f"stop){known if earlier else ''}", file=sys.stderr)  # fmt: skip
    elif args.kubernetes:
        n = kubernetes.check(args.kubernetes)
        source, n_streams, now = args.kubernetes, 1, kubernetes.now
        threading.Thread(
            target=kubernetes.follow_pods, args=(args.kubernetes, q, stop), daemon=True
        ).start()
        print(f"emberwatch: following {n} pod(s) of namespace {source} (Ctrl+C to stop)",
              file=sys.stderr)  # fmt: skip
    else:
        source, n_streams = " ".join(command)[:60], 2
        try:
            proc = subprocess.Popen(
                command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                encoding="utf-8", errors="replace", bufsize=1,
            )  # fmt: skip
        except OSError as exc:
            print(f"emberwatch: cannot run {command[0]}: {exc}", file=sys.stderr)
            return 2
        for stream, out in ((proc.stdout, sys.stdout), (proc.stderr, sys.stderr)):
            threading.Thread(target=live.pump, args=(stream, out, q), daemon=True).start()

    def tell(text: str) -> None:
        print(f"emberwatch: {text}", file=sys.stderr)

    analyzer = Analyzer(args.window, now=now)
    if args.baseline:
        analyzer.feed(_baseline(args))
        analyzer.start_over(new_log=True)
    if earlier:
        analyzer.feed(earlier)
        analyzer.start_over()
    incidents = IncidentWatch(source, webhook, tell)
    told: set[int] = set()

    def report() -> None:
        a = analyzer.result()
        for p in a.errors:
            if p.template_id not in told:
                told.add(p.template_id)
                known = _remember(memory, [p], source) if memory else {}
                print_problem(p, source, known.get(p.fingerprint), sys.stderr)
        # A window that is only unusual changes with every new line, so it is not reported.
        found = [i for i in find_incidents(a.windows, args.window, a.before) if i.n_errors]
        patterns = {p.template_id: p for p in a.patterns}
        for i in incidents.update(found, patterns):
            print(f"\nINCIDENT {describe(i, patterns, source)}", file=sys.stderr)

    try:
        live.run(q, n_streams, analyzer, report, args.quiet)
    except KeyboardInterrupt:
        stop.set()
        if proc is not None:
            proc.terminate()
    incidents.send_waiting()
    a = analyzer.result()
    sent = f", {incidents.n_sent} alert(s) sent" if webhook else ""
    tell(f"{a.n_lines:,} lines, {a.n_errors:,} error lines in {len(a.errors):,} patterns{sent}")
    return proc.wait() if proc else 0


def cmd_alert_test(args: argparse.Namespace) -> int:
    webhook = load_webhook()
    if webhook is None:
        raise ValueError("ALERT_WEBHOOK_URL is empty; set it in ~/.emberwatch/config.env")
    webhook.send("Test message from Emberwatch: alerts for new incidents arrive here.")
    print(f"Sent. Incidents of {webhook.min_severity} severity and above are sent.")
    return 0


# --- memory and models ------------------------------------------------------------------


def cmd_fixed(args: argparse.Namespace) -> int:
    try:
        entry = IncidentMemory().set_fix(args.id, args.text)
    except KeyError:
        print(f"emberwatch: no remembered problem has the id {args.id}", file=sys.stderr)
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
        print("No cloud provider is configured (see `emberwatch setup`).")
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


# Commands with arguments of their own: the module whose main(argv) runs them.
GROUPS = {
    "up": ("emberwatch.up", "start everything and open the dashboard"),
    "down": ("emberwatch.down", "stop the demo shop and the containers"),
    "api": ("emberwatch.api.main", "start the service behind the dashboard"),
    "dashboard": ("emberwatch.dashboard.launcher", "start the web page"),
    "data": ("emberwatch.ingestion.cli", "load HDFS_v1 and BGL into PostgreSQL"),
    "detect": ("emberwatch.detection.cli", "train and score the detectors against labels"),
    "diff": ("emberwatch.deploy_diff.cli", "before and after a release, stored HDFS_v1"),
    "explain": ("emberwatch.agent.cli", "explain HDFS blocks; index and score the runbooks"),
    "evals": ("emberwatch.evals.cli", "score the incident rules and the written reports"),
    "demo": ("emberwatch.demo", "the demo shop on Kubernetes: start, break, repair"),
    "guard": ("emberwatch.guardrails.cli", "reader role, prompt injection, answer cache"),
    "check": ("emberwatch.checks", "do the services and the configured keys work"),
    "mcp": ("emberwatch.mcp_server.server", "the read-only checks as an MCP server"),
}


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be 1 or more")
    return value


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="emberwatch", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    def window(sp: argparse.ArgumentParser) -> None:
        sp.add_argument(
            "--window", type=_positive, default=1, help="time window length in minutes (1)"
        )

        sp.add_argument(
            "--baseline", type=Path, metavar="FILE",
            help="a log of the same system from an ordinary time: what is in it is not new",
        )  # fmt: skip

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
    i.add_argument("--save", metavar="FILE", help="also write the report as Markdown")
    q = on_log("ask", cmd_ask, "ask a question about a log in plain words")
    q.add_argument("question")
    s = on_log("search", cmd_search, "lines that have every given word, masked")
    s.add_argument("text", help="words, in any case")
    s.add_argument("--incident", type=_positive, help="only inside this incident")
    s.add_argument("--limit", type=_positive, default=20, help="lines to print (20)")
    c = on_log("compare", cmd_compare, "error patterns before and after a time or an incident")
    where = c.add_mutually_exclusive_group(required=True)
    where.add_argument("--at", help='a time such as a release, "YYYY-MM-DD HH:MM"')
    where.add_argument("--incident", type=_positive, help="the start of this incident")
    c.add_argument("--minutes", type=_positive, default=60, help="minutes on each side (60)")

    w = sub.add_parser("watch", help="follow a live log, report problems and send alerts")
    w.add_argument("--file", help="follow this log file")
    w.add_argument("--kubernetes", metavar="NAMESPACE", help="follow the logs of all its pods")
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
    sub.add_parser("setup", help="create ~/.emberwatch/config.env").set_defaults(func=cmd_setup)
    t = sub.add_parser("alert-test", help="send a test message to the alert webhook")
    t.set_defaults(func=cmd_alert_test)
    for name, (_, text) in GROUPS.items():  # main() hands these over before parsing
        sub.add_parser(name, help=text, add_help=False)
    return p


# They run until they are stopped, and what happens in them is recorded one by one; or they only
# show or make settings.
UNRECORDED = {"up", "down", "api", "dashboard", "mcp", "watch", "check", "setup", "usage",
              "providers"}  # fmt: skip


def _shown(argv: list[str]) -> str:
    """The command for the record: file names without their folders, and masked."""
    return tracing.masked(" ".join(re.split(r"[\\/]", a)[-1] for a in argv))


def _run(argv: list[str]) -> int:
    if argv and argv[0] in GROUPS:
        return importlib.import_module(GROUPS[argv[0]][0]).main(argv[1:])
    args = build_parser().parse_args(argv)
    return args.func(args)


def main(argv: list[str] | None = None) -> int:
    load_config_env()
    argv = sys.argv[1:] if argv is None else argv
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")
    try:
        if not argv or argv[0] in UNRECORDED or {"-h", "--help"} & {*argv} or not tracing.enabled():
            return _run(argv)
        with tracing.step(f"emberwatch {argv[0]}", input=_shown(argv)) as step:
            code = _run(argv)
            step.update(output={"exit code": code})
            return code
    except (LookupError, ValueError, RuntimeError, OSError, psycopg.Error) as exc:
        print(f"emberwatch: {exc}", file=sys.stderr)
        return 1
    finally:
        tracing.flush()


if __name__ == "__main__":
    sys.exit(main())
