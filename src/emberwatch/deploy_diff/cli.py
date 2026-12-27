"""Command line entry point:  uv run emberwatch diff <command>

Commands
  range    first and last minute of the loaded log
  suggest  candidate deploy times: minutes where the share of error lines jumps most
  run      compare the window before a deploy time with the window after it, and save it
  runs     list saved diffs
  show     print one saved diff

The stored logs (HDFS_v1, or BGL with --dataset BGL) have no deploy events, so every deploy
time is a simulated deploy: either typed (--at) or taken from the suggest list (--suggested N).
Run `dbt build` first: the diff reads the dbt tables template_minute_counts,
template_error_flags and minute_totals.

`run` then asks the agent (a language model, with runbook retrieval) for a plain-English
summary, likely cause and next step, and stores the summary with the diff. If the model
is not reachable the diff is still saved, without a summary; explain it later with
`emberwatch explain diff <diff_id>`. Use --no-explain to skip the model call.
"""

from __future__ import annotations

import argparse
import sys
import uuid
from datetime import datetime

from psycopg import sql

from emberwatch import db
from emberwatch.config import Settings, load_settings
from emberwatch.deploy_diff import store
from emberwatch.deploy_diff.suggest import Candidate, suggest
from emberwatch.deploy_diff.windows import (
    DiffResult,
    TemplateChange,
    WindowSpec,
    data_range,
    run_diff,
    truncate_to_minute,
)
from emberwatch.ingestion.datasets import DATASETS, SERVED_DATASET
from emberwatch.state import load_config_env

SYMBOL = {"new": "+", "spike": "^", "vanished": "-"}
NO_SUMMARY = "(no summary yet)"


def parse_time(text: str) -> datetime:
    """Accept '2008-11-10 21:00', '2008-11-10T21:00:30' and similar ISO forms."""
    try:
        return datetime.fromisoformat(text.strip())
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"cannot read time {text!r}; use the form 2008-11-10 21:00"
        ) from exc


def format_change(c: TemplateChange) -> str:
    ratio = "new" if c.ratio is None else f"x{c.ratio:.1f}"
    note = ""
    if c.change == "new":
        note = "  (seen earlier in the log)" if c.seen_earlier else "  (never seen before)"
    kind = "error" if c.is_error else "info "
    return (
        f"{SYMBOL[c.change]} {c.change:<8} {kind} t{c.template_id:<4} "
        f"{c.n_before:>9,} -> {c.n_after:<9,} {ratio:>7}  {c.template}{note}"
    )


def format_result(result: DiffResult, errors_only: bool) -> list[str]:
    w = result.window
    lines = [
        f"before: {w.start:%Y-%m-%d %H:%M} to {w.at:%H:%M}  {result.lines_before:,} lines, "
        f"{result.error_share_before:.2%} errors",
        f"after:  {w.at:%Y-%m-%d %H:%M} to {w.end:%H:%M}  {result.lines_after:,} lines, "
        f"{result.error_share_after:.2%} errors",
        f"rules: spike = share up at least x{result.spike_ratio:g} and at least "
        f"{result.min_count} lines after",
        "",
    ]
    shown = result.selected(errors_only)
    if not shown:
        lines.append("no changed " + ("error " if errors_only else "") + "templates")
    lines += [format_change(c) for c in shown]
    hidden = len(result.changes) - len(shown)
    if hidden:
        lines.append(f"({hidden} changed non-error templates hidden; add --all-templates)")
    return lines


def _window_args_ok(args) -> bool:
    if args.before < 1 or args.after < 1:
        print("--before and --after must be at least 1 minute")
        return False
    return True


def cmd_range(args, s: Settings) -> int:
    with db.connect(s.database_url) as conn:
        rng = data_range(conn, s.dbt_schema, args.dataset)
    if rng is None:
        print("no log lines loaded")
        return 1
    print(f"log covers {rng[0]:%Y-%m-%d %H:%M} to {rng[1]:%Y-%m-%d %H:%M}")
    return 0


def _suggestions(conn, args, s: Settings) -> list[Candidate]:
    return suggest(
        conn,
        s.dbt_schema,
        before_minutes=args.before,
        after_minutes=args.after,
        top=args.top,
        min_error_lines=args.min_error_lines,
        dataset=args.dataset,
    )


def cmd_suggest(args, s: Settings) -> int:
    if not _window_args_ok(args):
        return 1
    with db.connect(s.database_url) as conn:
        picks = _suggestions(conn, args, s)
    if not picks:
        print("no minute where the error share rises; try shorter windows")
        return 0
    print(f"candidate deploy times ({args.before} min before vs {args.after} min after):")
    for i, c in enumerate(picks, start=1):
        print(
            f"{i}. {c.at:%Y-%m-%d %H:%M}  error share {c.share_before:.2%} -> "
            f"{c.share_after:.2%} (+{c.jump * 100:.2f} pts), "
            f"{c.lines_before:,} -> {c.lines_after:,} lines"
        )
    print('run one with: emberwatch diff run --suggested 1   (or --at "YYYY-MM-DD HH:MM")')
    return 0


def cmd_run(args, s: Settings) -> int:
    if not _window_args_ok(args):
        return 1
    with db.connect(s.database_url) as conn:
        if args.suggested is not None:
            picks = _suggestions(conn, args, s)
            if not 1 <= args.suggested <= len(picks):
                print(f"there are {len(picks)} suggestions; run emberwatch diff suggest")
                return 1
            at, time_source = picks[args.suggested - 1].at, "suggested"
        else:
            at, time_source = truncate_to_minute(args.at), "typed"
            if at != args.at:
                print(f"note: windows use whole minutes, so the deploy time is {at:%H:%M}")
        window = WindowSpec(at, args.before, args.after)
        try:
            result = run_diff(
                conn, s.dbt_schema, window, args.spike_ratio, args.min_count, args.dataset
            )
        except ValueError as exc:
            print(exc)
            return 1
        diff_id = None
        if not args.no_save:
            store.create_tables(conn, s.diff_schema)
            diff_id = store.save_diff(
                conn, s.diff_schema, result, None, time_source, dataset=args.dataset
            )
        print(f"simulated deploy at {at:%Y-%m-%d %H:%M} ({time_source})")
        print("\n".join(format_result(result, errors_only=not args.all_templates)))
        print()
        if diff_id:
            print(f"saved as diff {diff_id}")
        if not args.no_explain:
            explain_run(conn, s, diff_id, window, args)
    return 0


def explain_run(conn, s: Settings, diff_id, window: WindowSpec, args) -> None:
    """Ask the agent for the summary. A failure never loses the saved diff."""
    # Imported here so the diff commands do not load LangGraph, MCP and Presidio
    # when --no-explain is used.
    from emberwatch.agent import service
    from emberwatch.agent.graph import EmberwatchAgent

    print("asking a model for a summary (a local model can take a minute on a CPU)...")
    spec = None
    if diff_id is None:
        spec = {
            "at": f"{window.at:%Y-%m-%d %H:%M}",
            "before_minutes": window.before_minutes,
            "after_minutes": window.after_minutes,
            "spike_ratio": args.spike_ratio,
            "min_count": args.min_count,
            "dataset": args.dataset,
        }
    try:
        result, eid = service.explain_diff(
            conn if diff_id else None, s, EmberwatchAgent(s), diff_id=diff_id, window=spec
        )
    except Exception as exc:  # the diff itself is already saved and printed
        print(f"no summary: {type(exc).__name__}: {exc}")
        if diff_id:
            print(f"explain it later with: emberwatch explain diff {diff_id}")
        return
    print("\n".join(service.format_result(result, eid)))
    if diff_id and result.source == "fallback":
        print(f"no model summary stored; explain it later with: emberwatch explain diff {diff_id}")


def cmd_runs(args, s: Settings) -> int:
    with db.connect(s.database_url) as conn:
        store.create_tables(conn, s.diff_schema)
        rows = conn.execute(
            sql.SQL(
                "SELECT diff_id, dataset, deploy_at, time_source, before_minutes, after_minutes, "
                "summary FROM {}.diff_runs ORDER BY created_at DESC LIMIT %s"
            ).format(sql.Identifier(s.diff_schema)),
            (args.limit,),
        ).fetchall()
    if not rows:
        print("no saved diffs yet; run: emberwatch diff run --suggested 1")
        return 0
    for diff_id, dataset, at, source, before, after, summary in rows:
        print(f"{diff_id}  {dataset:<7}  {at:%Y-%m-%d %H:%M}  {source:<9} {before}/{after} min")
        print(f"    {summary or NO_SUMMARY}")
    return 0


def cmd_show(args, s: Settings) -> int:
    sch = sql.Identifier(s.diff_schema)
    with db.connect(s.database_url) as conn:
        store.create_tables(conn, s.diff_schema)
        run = conn.execute(
            sql.SQL(
                "SELECT deploy_at, time_source, before_minutes, after_minutes, spike_ratio, "
                "min_count, summary FROM {}.diff_runs WHERE diff_id = %s"
            ).format(sch),
            (args.diff_id,),
        ).fetchone()
        if run is None:
            print(f"no diff {args.diff_id}")
            return 1
        where = sql.SQL("AND is_error") if not args.all_templates else sql.SQL("")
        rows = conn.execute(
            sql.SQL(
                "SELECT template_id, template, is_error, change, n_before, n_after, "
                "share_before, share_after, ratio, seen_earlier FROM {}.diff_templates "
                "WHERE diff_id = %s {} ORDER BY array_position(ARRAY['new','spike','vanished'], "
                "change), is_error DESC, n_after DESC, n_before DESC"
            ).format(sch, where),
            (args.diff_id,),
        ).fetchall()
    at, source, before, after, ratio, min_count, summary = run
    print(f"diff {args.diff_id}: simulated deploy at {at:%Y-%m-%d %H:%M} ({source})")
    print(f"windows {before}/{after} min, spike = x{ratio:g} and at least {min_count} lines")
    print()
    for t_id, tpl, is_error, change, nb, na, sb, sa, r, seen in rows:
        print(format_change(TemplateChange(t_id, tpl, is_error, change, nb, na, sb, sa, r, seen)))
    if not rows:
        print("no changed " + ("" if args.all_templates else "error ") + "templates")
    print()
    print(summary or f"{NO_SUMMARY}; run: emberwatch explain diff {args.diff_id}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="emberwatch diff", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)

    def add_windows(sp):
        sp.add_argument("--before", type=int, default=60, help="minutes before (default 60)")
        sp.add_argument("--after", type=int, default=60, help="minutes after (default 60)")

    def add_suggest_options(sp):
        sp.add_argument("--top", type=int, default=5, help="how many candidates (default 5)")
        sp.add_argument(
            "--min-error-lines",
            type=int,
            default=10,
            help="ignore minutes with fewer error lines than this after them (default 10)",
        )

    def add_dataset(sp):
        sp.add_argument(
            "--dataset", choices=sorted(DATASETS), default=SERVED_DATASET, help="default: HDFS_v1"
        )

    rg = sub.add_parser("range", help="time span of the loaded log")
    add_dataset(rg)
    rg.set_defaults(func=cmd_range)

    sg = sub.add_parser("suggest", help="candidate deploy times")
    add_dataset(sg)
    add_windows(sg)
    add_suggest_options(sg)
    sg.set_defaults(func=cmd_suggest)

    r = sub.add_parser("run", help="diff the windows around a deploy time and save it")
    when = r.add_mutually_exclusive_group(required=True)
    when.add_argument("--at", type=parse_time, help='deploy time, e.g. "2008-11-10 21:00"')
    when.add_argument("--suggested", type=int, help="use candidate N from the suggest list")
    add_dataset(r)
    add_windows(r)
    add_suggest_options(r)
    r.add_argument("--spike-ratio", type=float, default=3.0, help="share growth (default 3)")
    r.add_argument("--min-count", type=int, default=10, help="lines after for a spike (10)")
    r.add_argument("--all-templates", action="store_true", help="also show non-error templates")
    r.add_argument("--no-save", action="store_true", help="print only, do not save")
    r.add_argument("--no-explain", action="store_true", help="skip the model summary")
    r.set_defaults(func=cmd_run)

    rs = sub.add_parser("runs", help="list saved diffs")
    rs.add_argument("--limit", type=int, default=10)
    rs.set_defaults(func=cmd_runs)

    sh = sub.add_parser("show", help="print one saved diff")
    sh.add_argument("diff_id", type=uuid.UUID)
    sh.add_argument("--all-templates", action="store_true", help="also show non-error templates")
    sh.set_defaults(func=cmd_show)
    return p


def main(argv: list[str] | None = None) -> int:
    load_config_env()
    args = build_parser().parse_args(argv)
    return args.func(args, load_settings())


if __name__ == "__main__":
    sys.exit(main())
