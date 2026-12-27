"""Score the incident rules and the written reports.

uv run --group evals emberwatch evals all   # every score of the README, one after the other
uv run emberwatch evals incidents     # F1 of the rules on BGL; fails below the limit
uv run --group evals emberwatch evals reports
                                     # DeepEval: one model writes, another one judges
"""

from __future__ import annotations

import argparse
import importlib
import sys
import tempfile
from importlib.util import find_spec
from pathlib import Path

import psycopg

from emberwatch.config import load_settings
from emberwatch.evals import incidents, reports


def cmd_incidents(args: argparse.Namespace) -> int:
    m = incidents.score()
    ok = m.f1 >= args.min_f1
    print(f"incident rules on BGL: precision {m.precision:.3f}, recall {m.recall:.3f}, "
          f"F1 {m.f1:.3f} ({'at least' if ok else 'BELOW'} {args.min_f1})")  # fmt: skip
    return 0 if ok else 1


def cmd_reports(args: argparse.Namespace) -> int:
    if find_spec("deepeval") is None:
        raise RuntimeError("DeepEval is not installed; run this with: uv run --group evals ...")
    cases = [c for c in reports.load_cases() if not args.case or args.case in c.name]
    if not cases:
        raise ValueError(f"no case has {args.case!r} in its name")
    with tempfile.TemporaryDirectory() as folder:
        out = reports.run(load_settings(), cases, Path(folder), print)
    for r in out["reports"]:
        shown = [f"{k} {r[k]['score']:.2f}" if r[k]["score"] is not None else f"{k} not scored"
                 for k in ("cause", "grounded")]  # fmt: skip
        print(f"\n{r['case']}: {', '.join(shown)}")
        for k in ("cause", "grounded"):
            print(f"  {k}: {r[k]['reason']}")
    print(f"\nmean: {out['mean']}, {out['cases']} case(s), {out['skipped']} skipped; "
          f"saved to {reports.RESULTS}")  # fmt: skip
    return 0


# title, module, arguments. Each needs more than the one before: nothing, the network, the
# loaded datasets, Ollama, keys of two cloud providers.
SCORES = (
    ("Incidents on BGL, from the file in evals/", "emberwatch.evals.cli", ["incidents"]),
    ("Grouping lines into patterns", "emberwatch.ingestion.cli", ["accuracy"]),
    ("Faulty blocks of HDFS_v1", "emberwatch.detection.cli", ["train"]),
    ("Incidents on BGL against other methods", "emberwatch.detection.cli", ["windows"]),
    ("Finding the right runbook", "emberwatch.agent.cli", ["eval", "--mode", "all"]),
    ("Explaining incidents", "emberwatch.evals.cli", ["reports"]),
)


def cmd_all(args: argparse.Namespace) -> int:
    """A score whose needs are missing is skipped and named at the end."""
    skipped, failed = [], []
    for title, module, command in SCORES:
        print(f"\n== {title}", flush=True)
        try:
            if importlib.import_module(module).main(command):
                # Only the first one has a limit to fall below; the others said what they lack.
                (failed if command == ["incidents"] else skipped).append(title)
        except (LookupError, ValueError, RuntimeError, OSError, psycopg.Error) as exc:
            print(f"skipped: {exc}")
            skipped.append(title)
    print(f"\n{len(SCORES) - len(skipped) - len(failed)} of {len(SCORES)} scores measured")
    for what, titles in (("skipped", skipped), ("FAILED", failed)):
        if titles:
            print(f"{what}: {'; '.join(titles)}")
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="emberwatch evals", description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )  # fmt: skip
    sub = p.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("all", help="every score, skipping those whose needs are missing")
    a.set_defaults(func=cmd_all)
    i = sub.add_parser("incidents", help="score the incident rules on BGL")
    i.add_argument("--min-f1", type=float, default=incidents.MIN_F1)
    i.set_defaults(func=cmd_incidents)
    r = sub.add_parser("reports", help="score the reports of the agent with DeepEval")
    r.add_argument("--case", help="only cases with this text in their name")
    r.set_defaults(func=cmd_reports)
    args = p.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
