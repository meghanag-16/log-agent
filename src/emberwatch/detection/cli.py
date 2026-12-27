"""Command line entry point:  uv run emberwatch detect <command>

Commands
  train      train and evaluate the detectors on one saved split, store the results
  ablation   train both detectors on both splits and print one comparison table
  runs       list stored model runs with their test metrics
  anomalies  list the highest-scoring flagged blocks of a run
  windows    score the incident rules against the alert labels of BGL, next to a search for
             error words, and compare window sizes

Run `dbt build` first: training reads the dbt tables session_event_counts and session_splits
(HDFS_v1 sessions, which are its blocks), windows the metrics tables of BGL.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from psycopg import sql

from emberwatch import db
from emberwatch.config import Settings, load_settings
from emberwatch.detection import evaluation, store
from emberwatch.detection.features import SPLIT_COLUMNS
from emberwatch.detection.models import MODEL_NAMES
from emberwatch.detection.runner import results_table, run_detection
from emberwatch.state import project_path

DEFAULT_MODEL_DIR = project_path("data/models")


def cmd_train(args, s: Settings) -> int:
    with db.connect(s.database_url) as conn:
        results = run_detection(
            conn,
            s.dbt_schema,
            s.detection_schema,
            split=args.split,
            models=tuple(args.models),
            seed=args.seed,
            model_dir=None if args.no_save else args.model_dir,
        )
    print()
    print(results_table(results))
    return 0


def cmd_ablation(args, s: Settings) -> int:
    results = []
    with db.connect(s.database_url) as conn:
        for split in ("time", "random"):
            results += run_detection(
                conn,
                s.dbt_schema,
                s.detection_schema,
                split=split,
                seed=args.seed,
                model_dir=None if args.no_save else args.model_dir,
            )
    print()
    print(results_table(results))
    return 0


def cmd_runs(args, s: Settings) -> int:
    with db.connect(s.database_url) as conn:
        store.create_tables(conn, s.detection_schema)
        rows = conn.execute(
            sql.SQL(
                "SELECT run_id, created_at, model, split, precision, recall, f1, n_test "
                "FROM {}.model_runs ORDER BY created_at DESC LIMIT %s"
            ).format(sql.Identifier(s.detection_schema)),
            (args.limit,),
        ).fetchall()
    if not rows:
        print("no runs yet; run: emberwatch detect train")
        return 0
    for run_id, created, model, split, p, r, f1, n_test in rows:
        print(
            f"{run_id}  {created:%Y-%m-%d %H:%M}  {model:<16} {split:<6} "
            f"P {p:.3f}  R {r:.3f}  F1 {f1:.3f}  ({n_test:,} test blocks)"
        )
    return 0


def cmd_anomalies(args, s: Settings) -> int:
    sch = sql.Identifier(s.detection_schema)
    with db.connect(s.database_url) as conn:
        store.create_tables(conn, s.detection_schema)
        run_id = args.run_id
        if run_id is None:
            row = conn.execute(
                sql.SQL(
                    "SELECT run_id FROM {}.model_runs WHERE model = %s "
                    "ORDER BY created_at DESC LIMIT 1"
                ).format(sch),
                (args.model,),
            ).fetchone()
            if row is None:
                print(f"no {args.model} runs yet; run: emberwatch detect train")
                return 1
            run_id = row[0]
        where = sql.SQL("AND split = 'test'") if args.test_only else sql.SQL("")
        rows = conn.execute(
            sql.SQL(
                "SELECT block_id, score, split, is_anomaly FROM {}.anomalies "
                "WHERE run_id = %s {} ORDER BY score DESC, block_id LIMIT %s"
            ).format(sch, where),
            (run_id, args.limit),
        ).fetchall()
    print(f"run {run_id}")
    for block_id, score, part, is_anomaly in rows:
        label = "Anomaly" if is_anomaly else "Normal"
        print(f"{block_id:<28} score {score:.4f}  {part:<5}  label {label}")
    return 0


def cmd_windows(args, s: Settings) -> int:
    print(evaluation.report(evaluation.run(s, args.seed)))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="emberwatch detect", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)

    def add_common(sp):
        sp.add_argument("--seed", type=int, default=42)
        sp.add_argument("--model-dir", type=Path, default=DEFAULT_MODEL_DIR)
        sp.add_argument("--no-save", action="store_true", help="do not write model files")

    t = sub.add_parser("train", help="train and evaluate on one split")
    t.add_argument("--split", choices=sorted(SPLIT_COLUMNS), default="time")
    t.add_argument("--models", nargs="+", choices=MODEL_NAMES, default=list(MODEL_NAMES))
    add_common(t)
    t.set_defaults(func=cmd_train)

    a = sub.add_parser("ablation", help="both models on both splits")
    add_common(a)
    a.set_defaults(func=cmd_ablation)

    r = sub.add_parser("runs", help="list stored runs")
    r.add_argument("--limit", type=int, default=10)
    r.set_defaults(func=cmd_runs)

    an = sub.add_parser("anomalies", help="top flagged blocks of a run")
    an.add_argument("--run-id", help="default: latest run of --model")
    an.add_argument("--model", choices=MODEL_NAMES, default="random_forest")
    an.add_argument("--limit", type=int, default=20)
    an.add_argument("--test-only", action="store_true", help="only blocks from the test part")
    an.set_defaults(func=cmd_anomalies)

    w = sub.add_parser("windows", help="score the incident rules on BGL")
    w.add_argument("--seed", type=int, default=42)
    w.set_defaults(func=cmd_windows)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args, load_settings())


if __name__ == "__main__":
    sys.exit(main())
