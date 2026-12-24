"""Command line entry point:  uv run --env-file .env log-agent-ingest <command>

Commands
  download   download HDFS_v1 and BGL from Zenodo and extract them to data/raw/<name>/
  init-db    create the ingestion tables (also done automatically by the other commands)
  batch      load a dataset (data/raw/<name>/ or any folder or file given with --path)
  labels     load the block labels of HDFS_v1
  status     print row counts, lines without a time and ingest speed per dataset
  reset      remove a dataset so that batch loads it again from scratch
  accuracy   template accuracy of HDFS and BGL on Loghub's labelled 2,000-line samples
  refresh-params
             rewrite stored params that lag their final Drain3 template (batch already
             does this for the templates that changed during its run)
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from psycopg import sql

from log_agent import db
from log_agent.config import Settings, load_settings
from log_agent.ingestion import datasets
from log_agent.ingestion import download as dl

DATA_DIR = Path("data/raw")


def _connect_ready(s: Settings):
    conn = db.connect(s.database_url)
    db.create_tables(conn, s.raw_schema)
    return conn


def _db_now(conn):
    return conn.execute("SELECT now()").fetchone()[0]


def _refresh_changed(conn, s: Settings, started) -> None:
    """Templates that Drain3 generalised during this run can leave earlier lines with
    outdated params; fix those lines now, so raw_logs.params stays correct."""
    from log_agent.ingestion.params_refresh import changed_templates, refresh_params

    ids = changed_templates(conn, s.raw_schema, started)
    if ids:
        r = refresh_params(conn, s.raw_schema, ids, log=lambda *_: None)
        print(f"params: {r.rows_updated:,} rows updated in {r.templates_checked} changed templates")


def _locked(conn) -> bool:
    if db.try_ingest_lock(conn):
        return True
    print("another ingest is already running (it holds the ingest lock); try again later")
    return False


def cmd_download(args, s: Settings) -> int:
    names = args.datasets or list(datasets.DATASETS)
    try:
        chosen = [datasets.get(n) for n in names]
    except KeyError as exc:
        print(exc.args[0])
        return 2
    failed: list[str] = []
    for d in chosen:
        print(f"== {d.name}")
        try:
            archive = dl.download(d.url, DATA_DIR / d.archive)
            files = dl.extract(archive, DATA_DIR / d.name)
        except (OSError, ValueError) as exc:  # one bad download must not stop the rest
            print(f"{d.name}: FAILED: {exc}")
            failed.append(d.name)
            continue
        size = sum(f["bytes"] for f in files) / 2**20
        print(f"{d.name}: {len(files)} files, {size:,.0f} MiB in {DATA_DIR / d.name}")
    if failed:
        print("failed: " + ", ".join(failed) + " (run the same command again to retry them)")
        return 1
    return 0


def cmd_init_db(args, s: Settings) -> int:
    with _connect_ready(s):
        print(f"tables ready in schema {s.raw_schema}")
    return 0


def cmd_batch(args, s: Settings) -> int:
    from log_agent.ingestion.batch import ingest

    root = args.path or DATA_DIR / args.dataset
    if not root.exists():
        print(f"{root} not found; run `log-agent-ingest download {args.dataset}` or pass --path")
        return 2
    with _connect_ready(s) as conn:
        if not _locked(conn):
            return 1
        started = _db_now(conn)
        try:
            r = ingest(
                conn,
                s.raw_schema,
                args.dataset,
                root,
                batch_size=args.batch_size,
                max_lines=args.max_lines,
            )
        except FileNotFoundError as exc:
            print(exc)
            return 2
        _refresh_changed(conn, s, started)
    print(
        f"done: {r.lines_seen:,} lines read, {r.rows_inserted:,} new rows, "
        f"{r.lines_skipped:,} blank or already loaded lines skipped, "
        f"{r.session_links_inserted:,} new session links"
    )
    return 0


def cmd_labels(args, s: Settings) -> int:
    from log_agent.ingestion.labels import load_labels

    with _connect_ready(s) as conn:
        try:
            n = load_labels(conn, s.raw_schema, args.dataset, args.path or DATA_DIR / args.dataset)
        except (FileNotFoundError, ValueError) as exc:
            print(exc)
            return 2
    print(f"{args.dataset}: {n:,} labelled sessions")
    return 0


_STATUS = """
SELECT r.dataset, count(*) AS lines, count(DISTINCT r.source) AS files,
       count(r.label) AS labelled_lines, count(*) FILTER (WHERE r.ts IS NULL) AS untimed,
       (SELECT count(*) FROM {s}.templates t WHERE t.dataset = r.dataset) AS templates,
       (SELECT count(*) FROM {s}.session_labels l WHERE l.dataset = r.dataset) AS labelled_sessions,
       (SELECT sum(lines) / nullif(sum(seconds), 0) FROM {s}.ingest_runs i
         WHERE i.dataset = r.dataset) AS lines_per_second
FROM {s}.raw_logs r GROUP BY r.dataset ORDER BY r.dataset
"""


def cmd_status(args, s: Settings) -> int:
    with _connect_ready(s) as conn:
        rows = conn.execute(sql.SQL(_STATUS).format(s=sql.Identifier(s.raw_schema))).fetchall()
    if not rows:
        print("no data yet; run `log-agent-ingest batch <dataset>`")
    for ds, lines, files, line_labels, untimed, templates, sessions, rate in rows:
        speed = f", ingested at {rate:,.0f} lines/s" if rate else ""
        print(
            f"{ds}: {lines:,} lines in {files:,} files, {templates:,} templates, "
            f"{sessions:,} labelled sessions, {line_labels:,} labelled lines, "
            f"{untimed:,} without a time{speed}"
        )
    return 0


def cmd_reset(args, s: Settings) -> int:
    if not args.yes:
        print(f"this deletes every stored line, template and label of {args.dataset}; "
              "add --yes to do it")  # fmt: skip
        return 2
    with _connect_ready(s) as conn:
        if not _locked(conn):
            return 1
        n = db.delete_dataset(conn, s.raw_schema, args.dataset)
    if not n:
        print(f"no lines stored for {args.dataset} (names are case-sensitive; see status)")
        return 1
    print(f"{args.dataset}: {n:,} lines removed; run batch (and labels) to load it again")
    return 0


def cmd_accuracy(args, s: Settings) -> int:
    from log_agent.ingestion import accuracy

    names = args.datasets or list(accuracy.SAMPLE_NAMES)
    unknown = [n for n in names if n not in accuracy.SAMPLE_NAMES]
    if unknown:
        print("no labelled sample for: " + ", ".join(unknown))
        return 2
    scores: list[float] = []
    for name in names:
        try:
            lines, truth = accuracy.fetch_sample(name, args.cache)
        except (OSError, ValueError) as exc:
            print(f"{name}: FAILED: {exc}")
            return 1
        scores.append(accuracy.score(name, lines, truth))
        print(f"{name:<12} {scores[-1]:.3f}  ({len(set(truth))} true templates)")
    print(f"{'mean':<12} {sum(scores) / len(scores):.3f}")
    return 0


def cmd_refresh_params(args, s: Settings) -> int:
    import time

    from log_agent.ingestion.params_refresh import refresh_params

    with _connect_ready(s) as conn:
        if not _locked(conn):
            return 1
        t0 = time.perf_counter()
        r = refresh_params(conn, s.raw_schema)
    print(
        f"done: {r.templates_checked} templates checked, {r.rows_updated:,} rows updated "
        f"in {time.perf_counter() - t0:.1f} s"
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="log-agent-ingest", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)

    d = sub.add_parser("download", help="download and extract HDFS_v1 and BGL")
    d.add_argument("datasets", nargs="*", help="default: " + ", ".join(datasets.DATASETS))
    d.set_defaults(func=cmd_download)

    sub.add_parser("init-db", help="create the ingestion tables").set_defaults(func=cmd_init_db)

    b = sub.add_parser("batch", help="load a dataset in batches (resumes where it stopped)")
    b.add_argument("dataset", help="HDFS_v1, BGL, or any name for your own logs with --path")
    b.add_argument("--path", type=Path, help="folder or file (default: data/raw/<dataset>)")
    b.add_argument("--batch-size", type=int, default=20_000)
    b.add_argument("--max-lines", type=int, help="stop each file after this line number")
    b.set_defaults(func=cmd_batch)

    lab = sub.add_parser("labels", help="load the block labels of HDFS_v1")
    lab.add_argument("dataset", nargs="?", default="HDFS_v1")
    lab.add_argument("--path", type=Path, help="folder holding the label file")
    lab.set_defaults(func=cmd_labels)

    sub.add_parser("status", help="row counts and ingest speed per dataset").set_defaults(
        func=cmd_status
    )
    reset = sub.add_parser("reset", help="remove a dataset so that batch loads it again")
    reset.add_argument("dataset")
    reset.add_argument("--yes", action="store_true", help="confirm the delete")
    reset.set_defaults(func=cmd_reset)
    acc = sub.add_parser("accuracy", help="grouping accuracy on Loghub's labelled samples")
    acc.add_argument("datasets", nargs="*", help="default: HDFS_v1 BGL")
    acc.add_argument("--cache", type=Path, default=Path("data/loghub_2k"))
    acc.set_defaults(func=cmd_accuracy)
    sub.add_parser(
        "refresh-params", help="rewrite params that lag their final template"
    ).set_defaults(func=cmd_refresh_params)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args, load_settings())


if __name__ == "__main__":
    sys.exit(main())
