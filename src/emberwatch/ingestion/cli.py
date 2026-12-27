"""Command line entry point:  uv run emberwatch data <command>

Commands
  load       everything below for HDFS_v1 and BGL in one go: download, batch, labels, the dbt
             tables, the reader role, the local models and the runbook index. Steps that are
             done already are skipped, so it can be run again after an interruption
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
import subprocess
import sys
from pathlib import Path

from psycopg import sql

from emberwatch import db
from emberwatch.config import Settings, load_settings
from emberwatch.ingestion import datasets
from emberwatch.ingestion import download as dl
from emberwatch.state import PROJECT, project_path

DATA_DIR = project_path("data/raw")


def _connect_ready(s: Settings):
    conn = db.connect(s.database_url)
    db.create_tables(conn, s.raw_schema)
    return conn


def _db_now(conn):
    return conn.execute("SELECT now()").fetchone()[0]


def _refresh_changed(conn, s: Settings, started) -> None:
    """Templates that Drain3 generalised during this run can leave earlier lines with
    outdated params; fix those lines now, so raw_logs.params stays correct."""
    from emberwatch.ingestion.params_refresh import changed_templates, refresh_params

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
    from emberwatch.ingestion.batch import ingest

    root = args.path or DATA_DIR / args.dataset
    if not root.exists():
        print(f"{root} not found; run `emberwatch data download {args.dataset}` or pass --path")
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
        except (FileNotFoundError, ValueError) as exc:  # no log, or a damaged .gz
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
    from emberwatch.ingestion.labels import load_labels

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


def _step(text: str) -> None:
    print(f"\n== {text}", flush=True)


def _count(conn, s: Settings, table: str, dataset: str) -> bool:
    """Whether a table has a row of the dataset."""
    query = sql.SQL("SELECT EXISTS (SELECT 1 FROM {}.{} WHERE dataset = %s)").format(
        sql.Identifier(s.raw_schema), sql.Identifier(table)
    )
    return conn.execute(query, (dataset,)).fetchone()[0]


def _built(s: Settings) -> bool:
    from emberwatch.sources import StoredSource

    try:
        return all(StoredSource(s, name) for name in datasets.DATASETS)
    except db.NotBuilt:
        return False


def cmd_load(args, s: Settings) -> int:
    from emberwatch import up
    from emberwatch.ingestion.batch import log_files
    from emberwatch.ingestion.hosts import fill_hosts

    failed: list[str] = []
    _step("PostgreSQL and Ollama")
    if problem := up.start_containers():
        print(f"not started here ({problem}); using what already runs")
    changed = False
    for name in datasets.DATASETS:
        folder = DATA_DIR / name
        with _connect_ready(s) as conn:
            stored = _count(conn, s, "raw_logs", name)
        if not (folder.is_dir() and log_files(folder)):
            if stored:
                print(f"\n== {name}: stored already, and its files are gone; kept as it is")
                continue
            _step(f"{name}: download")
            args.datasets = [name]
            if cmd_download(args, s):
                failed.append(f"{name}: download")
                continue
        _step(f"{name}: load (goes on where it stopped)")
        args.dataset, args.path, args.batch_size, args.max_lines = name, None, 20_000, None
        with _connect_ready(s) as conn:
            before = _last_run(conn, s)
        if cmd_batch(args, s):
            failed.append(f"{name}: load")
            continue
        with _connect_ready(s) as conn:
            changed |= _last_run(conn, s) != before
            if name == "HDFS_v1" and not _count(conn, s, "session_labels", name):
                _step(f"{name}: labels")
                if cmd_labels(args, s):
                    failed.append(f"{name}: labels")
                changed = True
            if name == "BGL" and (n := fill_hosts(conn, s.raw_schema, name, folder, print)):
                print(f"{name}: machine names added to {n:,} lines")
    _step("dbt tables")
    if changed or not _built(s):
        build = "from dbt.cli.main import cli; cli()"
        options = ["build", "--project-dir", "dbt", "--profiles-dir", "dbt"]
        dbt = [sys.executable, "-c", build, *options]
        if subprocess.run(dbt, cwd=PROJECT).returncode:
            failed.append("dbt tables")
    else:
        print("built already")
    _step("local models")
    if problem := up.pull_models(s):
        failed.append(f"local models: {problem}")
    _step("reader role and runbook index")
    failed += up.prepare_agent(s)
    print()
    if failed:
        print("NOT DONE: " + "; ".join(failed) + "\nRun the same command again to go on.")
        return 1
    print("All loaded. Next: emberwatch investigate BGL --incident 5, or emberwatch up")
    return 0


def _last_run(conn, s: Settings) -> int:
    query = sql.SQL("SELECT coalesce(max(run_id), 0) FROM {}.ingest_runs")
    return conn.execute(query.format(sql.Identifier(s.raw_schema))).fetchone()[0]


def cmd_status(args, s: Settings) -> int:
    with _connect_ready(s) as conn:
        rows = conn.execute(sql.SQL(_STATUS).format(s=sql.Identifier(s.raw_schema))).fetchall()
    if not rows:
        print("no data yet; run `emberwatch data batch <dataset>`")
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
    from emberwatch.ingestion import accuracy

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

    from emberwatch.ingestion.params_refresh import refresh_params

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


def _known(name: str) -> str:
    """bgl means BGL: a second dataset by that name would be empty where BGL is asked for."""
    return next((d for d in datasets.DATASETS if d.lower() == name.lower()), name)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="emberwatch data", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)

    load = sub.add_parser("load", help="all steps for both datasets, in order")
    load.set_defaults(func=cmd_load)
    d = sub.add_parser("download", help="download and extract HDFS_v1 and BGL")
    d.add_argument("datasets", nargs="*", help="default: " + ", ".join(datasets.DATASETS))
    d.set_defaults(func=cmd_download)

    sub.add_parser("init-db", help="create the ingestion tables").set_defaults(func=cmd_init_db)

    b = sub.add_parser("batch", help="load a dataset in batches (resumes where it stopped)")
    b.add_argument(
        "dataset", type=_known, help="HDFS_v1, BGL, or any name for your own logs with --path"
    )
    b.add_argument("--path", type=Path, help="folder or file (default: data/raw/<dataset>)")
    b.add_argument("--batch-size", type=int, default=20_000)
    b.add_argument("--max-lines", type=int, help="stop each file after this line number")
    b.set_defaults(func=cmd_batch)

    lab = sub.add_parser("labels", help="load the block labels of HDFS_v1")
    lab.add_argument("dataset", type=_known, nargs="?", default="HDFS_v1")
    lab.add_argument("--path", type=Path, help="folder holding the label file")
    lab.set_defaults(func=cmd_labels)

    sub.add_parser("status", help="row counts and ingest speed per dataset").set_defaults(
        func=cmd_status
    )
    reset = sub.add_parser("reset", help="remove a dataset so that batch loads it again")
    reset.add_argument("dataset", type=_known)
    reset.add_argument("--yes", action="store_true", help="confirm the delete")
    reset.set_defaults(func=cmd_reset)
    acc = sub.add_parser("accuracy", help="grouping accuracy on Loghub's labelled samples")
    acc.add_argument("datasets", nargs="*", help="default: HDFS_v1 BGL")
    acc.add_argument("--cache", type=Path, default=project_path("data/loghub_2k"))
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
