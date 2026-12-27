"""Batch loader: reads the log files of a dataset in fixed-size chunks and sends each chunk
through the pipeline. A dataset is HDFS_v1 or BGL (ingestion/datasets.py; format and Drain
settings are known) or any other folder or file, whose format is detected from its first
lines."""

from __future__ import annotations

import gzip
import re
import time
from collections.abc import Iterator
from itertools import islice
from pathlib import Path

import psycopg
from psycopg import sql

from emberwatch import db
from emberwatch.ingestion.download import MANIFEST
from emberwatch.ingestion.pipeline import BatchResult, process_batch
from emberwatch.parsing.template_parser import TemplateParser
from emberwatch.pipeline.analysis import readable
from emberwatch.pipeline.lines import Settings, settings_for

# README.txt and the like come with downloaded datasets and are no logs.
LOG_NAME = re.compile(r"(?!readme|license)(\.?[^.]+|.+\.(log|txt))([.-]\d+)*(\.gz)?")


def read_numbered_lines(path: Path, start_after: int = 0) -> Iterator[tuple[int, str]]:
    """Yield (line_no, line) with 1-based line numbers, skipping the first start_after lines."""
    packed = path.suffix.lower() == ".gz"
    opened = gzip.open if packed else open
    with readable(path), opened(path, "rt", encoding="utf-8", errors="replace", newline="") as fh:
        for line_no, line in enumerate(fh, start=1):
            if line_no <= start_after:
                continue
            yield line_no, line.rstrip("\r\n")


def chunked(it: Iterator[tuple[int, str]], size: int) -> Iterator[list[tuple[int, str]]]:
    while chunk := list(islice(it, size)):
        yield chunk


def log_files(root: Path) -> list[Path]:
    """The log files of a dataset, sorted by path: .log, .txt and files without a suffix, also
    rotated (app.log.1) or compressed (app.log.gz)."""
    if root.is_file():
        return [root]
    return sorted(p for p in root.rglob("*") if p.is_file() and LOG_NAME.fullmatch(p.name.lower()))


def first_lines(files: list[Path], n: int = 200) -> list[str]:
    sample: list[str] = []
    for f in files:
        sample.extend(line for _, line in islice(read_numbered_lines(f), n - len(sample)))
        if len(sample) >= n:
            break
    return sample


def run_file(
    conn: psycopg.Connection,
    schema: str,
    dataset: str,
    cfg: Settings,
    parser: TemplateParser,
    path: Path,
    source: str,
    batch_size: int = 20_000,
    max_lines: int | None = None,
) -> BatchResult:
    """Load one file. Resumes after the last committed line, so a re-run inserts nothing twice."""
    start_after = db.get_checkpoint(conn, schema, dataset, source)
    lines: Iterator[tuple[int, str]] = read_numbered_lines(path, start_after)
    if max_lines is not None:
        lines = islice(lines, max(0, max_lines - start_after))
    total = BatchResult()
    for chunk in chunked(lines, batch_size):
        r = process_batch(conn, cfg, parser, schema, dataset, source, chunk)
        total.lines_seen += r.lines_seen
        total.lines_skipped += r.lines_skipped
        total.rows_inserted += r.rows_inserted
        total.session_links_inserted += r.session_links_inserted
    return total


def ingest(
    conn: psycopg.Connection,
    schema: str,
    dataset: str,
    root: Path,
    batch_size: int = 20_000,
    max_lines: int | None = None,
    log=print,
) -> BatchResult:
    """Load every log file under root (or root itself) as one dataset."""
    files = log_files(root)
    if not files:
        raise FileNotFoundError(f"no log files under {root}")
    cfg = settings_for(dataset, first_lines(files))
    parser = cfg.parser(db.load_parser_state(conn, schema, dataset))
    log(f"{dataset}: {len(files)} files, format {cfg.format}")
    other = [p.name for p in root.rglob("*") if p.is_file() and p not in files]
    other = [n for n in other if n != MANIFEST]
    if other:
        log(f"not read, no log by their names: {', '.join(sorted(other)[:10])}")
    total = BatchResult()
    started = time.perf_counter()
    for i, path in enumerate(files, start=1):
        source = path.name if root.is_file() else path.relative_to(root).as_posix()
        r = run_file(conn, schema, dataset, cfg, parser, path, source, batch_size, max_lines)
        total.lines_seen += r.lines_seen
        total.lines_skipped += r.lines_skipped
        total.rows_inserted += r.rows_inserted
        total.session_links_inserted += r.session_links_inserted
        if r.rows_inserted or i == len(files):
            rate = total.lines_seen / max(time.perf_counter() - started, 1e-9)
            log(
                f"[{i}/{len(files)}] {source}: {total.rows_inserted:,} rows so far, "
                f"{parser.cluster_count} templates, {rate:,.0f} lines/s"
            )
    seconds = time.perf_counter() - started
    if total.rows_inserted:  # a re-run that inserted nothing is not a speed measurement
        conn.execute(
            sql.SQL(
                "INSERT INTO {}.ingest_runs (dataset, lines, seconds) VALUES (%s, %s, %s)"
            ).format(sql.Identifier(schema)),
            (dataset, total.rows_inserted, seconds),
        )
    return total
