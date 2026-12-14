"""Batch loader: reads a log file in fixed-size chunks and sends each through the pipeline."""

from __future__ import annotations

import time
from collections.abc import Iterator
from itertools import islice
from pathlib import Path

import psycopg

from log_agent import db
from log_agent.ingestion.pipeline import BatchResult, process_batch
from log_agent.parsing.template_parser import TemplateParser


def read_numbered_lines(path: Path, start_after: int = 0) -> Iterator[tuple[int, str]]:
    """Yield (line_no, line) with 1-based line numbers, skipping the first start_after lines."""
    with path.open("r", encoding="utf-8", errors="replace", newline="") as fh:
        for line_no, line in enumerate(fh, start=1):
            if line_no <= start_after:
                continue
            yield line_no, line.rstrip("\r\n")


def chunked(it: Iterator[tuple[int, str]], size: int) -> Iterator[list[tuple[int, str]]]:
    while chunk := list(islice(it, size)):
        yield chunk


def load_parser(conn: psycopg.Connection, schema: str) -> TemplateParser:
    return TemplateParser(db.load_parser_state(conn, schema))


def run_batch(
    conn: psycopg.Connection,
    schema: str,
    path: Path,
    source: str,
    batch_size: int = 20_000,
    max_lines: int | None = None,
    log=print,
) -> BatchResult:
    """Load a file. Resumes after the last committed line, so a re-run inserts nothing twice."""
    parser = load_parser(conn, schema)
    start_after = db.get_checkpoint(conn, schema, source)
    if start_after:
        log(f"resuming {source} after line {start_after:,}")

    lines: Iterator[tuple[int, str]] = read_numbered_lines(path, start_after)
    if max_lines is not None:
        lines = islice(lines, max(0, max_lines - start_after))

    total = BatchResult()
    started = time.perf_counter()
    for chunk in chunked(lines, batch_size):
        r = process_batch(conn, parser, schema, source, chunk)
        total.lines_seen += r.lines_seen
        total.lines_skipped += r.lines_skipped
        total.rows_inserted += r.rows_inserted
        total.block_links_inserted += r.block_links_inserted
        rate = total.lines_seen / max(time.perf_counter() - started, 1e-9)
        log(
            f"up to line {chunk[-1][0]:,}: {total.rows_inserted:,} rows inserted, "
            f"{parser.cluster_count} templates, {rate:,.0f} lines/s"
        )
    return total
