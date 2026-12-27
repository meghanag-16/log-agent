"""Adds the machine of each line to a dataset that was stored before machines were, from its
files and without loading it again."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path

import psycopg
from psycopg import sql

from emberwatch.ingestion.batch import read_numbered_lines
from emberwatch.ingestion.datasets import get
from emberwatch.logs.formats import parse_line
from emberwatch.logs.origin import machine


def fill_hosts(
    conn: psycopg.Connection, schema: str, dataset: str, folder: Path, log: Callable[[str], None]
) -> int:
    """How many lines got a machine. Each file is done in one step, so an interrupted run
    leaves nothing half done, and a file with machines is not read again."""
    s = sql.Identifier(schema)
    todo = conn.execute(
        sql.SQL(
            "SELECT source, max(line_no) FROM {}.raw_logs WHERE dataset = %s "
            "GROUP BY source HAVING count(host) = 0"
        ).format(s),
        (dataset,),
    ).fetchall()
    done = 0
    for source, last in todo:
        path = folder / source
        if not path.is_file():
            log(f"{path} not found; the machines of its lines stay unknown")
            continue
        log(f"{source}: adding the machine of {last:,} lines (minutes for a large log)")
        with conn.transaction(), conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE line_hosts (line_no bigint, host text) ON COMMIT DROP")
            with cur.copy("COPY line_hosts (line_no, host) FROM STDIN") as cp:
                for row in _machines(path, get(dataset).format, last):
                    cp.write_row(row)
            cur.execute("ANALYZE line_hosts")
            cur.execute(
                sql.SQL(
                    "UPDATE {}.raw_logs r SET host = h.host FROM line_hosts h "
                    "WHERE r.dataset = %s AND r.source = %s AND r.line_no = h.line_no"
                ).format(s),
                (dataset, source),
            )
            done += cur.rowcount
    return done


def _machines(path: Path, fmt: str, last: int) -> Iterator[tuple[int, str]]:
    for n, text in read_numbered_lines(path):
        if n > last:
            return
        rec = parse_line(n, text.replace("\x00", ""), fmt)
        if name := machine(rec):
            yield n, name
