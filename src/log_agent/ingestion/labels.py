"""Loads anomaly_label.csv (columns BlockId, Label) into the block_labels table."""

from __future__ import annotations

import csv
from pathlib import Path

import psycopg
from psycopg import sql


def read_labels(path: Path) -> list[tuple[str, str]]:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        missing = {"BlockId", "Label"} - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path} is missing columns: {', '.join(sorted(missing))}")
        return [(row["BlockId"].strip(), row["Label"].strip()) for row in reader]


def load_labels(conn: psycopg.Connection, schema: str, path: Path) -> int:
    """Upsert all labels. Returns the number of labels in the file. Safe to re-run."""
    rows = read_labels(path)
    s = sql.Identifier(schema)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            "CREATE TEMP TABLE IF NOT EXISTS incoming_labels (block_id text, label text) "
            "ON COMMIT DELETE ROWS"
        )
        with cur.copy("COPY incoming_labels (block_id, label) FROM STDIN") as cp:
            for row in rows:
                cp.write_row(row)
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.block_labels (block_id, label) "
                "SELECT DISTINCT ON (block_id) block_id, label FROM incoming_labels "
                "ON CONFLICT (block_id) DO UPDATE SET label = EXCLUDED.label "
                "WHERE {}.block_labels.label IS DISTINCT FROM EXCLUDED.label"
            ).format(s, s)
        )
    return len(rows)
