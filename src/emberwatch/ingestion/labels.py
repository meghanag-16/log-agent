"""Loads Loghub's block labels of HDFS_v1 into the session_labels table.

They are in preprocessed/anomaly_label.csv (columns BlockId,Label with Normal or Anomaly).
BGL needs no such step: it has a label at the start of every line, stored at ingest
(raw_logs.label, "-" = normal).
"""

from __future__ import annotations

import csv
from pathlib import Path

import psycopg
from psycopg import sql

LABEL_FILE = "anomaly_label.csv"
NORMAL = "Normal"


def read_hdfs(path: Path) -> list[tuple[str, str]]:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        missing = {"BlockId", "Label"} - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path} is missing columns: {', '.join(sorted(missing))}")
        return [(row["BlockId"].strip(), row["Label"].strip()) for row in reader]


def load_labels(conn: psycopg.Connection, schema: str, dataset: str, data_dir: Path) -> int:
    """Upsert the dataset's labels; returns how many sessions are labelled. Safe to re-run."""
    if dataset == "BGL":
        raise ValueError("BGL has a label on every line; they are stored during ingest")
    if dataset != "HDFS_v1":
        raise ValueError(f"there are no labels for {dataset}")
    found = sorted(data_dir.rglob(LABEL_FILE))
    if not found:
        raise FileNotFoundError(f"{LABEL_FILE} not found under {data_dir}; download HDFS_v1 first")
    rows = read_hdfs(found[0])
    s = sql.Identifier(schema)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            "CREATE TEMP TABLE IF NOT EXISTS incoming_labels (session_id text, label text) "
            "ON COMMIT DELETE ROWS"
        )
        with cur.copy("COPY incoming_labels (session_id, label) FROM STDIN") as cp:
            for row in rows:
                cp.write_row(row)
        cur.execute(
            sql.SQL(
                "INSERT INTO {}.session_labels (dataset, session_id, label, is_anomaly) "
                "SELECT DISTINCT ON (session_id) %s, session_id, label, label <> %s "
                "FROM incoming_labels "
                "ON CONFLICT (dataset, session_id) DO UPDATE SET label = EXCLUDED.label, "
                "is_anomaly = EXCLUDED.is_anomaly"
            ).format(s),
            (dataset, NORMAL),
        )
        n = cur.execute(
            sql.SQL("SELECT count(*) FROM {}.session_labels WHERE dataset = %s").format(s),
            (dataset,),
        ).fetchone()[0]
    return int(n)
