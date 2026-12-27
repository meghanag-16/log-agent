import hashlib
import math
import os
import re
import uuid
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from emberwatch import db
from emberwatch.config import load_settings

FIXTURES = Path(__file__).parent / "fixtures"
ROOT = Path(__file__).resolve().parents[1]
# The emberwatch command reads .env of the project, which would make a test depend on the laptop it
# runs on and leave its settings for the tests after it.
os.environ.setdefault("EMBERWATCH_ENV_FILE", str(ROOT / "tests" / "none.env"))
# What tests do is not recorded in the accounts of the person who runs them.
for name in ("LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY", "CONFIDENT_API_KEY"):
    os.environ[name] = ""


@pytest.fixture(scope="session")
def settings():
    return load_settings()


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture
def pg_conn(settings):
    """A connection that is rolled back after each test, so nothing is left in the database."""
    with psycopg.connect(settings.database_url, connect_timeout=5) as conn:
        yield conn
        conn.rollback()


@pytest.fixture
def ingest_schema(settings):
    """A throwaway schema with the ingestion tables, dropped after the test.

    Tests never touch the real "raw" schema, so they are safe to run next to real data.
    Yields (connection, schema name).
    """
    schema = f"test_{uuid.uuid4().hex[:10]}"
    conn = db.connect(settings.database_url)
    db.create_tables(conn, schema)
    try:
        yield conn, schema
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        conn.close()


def _block_lines(sample: list[str], block: str) -> list[str]:
    """Message bodies of the sample lines that name only this block."""
    out = []
    for line in sample:
        if block in line and line.count("blk_") == 1:
            out.append(line.split(" ", 3)[3])  # drop date, time and pid
    return out


@pytest.fixture
def synthetic_hdfs(tmp_path, fixtures_dir):
    """A larger HDFS-style log built from the sample file: 200 blocks in time order, every
    fifth one anomalous, so both splits get normal and anomalous blocks in train and test.

    Returns (log path, label csv path, number of blocks, number of anomalies).
    """
    sample = (fixtures_dir / "hdfs_sample.log").read_text(encoding="utf-8").splitlines()
    normal = _block_lines(sample, "blk_1111111111111111111")
    anomaly = _block_lines(sample, "blk_-4444444444444444444")
    lines, labels = [], ["BlockId,Label"]
    second = 0
    n_blocks, n_anomalies = 200, 0
    for i in range(n_blocks):
        is_anomaly = i % 5 == 4
        n_anomalies += is_anomaly
        old = "blk_-4444444444444444444" if is_anomaly else "blk_1111111111111111111"
        new = f"blk_{9_000_000_000 + i}"
        for body in anomaly if is_anomaly else normal:
            hh, rest = divmod(second, 3600)
            mm, ss = divmod(rest, 60)
            lines.append(f"081110 {hh:02d}{mm:02d}{ss:02d} 100 {body.replace(old, new)}")
            second += 1
        labels.append(f"{new},{'Anomaly' if is_anomaly else 'Normal'}")
    log_path = tmp_path / "synthetic.log"
    label_path = tmp_path / "anomaly_label.csv"
    log_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    label_path.write_text("\n".join(labels) + "\n", encoding="utf-8")
    return log_path, label_path, n_blocks, n_anomalies


def hash_embed(texts: list[str], dim: int = 256) -> list[list[float]]:
    """Deterministic stand-in for the Ollama embedding model: a normalised bag of words
    hashed into dim buckets. Texts that share words get close vectors, which is enough
    to test storage and search without a model."""
    out = []
    for text in texts:
        # Drop the query instruction: in a bag of words its many words would outweigh
        # the short query (a real embedding model is trained to handle it).
        text = text.split("Query: ", 1)[-1]
        v = [0.0] * dim
        for word in re.findall(r"[a-z]+", text.lower()):
            v[int(hashlib.md5(word.encode()).hexdigest(), 16) % dim] += 1.0
        norm = math.sqrt(sum(x * x for x in v)) or 1.0
        out.append([x / norm for x in v])
    return out


@pytest.fixture
def fake_embed():
    return hash_embed


@pytest.fixture
def runbooks_dir() -> Path:
    return ROOT / "runbooks"
