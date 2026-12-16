"""Turns the per-block template counts built by dbt into a feature matrix.

The columns (the vocabulary) are the template ids seen in the training blocks, plus one
last column that counts events whose template was never seen in training. The vocabulary
is saved with each model, so a block scored later gets exactly the same columns.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

import numpy as np
import psycopg
from psycopg import sql

SPLIT_COLUMNS = {"time": "split_time", "random": "split_random"}


@dataclass
class BlockData:
    block_ids: list[str]
    counts: list[tuple[list[int], list[int]]]  # (template_ids, n_events) per block
    is_anomaly: np.ndarray  # bool, one per block
    is_train: np.ndarray  # bool, one per block


def build_vocabulary(counts: Iterable[tuple[Sequence[int], Sequence[int]]]) -> list[int]:
    """Sorted template ids that occur in the given blocks."""
    return sorted({t for template_ids, _ in counts for t in template_ids})


def build_matrix(
    counts: Sequence[tuple[Sequence[int], Sequence[int]]], vocabulary: Sequence[int]
) -> np.ndarray:
    """Dense float32 matrix: one row per block, one column per vocabulary template, and a
    final column for templates outside the vocabulary."""
    index = {t: i for i, t in enumerate(vocabulary)}
    unseen = len(vocabulary)
    x = np.zeros((len(counts), len(vocabulary) + 1), dtype=np.float32)
    for row, (template_ids, n_events) in enumerate(counts):
        for t, n in zip(template_ids, n_events, strict=True):
            x[row, index.get(t, unseen)] += n
    return x


def load_block_data(conn: psycopg.Connection, dbt_schema: str, split: str) -> BlockData:
    """Read every labelled block with its counts, label and train/test assignment."""
    if split not in SPLIT_COLUMNS:
        raise ValueError(f"unknown split {split!r}, expected one of {sorted(SPLIT_COLUMNS)}")
    query = sql.SQL(
        """
        select s.block_id, c.template_ids, c.n_events, s.is_anomaly, s.{split_col} = 'train'
        from {schema}.block_splits as s
        inner join (
            select block_id,
                   array_agg(template_id order by template_id) as template_ids,
                   array_agg(n_events order by template_id) as n_events
            from {schema}.block_event_counts
            group by block_id
        ) as c on c.block_id = s.block_id
        order by s.block_id
        """
    ).format(schema=sql.Identifier(dbt_schema), split_col=sql.Identifier(SPLIT_COLUMNS[split]))
    rows = conn.execute(query).fetchall()
    if not rows:
        raise RuntimeError(
            f"no labelled blocks in {dbt_schema}.block_splits; load data and run dbt build first"
        )
    return BlockData(
        block_ids=[r[0] for r in rows],
        counts=[(list(r[1]), [int(n) for n in r[2]]) for r in rows],
        is_anomaly=np.array([bool(r[3]) for r in rows]),
        is_train=np.array([bool(r[4]) for r in rows]),
    )
