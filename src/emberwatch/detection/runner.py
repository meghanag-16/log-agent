"""Train both detectors on the saved split, evaluate them on the test blocks and store
the results. Every step is seeded, so the same data gives the same numbers."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import joblib
import numpy as np
import psycopg

from emberwatch.detection import store
from emberwatch.detection.features import build_matrix, build_vocabulary, load_block_data
from emberwatch.detection.metrics import Metrics, evaluate
from emberwatch.detection.models import (
    MODEL_NAMES,
    Detector,
    train_isolation_forest,
    train_random_forest,
)
from emberwatch.ingestion.datasets import SERVED_DATASET


@dataclass
class RunResult:
    run_id: uuid.UUID
    model: str
    split: str
    metrics: Metrics
    n_train: int
    n_test: int
    n_flagged: int
    train_seconds: float


def _train(name: str, x: np.ndarray, y: np.ndarray, vocab: list[int], seed: int) -> Detector:
    if name == "isolation_forest":
        # Labels are not used for fitting; only the share of anomalies in the training
        # part sets how many blocks the forest should treat as outliers.
        return train_isolation_forest(x, float(y.mean()), vocab, seed)
    if name == "random_forest":
        return train_random_forest(x, y, vocab, seed)
    raise ValueError(f"unknown model {name!r}, expected one of {MODEL_NAMES}")


def run_detection(
    conn: psycopg.Connection,
    dbt_schema: str,
    detection_schema: str,
    split: str = "time",
    models: tuple[str, ...] = MODEL_NAMES,
    seed: int = 42,
    model_dir: Path | None = None,
    log=print,
) -> list[RunResult]:
    store.create_tables(conn, detection_schema)
    data = load_block_data(conn, dbt_schema, split, SERVED_DATASET)
    is_train = data.is_train
    y = data.is_anomaly
    if is_train.all() or not is_train.any():
        raise RuntimeError("the split has no training or no test blocks")

    vocab = build_vocabulary(c for c, t in zip(data.counts, is_train, strict=True) if t)
    x = build_matrix(data.counts, vocab)
    log(
        f"{len(data.block_ids):,} blocks ({int(is_train.sum()):,} train, "
        f"{int((~is_train).sum()):,} test), {len(vocab)} templates + 1 unseen column"
    )

    results = []
    for name in models:
        started = time.perf_counter()
        detector = _train(name, x[is_train], y[is_train], vocab, seed)
        seconds = time.perf_counter() - started
        scores, flags = detector.flag(x)
        metrics = evaluate(y[~is_train], flags[~is_train])

        run_id = uuid.uuid4()
        model_path = None
        if model_dir is not None:
            model_dir.mkdir(parents=True, exist_ok=True)
            path = model_dir / f"{run_id}.joblib"
            joblib.dump(detector, path)
            model_path = str(path)

        flagged = [
            (data.block_ids[i], float(scores[i]), "train" if is_train[i] else "test", bool(y[i]))
            for i in np.flatnonzero(flags)
        ]
        store.save_run(
            conn,
            detection_schema,
            run_id=run_id,
            model=name,
            split=split,
            params={**detector.params, "seed": seed},
            vocabulary=vocab,
            threshold=detector.threshold,
            n_train=int(is_train.sum()),
            n_test=int((~is_train).sum()),
            n_test_anomalies=int(y[~is_train].sum()),
            metrics=metrics,
            train_seconds=seconds,
            model_path=model_path,
            flagged=flagged,
        )
        log(
            f"{name}: precision {metrics.precision:.3f}, recall {metrics.recall:.3f}, "
            f"F1 {metrics.f1:.3f} on test, trained in {seconds:.1f}s, run {run_id}"
        )
        results.append(
            RunResult(
                run_id, name, split, metrics, int(is_train.sum()), int((~is_train).sum()),
                len(flagged), seconds,
            )
        )  # fmt: skip
    return results


def results_table(results: list[RunResult]) -> str:
    """Markdown table of test metrics, ready to paste into the README."""
    lines = [
        "| Model | Split | Precision | Recall | F1 | TP | FP | FN | Train time (s) |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        m = r.metrics
        lines.append(
            f"| {r.model} | {r.split} | {m.precision:.3f} | {m.recall:.3f} | {m.f1:.3f} | "
            f"{m.tp:,} | {m.fp:,} | {m.fn:,} | {r.train_seconds:.1f} |"
        )
    return "\n".join(lines)
