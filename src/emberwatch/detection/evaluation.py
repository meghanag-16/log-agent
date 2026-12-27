"""How well the incident rules find the labelled alerts of BGL.

BGL has a label on every line, so a time window is positive when one of its lines carries an
alert label. The first 80% of the windows are the training part and the last 20% the test part.
The rules learn nothing from labels; the training part is used to choose the window size and to
fit the two detectors the rules are compared with.

Windows of different sizes cannot be compared directly, because a larger window is positive more
often. The size is therefore chosen by a score per minute: every minute that has lines counts as
flagged when its window is.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime

import numpy as np
import psycopg
from psycopg import sql

from emberwatch import db
from emberwatch.config import Settings
from emberwatch.detection.features import build_matrix, build_vocabulary
from emberwatch.detection.incidents import flag_windows
from emberwatch.detection.metrics import Metrics, evaluate
from emberwatch.detection.models import train_isolation_forest, train_random_forest
from emberwatch.pipeline.windows import window_start
from emberwatch.sources import StoredSource

DATASET = "BGL"
SIZES = (1, 5, 10, 30, 60)
TRAIN_SHARE = 0.8
# What a simple search for trouble looks for, in the level or in the text of a line.
ERROR_WORD = re.compile(r"error|fail|exception|fatal|panic|denied|time(d )?out", re.IGNORECASE)


@dataclass
class SizeResult:
    minutes: int
    n_windows: int
    n_test: int
    n_test_alerts: int  # test windows with an alert line
    rules: dict[str, Metrics]  # test part, per window
    per_minute_train: Metrics  # incident rules
    per_minute_test: Metrics


def alert_minutes(conn: psycopg.Connection, raw_schema: str, dataset: str) -> dict[datetime, bool]:
    """Every minute with lines, and whether one of them carries an alert label."""
    rows = conn.execute(
        sql.SQL(
            "SELECT date_trunc('minute', ts), bool_or(label <> '-') FROM {}.raw_logs "
            "WHERE dataset = %s AND ts IS NOT NULL GROUP BY 1 ORDER BY 1"
        ).format(sql.Identifier(raw_schema)),
        (dataset,),
    ).fetchall()
    if not rows or all(alert is None for _, alert in rows):
        raise db.NotBuilt(f"{dataset} has no labelled lines; load it with emberwatch data")
    return {minute: bool(alert) for minute, alert in rows}


def evaluate_size(
    source: StoredSource, alerts: dict[datetime, bool], seed: int = 42, detectors: bool = True
) -> SizeResult:
    windows = source.windows
    index = {w.start: i for i, w in enumerate(windows)}
    of_minute = np.array([index[window_start(m, source.minutes)] for m in alerts])
    alert = np.array(list(alerts.values()))
    truth = np.zeros(len(windows), dtype=bool)
    truth[of_minute[alert]] = True
    cut = int(len(windows) * TRAIN_SHARE)

    flags = flag_windows(windows, source.minutes)
    flagged = np.array([bool(f) for f in flags])
    worded = {t for t, p in source.patterns.items() if ERROR_WORD.search(p.template)}
    errors = np.array([w.n_errors > 0 for w in windows])
    predicted = {
        "error word": errors | np.array([not worded.isdisjoint(w.counts) for w in windows]),
        "error line": errors,
        "incident rules": flagged,
        "FATAL or new only": np.array([f.fatal or bool(f.new) for f in flags]),
    }
    if detectors:
        counts = [(list(w.counts), list(w.counts.values())) for w in windows]
        vocabulary = build_vocabulary(counts[:cut])
        x = build_matrix(counts, vocabulary)
        share = float(truth[:cut].mean())
        forest = train_isolation_forest(x[:cut], share, vocabulary, seed)
        trees = train_random_forest(x[:cut], truth[:cut], vocabulary, seed)
        predicted["isolation forest"] = forest.flag(x)[1]
        predicted["random forest (uses labels)"] = trees.flag(x)[1]

    train_minutes = of_minute < cut
    by_minute = flagged[of_minute]
    return SizeResult(
        source.minutes,
        len(windows),
        len(windows) - cut,
        int(truth[cut:].sum()),
        {name: evaluate(truth[cut:], p[cut:]) for name, p in predicted.items()},
        evaluate(alert[train_minutes], by_minute[train_minutes]),
        evaluate(alert[~train_minutes], by_minute[~train_minutes]),
    )


def run(settings: Settings, seed: int = 42) -> list[SizeResult]:
    with db.connect(settings.database_url) as conn:
        alerts = alert_minutes(conn, settings.raw_schema, DATASET)
    # The detectors are only needed for the comparison at the size the project uses.
    return [
        evaluate_size(StoredSource(settings, DATASET, m), alerts, seed, detectors=m == SIZES[0])
        for m in SIZES
    ]


def report(results: list[SizeResult]) -> str:
    first = results[0]
    best = max(results, key=lambda r: r.per_minute_train.f1)
    lines = [
        f"{DATASET}: {first.n_windows:,} windows of {first.minutes} minute with lines; test part "
        f"{first.n_test:,}, of which {first.n_test_alerts:,} have an alert",
        "",
        f"{'test part, 1-minute windows':<30} precision  recall     F1  flagged",
    ]
    for name, m in first.rules.items():
        lines.append(
            f"{name:<30} {m.precision:>9.3f} {m.recall:>7.3f} {m.f1:>6.3f} {m.tp + m.fp:>8,}"
        )
    lines += [
        "",
        "window size (incident rules)     F1 per window   F1 per minute   F1 per minute",
        "                                   (test part)      (training)          (test)",
    ]
    for r in results:
        lines.append(
            f"{r.minutes:>3} minutes {'':<21} {r.rules['incident rules'].f1:>14.3f} "
            f"{r.per_minute_train.f1:>15.3f} {r.per_minute_test.f1:>15.3f}"
        )
    lines += ["", f"best window size by the training part, per minute: {best.minutes} minute(s)"]
    return "\n".join(lines)
