"""Detection quality without a database, for every change on GitHub.

evals/bgl_minutes.csv.gz holds what the incident rules see of the whole BGL log: for each minute
the lines and error lines per message pattern, and whether an operator marked an alert in it.
The rules run on it in seconds, with the same split and score as `emberwatch detect windows`.
"""

from __future__ import annotations

import csv
import gzip
from datetime import datetime
from pathlib import Path

import numpy as np

from emberwatch.detection.evaluation import TRAIN_SHARE
from emberwatch.detection.incidents import flag_windows
from emberwatch.detection.metrics import Metrics, evaluate
from emberwatch.pipeline.windows import Window
from emberwatch.state import project_path

MINUTES = project_path("evals/bgl_minutes.csv.gz")
# The measured F1 is 0.778. The room below it is for changes that are meant to move the score a
# little; raise the limit when the rules get better.
MIN_F1 = 0.76


def load_minutes(path: Path = MINUTES) -> tuple[list[Window], np.ndarray]:
    windows: list[Window] = []
    alerts: list[bool] = []
    with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            start = datetime.fromisoformat(row["minute"])
            if not windows or windows[-1].start != start:
                windows.append(Window(start, 0, 0))
                windows[-1].n_fatal = int(row["fatal_lines"])
                alerts.append(row["alert"] == "1")
            w, pattern = windows[-1], int(row["pattern"])
            w.counts[pattern] = int(row["lines"])
            w.n_lines += w.counts[pattern]
            if n := int(row["error_lines"]):
                w.errors[pattern] = n
                w.n_errors += n
    return windows, np.array(alerts)


def score(path: Path = MINUTES) -> Metrics:
    """The incident rules on the newest part of the log; they see the older part first."""
    windows, alerts = load_minutes(path)
    flagged = np.array([bool(f) for f in flag_windows(windows)])
    test = slice(int(TRAIN_SHARE * len(windows)), None)
    return evaluate(alerts[test], flagged[test])
