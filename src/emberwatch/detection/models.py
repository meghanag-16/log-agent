"""The two detectors: an unsupervised Isolation Forest and a supervised random forest.

Both give a score per block where higher means more anomalous, and a flag per block.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import numpy as np
from sklearn.ensemble import IsolationForest, RandomForestClassifier

MODEL_NAMES = ("isolation_forest", "random_forest")


@dataclass
class Detector:
    name: str
    model: Any
    vocabulary: list[int]
    threshold: float  # a block is flagged when its score is >= threshold
    params: dict = field(default_factory=dict)

    def score(self, x: np.ndarray) -> np.ndarray:
        if self.name == "isolation_forest":
            # score_samples is high for normal points, so it is negated.
            return -self.model.score_samples(x)
        return self.model.predict_proba(x)[:, 1]

    def flag(self, x: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        scores = self.score(x)
        return scores, scores >= self.threshold


def train_isolation_forest(
    x_train: np.ndarray, contamination: float, vocabulary: list[int], seed: int = 42
) -> Detector:
    """Fit without labels. contamination is the share of training blocks to flag; the
    score at that share becomes the threshold used for every other block."""
    contamination = float(min(max(contamination, 1e-4), 0.5))
    params = {"n_estimators": 200, "contamination": contamination, "random_state": seed}
    model = IsolationForest(n_jobs=-1, **params).fit(x_train)
    # offset_ is set so that score_samples < offset_ means "outlier".
    return Detector("isolation_forest", model, vocabulary, float(-model.offset_), params)


def train_random_forest(
    x_train: np.ndarray, y_train: np.ndarray, vocabulary: list[int], seed: int = 42
) -> Detector:
    if len(set(np.asarray(y_train).tolist())) < 2:
        raise ValueError("the training set needs both normal and anomalous blocks")
    params = {"n_estimators": 200, "random_state": seed}
    model = RandomForestClassifier(n_jobs=-1, **params).fit(x_train, y_train)
    return Detector("random_forest", model, vocabulary, 0.5, params)
