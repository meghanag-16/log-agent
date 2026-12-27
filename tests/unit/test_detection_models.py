import numpy as np
import pytest

from emberwatch.detection.metrics import evaluate
from emberwatch.detection.models import train_isolation_forest, train_random_forest


def _toy_data(seed=0):
    """Normal blocks have a steady pattern; anomalies add counts in an error column."""
    rng = np.random.default_rng(seed)
    normal = np.column_stack([rng.integers(3, 5, 300), rng.integers(3, 5, 300), np.zeros(300)])
    anomaly = np.column_stack([rng.integers(3, 5, 15), rng.integers(0, 2, 15), np.full(15, 6)])
    x = np.vstack([normal, anomaly]).astype(np.float32)
    y = np.array([False] * 300 + [True] * 15)
    return x, y


def test_metrics_counts_and_scores():
    m = evaluate(np.array([1, 1, 0, 0, 1], bool), np.array([1, 0, 1, 0, 1], bool))
    assert (m.tp, m.fp, m.fn, m.tn) == (2, 1, 1, 1)
    assert m.precision == pytest.approx(2 / 3)
    assert m.recall == pytest.approx(2 / 3)
    assert m.f1 == pytest.approx(2 / 3)


def test_metrics_with_no_predictions_are_zero_not_errors():
    m = evaluate(np.array([1, 0], bool), np.array([0, 0], bool))
    assert (m.precision, m.recall, m.f1) == (0.0, 0.0, 0.0)


def test_random_forest_separates_toy_anomalies():
    x, y = _toy_data()
    det = train_random_forest(x, y, [1, 2], seed=1)
    _, flags = det.flag(x)
    assert evaluate(y, flags).f1 > 0.95


def test_random_forest_needs_both_classes():
    x, y = _toy_data()
    with pytest.raises(ValueError, match="both normal and anomalous"):
        train_random_forest(x[~y], y[~y], [1, 2])


def test_isolation_forest_scores_anomalies_higher():
    x, y = _toy_data()
    det = train_isolation_forest(x, contamination=y.mean(), vocabulary=[1, 2], seed=1)
    scores, flags = det.flag(x)
    assert scores[y].mean() > scores[~y].mean()
    assert evaluate(y, flags).recall > 0.8


def test_training_is_reproducible_with_a_seed():
    x, y = _toy_data()
    a = train_isolation_forest(x, 0.05, [1, 2], seed=7).score(x)
    b = train_isolation_forest(x, 0.05, [1, 2], seed=7).score(x)
    np.testing.assert_array_equal(a, b)
