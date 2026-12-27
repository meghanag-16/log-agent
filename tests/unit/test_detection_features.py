import numpy as np
import pytest

from emberwatch.detection.features import build_matrix, build_vocabulary, load_block_data


def test_vocabulary_is_sorted_and_unique():
    counts = [([5, 2], [1, 3]), ([2, 9], [4, 1])]
    assert build_vocabulary(counts) == [2, 5, 9]


def test_matrix_columns_follow_vocabulary():
    x = build_matrix([([5, 2], [1, 3]), ([9], [2])], [2, 5, 9])
    assert x.dtype == np.float32
    np.testing.assert_array_equal(x, [[3, 1, 0, 0], [0, 0, 2, 0]])


def test_unseen_templates_go_to_last_column():
    x = build_matrix([([2, 7, 8], [1, 2, 3])], [2])
    np.testing.assert_array_equal(x, [[1, 5]])


def test_unknown_split_is_rejected():
    with pytest.raises(ValueError, match="unknown split"):
        load_block_data(None, "analytics", "weekly", "HDFS_v1")
