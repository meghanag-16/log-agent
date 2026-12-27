import pytest

from emberwatch.detection.cli import build_parser
from emberwatch.detection.metrics import Metrics
from emberwatch.detection.runner import RunResult, results_table


def test_unknown_model_is_rejected():
    with pytest.raises(SystemExit):
        build_parser().parse_args(["train", "--models", "transformer"])


def test_results_table_is_markdown():
    r = RunResult(None, "random_forest", "time", Metrics(0.9, 0.8, 0.847, 8, 1, 2, 89), 80, 20,
                  9, 1.25)  # fmt: skip
    table = results_table([r]).splitlines()
    assert table[0].startswith("| Model | Split |")
    assert table[2] == "| random_forest | time | 0.900 | 0.800 | 0.847 | 8 | 1 | 2 | 1.2 |"
