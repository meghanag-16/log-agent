"""Template accuracy on HDFS and BGL, against Loghub's hand-labelled samples.

For both systems Loghub publishes 2,000 sampled lines with the correct template of each
line (logpai/loghub on GitHub, <System>_2k.log and <System>_2k.log_structured.csv).
Each sample goes through the same path as ingestion (format parser, masking, Drain3 with
the dataset's settings) and is scored with grouping accuracy, the metric of the Loghub
parser benchmark: a line counts as correct only when the set of lines that share its
template is exactly the set that shares its true template.
"""

from __future__ import annotations

import csv
from collections import defaultdict
from collections.abc import Hashable, Sequence
from pathlib import Path

from emberwatch.ingestion.download import download
from emberwatch.pipeline.lines import LogPipeline, settings_for

SAMPLE_URL = "https://raw.githubusercontent.com/logpai/loghub/master/{d}/{d}_2k.log{suffix}"
SAMPLE_NAMES = {"HDFS_v1": "HDFS", "BGL": "BGL"}  # dataset -> Loghub's folder name


def grouping_accuracy(truth: Sequence[Hashable], predicted: Sequence[Hashable]) -> float:
    if len(truth) != len(predicted) or not truth:
        raise ValueError("need one predicted group per line, and at least one line")
    true_groups: dict[Hashable, set[int]] = defaultdict(set)
    pred_groups: dict[Hashable, set[int]] = defaultdict(set)
    for i, (t, p) in enumerate(zip(truth, predicted, strict=True)):
        true_groups[t].add(i)
        pred_groups[p].add(i)
    correct = sum(
        len(lines) for lines in pred_groups.values() if lines == true_groups[truth[min(lines)]]
    )
    return correct / len(truth)


def fetch_sample(dataset: str, cache_dir: Path) -> tuple[list[str], list[str]]:
    """The sample's raw lines and true template ids, downloaded once into cache_dir."""
    name = SAMPLE_NAMES[dataset]
    paths = []
    for suffix in ("", "_structured.csv"):
        url = SAMPLE_URL.format(d=name, suffix=suffix)
        path = cache_dir / f"{name}_2k.log{suffix}"
        paths.append(path if path.exists() else download(url, path))
    lines = paths[0].read_text(encoding="utf-8", errors="replace").splitlines()
    with paths[1].open(newline="", encoding="utf-8", errors="replace") as fh:
        truth = [row["EventId"] for row in csv.DictReader(fh)]
    if len(lines) != len(truth):
        raise ValueError(f"{name}: {len(lines)} lines but {len(truth)} labelled rows")
    return lines, truth


def score(dataset: str, lines: list[str], truth: list[str]) -> float:
    pipeline = LogPipeline(settings_for(dataset, []))
    predicted = [ev.template_id for ev in pipeline.events(enumerate(lines, start=1))]
    return grouping_accuracy(truth, predicted)
