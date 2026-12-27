"""The two Loghub datasets this project is measured on (Zenodo record 8196385).

HDFS_v1 has a label for every block, BGL for every line. `format` is the header format in
emberwatch.logs.formats; `sim_th`, `depth` and `variables` (regexes for values) are the
Drain settings the Loghub Drain benchmark (logpai/logparser, Drain/benchmark.py) uses for
that system. Any other log is read with a detected format and default settings.
"""

from __future__ import annotations

from dataclasses import dataclass

ZENODO = "https://zenodo.org/records/8196385/files/{archive}?download=1"
# Block detection, the change finder, the agent tools, the API and the dashboard serve
# this dataset.
SERVED_DATASET = "HDFS_v1"


@dataclass(frozen=True)
class Dataset:
    name: str
    archive: str
    format: str
    sim_th: float = 0.5
    depth: int = 4
    variables: tuple[str, ...] = ()

    @property
    def url(self) -> str:
        return ZENODO.format(archive=self.archive)


DATASETS: dict[str, Dataset] = {
    d.name: d
    for d in (
        Dataset(
            "HDFS_v1",
            "HDFS_v1.zip",
            "HDFS",
            variables=(r"blk_-?\d+", r"(\d+\.){3}\d+(:\d+)?"),
        ),
        Dataset("BGL", "BGL.zip", "BGL", variables=(r"core\.\d+",)),
    )
}


def get(name: str) -> Dataset:
    for key, d in DATASETS.items():
        if key.lower() == name.lower():
            return d
    raise KeyError(f"unknown dataset {name!r}; known: {', '.join(DATASETS)}")
