import zipfile

import pytest

from log_agent.ingestion.download import extract
from log_agent.ingestion.labels import read_labels


def test_read_labels(fixtures_dir):
    rows = read_labels(fixtures_dir / "anomaly_label_sample.csv")
    assert ("blk_-4444444444444444444", "Anomaly") in rows
    assert len(rows) == 4


def test_read_labels_rejects_wrong_columns(tmp_path):
    f = tmp_path / "bad.csv"
    f.write_text("id,label\nx,Normal\n")
    with pytest.raises(ValueError, match="BlockId"):
        read_labels(f)


def _make_zip(path, members):
    with zipfile.ZipFile(path, "w") as zf:
        for name, data in members.items():
            zf.writestr(name, data)


def test_extract_finds_files_in_subfolders(tmp_path):
    z = tmp_path / "a.zip"
    _make_zip(z, {"HDFS.log": "l1\n", "preprocessed/anomaly_label.csv": "BlockId,Label\n"})
    found = extract(z, tmp_path / "out")
    assert found["HDFS.log"].read_text() == "l1\n"
    assert found["anomaly_label.csv"].parent == tmp_path / "out"


def test_extract_ignores_paths_that_escape(tmp_path):
    z = tmp_path / "a.zip"
    _make_zip(z, {"../../HDFS.log": "x", "anomaly_label.csv": "y"})
    found = extract(z, tmp_path / "out")
    assert found["HDFS.log"] == tmp_path / "out" / "HDFS.log"
    assert not (tmp_path.parent / "HDFS.log").exists()


def test_extract_reports_missing_files(tmp_path):
    z = tmp_path / "a.zip"
    _make_zip(z, {"HDFS.log": "x"})
    with pytest.raises(FileNotFoundError, match="anomaly_label.csv"):
        extract(z, tmp_path / "out")
