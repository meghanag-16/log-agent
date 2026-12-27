import io
import zipfile

import pytest

from emberwatch.ingestion import accuracy, cli, datasets, download
from emberwatch.ingestion.download import extract


def _make_zip(path, members):
    with zipfile.ZipFile(path, "w") as zf:
        for name, data in members.items():
            zf.writestr(name, data)


def test_zip_keeps_folders_and_paths_cannot_escape(tmp_path):
    z = tmp_path / "a.zip"
    _make_zip(z, {"A/x.log": "1\n", "../../up.log": "2\n", "/abs/y.log": "3\n"})
    files = extract(z, tmp_path / "out", log=lambda *_: None)
    assert sorted(f["path"] for f in files) == ["A/x.log", "abs/y.log", "up.log"]
    assert (tmp_path / "out" / "up.log").read_text() == "2\n"
    assert not (tmp_path / "up.log").exists()


def test_rerun_uses_the_manifest(tmp_path):
    z = tmp_path / "a.zip"
    _make_zip(z, {"a.log": "1\n2\n", "b.log": "3\n"})
    files = extract(z, tmp_path / "out", log=lambda *_: None)
    z.unlink()  # a second run must not need the archive
    assert extract(z, tmp_path / "out", log=lambda *_: None) == files


def test_not_an_archive(tmp_path):
    f = tmp_path / "x.zip"
    f.write_text("plain text")
    with pytest.raises(ValueError, match="incomplete or damaged"):
        extract(f, tmp_path / "out", log=lambda *_: None)


def test_dataset_lookup():
    assert datasets.get("bgl").name == "BGL"
    with pytest.raises(KeyError, match="unknown dataset"):
        datasets.get("HDFS_v2")


def test_damaged_zip_is_reported_and_extracted_again_next_time(tmp_path):
    z = tmp_path / "a.zip"
    _make_zip(z, {"a.log": "x\n" * 50})
    data = bytearray(z.read_bytes())
    data[40] ^= 0xFF  # one flipped byte in the stored file: its checksum no longer fits
    z.write_bytes(data)
    with pytest.raises(ValueError, match="incomplete or damaged"):
        extract(z, tmp_path / "out", log=lambda *_: None)
    assert not (tmp_path / "out" / "manifest.json").exists()


class Resp(io.BytesIO):
    headers = {"Content-Length": "100"}


def test_download_is_kept_only_when_complete(tmp_path, monkeypatch):
    dest, bodies = tmp_path / "raw" / "a.zip", [b"x" * 100, b"x" * 40]
    monkeypatch.setattr(download.urllib.request, "urlopen", lambda *a, **k: Resp(bodies.pop()))
    with pytest.raises(OSError, match="stopped at"):
        download.download("https://x", dest, log=lambda *_: None)
    assert not list(dest.parent.iterdir())
    download.download("https://x", dest, log=lambda *_: None, chunk=7)
    assert dest.read_bytes() == b"x" * 100 and list(dest.parent.iterdir()) == [dest]
    download.download("https://x", dest, log=lambda *_: None)  # not asked for again


def test_one_failed_download_does_not_stop_the_others(monkeypatch, capsys):
    def fake(url, dest, **_):
        if "HDFS" in url:
            raise OSError("connection reset")
        return dest

    monkeypatch.setattr(download, "download", fake)
    monkeypatch.setattr(download, "extract", lambda archive, out: [{"bytes": 5}])
    assert cli.main(["download"]) == 1
    out = capsys.readouterr().out
    assert "HDFS_v1: FAILED: connection reset" in out and "BGL: 1 files" in out
    assert cli.main(["download", "HDFS_v9"]) == 2


def test_accuracy_sample_with_missing_labels_is_refused(tmp_path):
    (tmp_path / "BGL_2k.log").write_text("one\ntwo\n")
    (tmp_path / "BGL_2k.log_structured.csv").write_text("LineId,EventId\n1,E1\n")
    with pytest.raises(ValueError, match="2 lines but 1 labelled"):
        accuracy.fetch_sample("BGL", tmp_path)
