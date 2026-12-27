import gzip

from emberwatch.ingestion.batch import chunked, log_files, read_numbered_lines
from emberwatch.ingestion.cli import build_parser


def test_line_numbers_are_one_based_and_strip_newlines(tmp_path):
    f = tmp_path / "x.log"
    f.write_bytes(b"a\r\nb\nc")
    assert list(read_numbered_lines(f)) == [(1, "a"), (2, "b"), (3, "c")]


def test_start_after_skips_committed_lines(tmp_path):
    f = tmp_path / "x.log"
    f.write_text("a\nb\nc\n")
    assert list(read_numbered_lines(f, start_after=2)) == [(3, "c")]


def test_chunked_sizes():
    sizes = [len(c) for c in chunked(iter([(i, "x") for i in range(5)]), 2)]
    assert sizes == [2, 2, 1]


def test_rotated_and_compressed_logs_are_read_and_other_files_are_not(tmp_path):
    logs = ["BGL.log", "app.log.1", "app.log.2.gz", "app.txt", "syslog", "sys.log-20260131"]
    for name in [*logs, "README.md", "readme.txt", "labels.csv", "manifest.json", "run.sh"]:
        (tmp_path / name).write_bytes(gzip.compress(b"a\nb") if name.endswith("gz") else b"a\nb")
    assert sorted(p.name for p in log_files(tmp_path)) == sorted(logs)
    assert list(read_numbered_lines(tmp_path / "app.log.2.gz")) == [(1, "a"), (2, "b")]


def test_a_dataset_keeps_its_name_in_any_case():
    parse = build_parser().parse_args
    assert parse(["batch", "bgl"]).dataset == "BGL"
    assert parse(["labels", "hdfs_V1"]).dataset == "HDFS_v1"
    assert parse(["batch", "MyShop"]).dataset == "MyShop"
