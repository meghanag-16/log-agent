from datetime import datetime

import pytest

from emberwatch.ingestion import labels
from emberwatch.ingestion.batch import log_files, read_numbered_lines
from emberwatch.ingestion.pipeline import build_rows
from emberwatch.ingestion.sessions import sessions_for
from emberwatch.logs.formats import parse_line
from emberwatch.logs.timestamps import parse_timestamp
from emberwatch.parsing.template_parser import TemplateParser
from emberwatch.pipeline.lines import LogPipeline, Settings, settings_for

# --- labels -------------------------------------------------------------------------


def test_hdfs_labels_and_missing_columns(fixtures_dir, tmp_path):
    rows = labels.read_hdfs(fixtures_dir / "anomaly_label_sample.csv")
    assert ("blk_-4444444444444444444", "Anomaly") in rows and len(rows) == 4
    bad = tmp_path / "bad.csv"
    bad.write_text("id,label\nx,Normal\n")
    with pytest.raises(ValueError, match="BlockId"):
        labels.read_hdfs(bad)


def test_label_file_missing_or_dataset_without_labels(tmp_path):
    with pytest.raises(FileNotFoundError, match="download HDFS_v1 first"):
        labels.load_labels(None, "raw", "HDFS_v1", tmp_path)
    with pytest.raises(ValueError, match="stored during ingest"):
        labels.load_labels(None, "raw", "BGL", tmp_path)
    with pytest.raises(ValueError, match="no labels for my-app"):
        labels.load_labels(None, "raw", "my-app", tmp_path)


# --- sessions -----------------------------------------------------------------------


def test_only_hdfs_has_sessions():
    two_blocks = "Received block blk_1 and blk_-2 and blk_1 again"
    assert sessions_for("HDFS_v1", two_blocks) == ["blk_1", "blk_-2"]
    assert sessions_for("BGL", two_blocks) == []  # time windows instead


# --- timestamps ---------------------------------------------------------------------


HDFS_LINE = "081109 203615 148 INFO dfs.DataNode$PacketResponder: x"
LINUX_LINE = "Jun 14 15:16:01 combo sshd(pam_unix)[19939]: x"
HPC_LINE = "134681 node-246 unix.hw state_change.unavailable 1077804742 1 Component State Change"


@pytest.mark.parametrize(
    ("fmt", "line", "expected"),
    [
        ("HDFS", HDFS_LINE, datetime(2008, 11, 9, 20, 36, 15)),
        ("Linux", LINUX_LINE, datetime(2000, 6, 14, 15, 16, 1)),  # no year in the log
        ("HPC", HPC_LINE, datetime(2004, 2, 26, 14, 12, 22)),  # epoch seconds, UTC
        ("HPC", HPC_LINE.replace("1077804742", "1"), None),  # the node's clock was not set
    ],
)
def test_timestamps_epoch_and_year_less(fmt, line, expected):
    assert parse_timestamp(parse_line(1, line, fmt)) == expected


def test_line_without_header_has_no_timestamp():
    assert parse_timestamp(parse_line(1, "\tat org.apache.Foo.bar(Foo.java:12)", "Hadoop")) is None


# --- batch settings and rows ----------------------------------------------------------


def test_known_dataset_uses_catalog_settings_unknown_is_detected():
    assert settings_for("BGL", []) == Settings("BGL", 0.5, 4, (r"core\.\d+",))
    lines = ["2024-05-01 10:00:00,123 - app.main - ERROR - boom"] * 5
    assert settings_for("my-service", lines) == Settings("python-asctime", generic=True)


def test_log_files_skips_other_suffixes(tmp_path):
    (tmp_path / "a").mkdir()
    for name in ("a/x.log", "a/README.md", "y", "labels.csv"):
        (tmp_path / name).write_text("line\n")
    assert [p.relative_to(tmp_path).as_posix() for p in log_files(tmp_path)] == ["a/x.log", "y"]


def _pipeline(dataset):
    return LogPipeline(settings_for(dataset, []))


def test_build_rows_skips_blank_lines_masks_and_links_sessions(fixtures_dir):
    lines = list(read_numbered_lines(fixtures_dir / "hdfs_sample.log")) + [(999, "   ")]
    log_rows, session_rows, template_ids = build_rows(
        _pipeline("HDFS_v1"), "HDFS_v1", "HDFS.log", lines
    )
    assert len(log_rows) == len(lines) - 1
    assert all(r[0] == "HDFS_v1" and r[3] is not None for r in log_rows)  # dataset, ts
    assert all("blk_" not in r[10] and "10.0." not in r[10] for r in log_rows)  # masked
    last_no = lines[-2][0]  # the last line names two blocks
    assert sorted(s for _, _, n, s in session_rows if n == last_no) == [
        "blk_-4444444444444444444",
        "blk_3333333333333333333",
    ]
    assert len(template_ids) >= 5


def test_build_rows_keeps_bgl_line_label(fixtures_dir):
    lines = list(read_numbered_lines(fixtures_dir / "loghub" / "BGL.log"))[:50]
    log_rows, session_rows, _ = build_rows(_pipeline("BGL"), "BGL", "BGL.log", lines)
    got = {r[7] for r in log_rows}  # label column
    assert "-" in got and len(got) > 1  # normal and alert lines
    assert all(r[8] and r[8].startswith("R") for r in log_rows)  # the node, unmasked
    assert not any(r[8] in r[10] for r in log_rows)
    assert session_rows == []


def test_build_rows_drops_nul_bytes_and_nul_only_lines(fixtures_dir):
    first = list(read_numbered_lines(fixtures_dir / "loghub" / "BGL.log"))[0][1]
    lines = [(1, first[:20] + "\x00\x00" + first[20:]), (2, "\x00\x00\x00")]
    log_rows, _, _ = build_rows(_pipeline("BGL"), "BGL", "BGL.log", lines)
    assert len(log_rows) == 1
    assert not any("\x00" in v for v in log_rows[0] if isinstance(v, str))
    clean, _, _ = build_rows(_pipeline("BGL"), "BGL", "BGL.log", [(1, first)])
    assert log_rows[0][9] == clean[0][9]  # same content as the line without NUL bytes


# --- template accuracy ------------------------------------------------------------------


def test_grouping_accuracy_counts_only_exact_groups():
    from emberwatch.ingestion.accuracy import grouping_accuracy

    assert grouping_accuracy(["a", "a", "b"], [1, 1, 2]) == 1.0
    assert grouping_accuracy(["a", "a", "b"], [1, 1, 1]) == 0.0  # one merged group
    assert grouping_accuracy(["a", "a", "b"], [1, 2, 3]) == pytest.approx(1 / 3)  # split
    with pytest.raises(ValueError):
        grouping_accuracy(["a"], [1, 2])


def test_variable_patterns_never_change_the_token_count():
    parser = TemplateParser(variables=(r"/.+?\s", r"<\d+\ssec"))
    msg = "GET /v2/servers/detail HTTP/1.1 took <1 sec ok"
    marked = parser._mark_variables(msg)
    assert marked == "GET <*> HTTP<*> took <*> <*> ok"
    assert len(marked.split()) == len(msg.split())
