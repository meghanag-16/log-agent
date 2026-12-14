from log_agent.ingestion.batch import chunked, read_numbered_lines
from log_agent.ingestion.pipeline import build_rows
from log_agent.parsing.template_parser import TemplateParser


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


def test_build_rows_masks_and_links_blocks(fixtures_dir):
    lines = list(read_numbered_lines(fixtures_dir / "hdfs_sample.log"))
    log_rows, block_rows, template_ids = build_rows(TemplateParser(), "s", lines)
    assert len(log_rows) == len(lines)
    for row in log_rows:
        content_masked = row[7]
        assert "10.0." not in content_masked and "blk_" not in content_masked
    # The last line names two blocks, so it gives two links.
    last_no = lines[-1][0]
    assert sorted(b for s, n, b in block_rows if n == last_no) == [
        "blk_-4444444444444444444",
        "blk_3333333333333333333",
    ]
    assert len(template_ids) >= 5
