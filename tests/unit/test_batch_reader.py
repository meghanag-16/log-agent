from log_agent.ingestion.batch import chunked, read_numbered_lines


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
