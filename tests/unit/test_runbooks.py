import pytest

from emberwatch.agent.runbooks import (
    QUERY_INSTRUCTION,
    keyword_query,
    load_runbooks,
    parse_runbook,
)

TEXT = """# Disk full on a DataNode

Short overview line.

## Log signs
- No space left on device

## Next steps
1. Free space.
"""


def test_sections_become_chunks():
    chunks = parse_runbook("disk-full", TEXT)
    assert [c.section for c in chunks] == ["Overview", "Log signs", "Next steps"]
    assert all(c.title == "Disk full on a DataNode" for c in chunks)
    assert chunks[1].body == "- No space left on device"
    assert chunks[1].text.startswith("Disk full on a DataNode\nLog signs\n")
    assert [c.chunk_no for c in chunks] == [0, 1, 2]


def test_hash_changes_with_text():
    a = parse_runbook("x", TEXT)[2]
    b = parse_runbook("x", TEXT.replace("Free space.", "Add a disk."))[2]
    assert a.content_hash != b.content_hash
    assert a.content_hash == parse_runbook("x", TEXT)[2].content_hash


def test_title_is_required():
    with pytest.raises(ValueError, match="title"):
        parse_runbook("bad", "## Log signs\n- x\n")
    with pytest.raises(ValueError, match="no text"):
        parse_runbook("empty", "# Title only\n")


def test_project_runbooks_parse(runbooks_dir):
    chunks = load_runbooks(runbooks_dir)
    ids = {c.runbook_id for c in chunks}
    assert "README" not in ids
    assert len(ids) >= 8
    # Every runbook says how the failure shows up in the logs.
    for rid in ids:
        sections = {c.section for c in chunks if c.runbook_id == rid}
        assert "Log signs" in sections, rid


def test_project_runbooks_hold_no_unmasked_values(runbooks_dir):
    import re

    text = " ".join(c.text for c in load_runbooks(runbooks_dir))
    assert not re.search(r"\d+\.\d+\.\d+\.\d+", text)
    assert not re.search(r"blk_-?\d+", text)


def test_query_instruction_is_one_prefix():
    assert QUERY_INSTRUCTION.endswith("Query: ")


def test_keyword_query_keeps_only_words():
    assert keyword_query("PacketResponder <*> for <BLOCK_ID> block Interrupted.") == (
        "packetresponder | for | block | id | interrupted"
    )
    assert keyword_query("<*> 1 2 :") == ""
    assert keyword_query("a b") == ""
