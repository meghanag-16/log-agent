from datetime import datetime

from log_agent.parsing.hdfs_line import parse_line


def test_parses_header_fields():
    rec = parse_line(
        "081109 203615 148 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block "
        "blk_38865049064139660 terminating"
    )
    assert rec.ts == datetime(2008, 11, 9, 20, 36, 15)
    assert rec.pid == 148
    assert rec.level == "INFO"
    assert rec.component == "dfs.DataNode$PacketResponder"
    assert rec.content == "PacketResponder 1 for block blk_38865049064139660 terminating"


def test_message_with_colons_keeps_everything_after_first_separator():
    rec = parse_line("081109 204219 222 WARN dfs.DataNode$DataXceiver: 10.0.0.1:50010:Got x")
    assert rec.content == "10.0.0.1:50010:Got x"


def test_unparsable_line_keeps_full_text():
    rec = parse_line("garbage without a header")
    assert rec.ts is None and rec.level is None
    assert rec.content == "garbage without a header"


def test_invalid_date_gives_null_timestamp():
    rec = parse_line("081399 203615 1 INFO a.b: month 13")
    assert rec.ts is None
    assert rec.content == "month 13"
