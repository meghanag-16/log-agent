"""Split an HDFS_v1 log line into its header fields and message body.

Line format:  <yyMMdd> <HHmmss> <pid> <LEVEL> <component>: <message>
Example:      081109 203615 148 INFO dfs.DataNode$PacketResponder: PacketResponder 1 ...
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime

_HEADER = re.compile(r"^(\d{6}) (\d{6}) (\d+) ([A-Z]+) ([^:\s]+): ?(.*)$")


@dataclass(frozen=True)
class HdfsLine:
    ts: datetime | None
    pid: int | None
    level: str | None
    component: str | None
    content: str  # message body, or the whole line when the header did not parse


def _parse_ts(date: str, time: str) -> datetime | None:
    # The file has no time zone, so timestamps are stored as they appear (no zone).
    try:
        return datetime.strptime(date + time, "%y%m%d%H%M%S")
    except ValueError:
        return None


def parse_line(line: str) -> HdfsLine:
    m = _HEADER.match(line)
    if not m:
        return HdfsLine(ts=None, pid=None, level=None, component=None, content=line)
    date, time, pid, level, component, content = m.groups()
    return HdfsLine(
        ts=_parse_ts(date, time),
        pid=int(pid),
        level=level,
        component=component,
        content=content,
    )
