"""Which session(s) a log line belongs to.

A session is the unit the block detectors score. In HDFS_v1 it is the block: a line
belongs to every block id it names, and Loghub labels whole blocks. Other logs have no
sessions; their lines are grouped into fixed time windows (pipeline/windows.py, dbt).
"""

from __future__ import annotations

from emberwatch.masking.regex_masker import extract_block_ids


def sessions_for(dataset: str, content: str) -> list[str]:
    """Distinct session ids of one line, in order of first appearance."""
    return extract_block_ids(content) if dataset == "HDFS_v1" else []
