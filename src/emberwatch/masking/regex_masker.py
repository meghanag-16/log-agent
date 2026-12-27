"""Fast regex masking used at ingest time on every log line.

Presidio's NLP pipeline is far too slow for millions of lines, and HDFS values are
structured (IPs, block IDs), which regex handles exactly. See presidio_masker.py for
the slower masker applied to text that is sent to a model.
"""

from __future__ import annotations

import re

from emberwatch.masking.patterns import BLOCK_ID_RE, PATTERNS

_COMPILED = tuple((re.compile(p.regex), p.placeholder) for p in PATTERNS)


def mask_text(text: str) -> str:
    for regex, placeholder in _COMPILED:
        text = regex.sub(placeholder, text)
    return text


def extract_block_ids(text: str) -> list[str]:
    """Return the distinct block IDs in a line, in order of first appearance."""
    return list(dict.fromkeys(BLOCK_ID_RE.findall(text)))
