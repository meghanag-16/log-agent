"""Regex patterns for sensitive values, shared by the bulk masker and Presidio.

Keeping one list means ingest-time masking and model-time masking hide the same things.
No pattern may match whitespace: the parser relies on masking never changing the number
of whitespace-separated tokens in a line.
"""

from __future__ import annotations

import re
from dataclasses import dataclass


@dataclass(frozen=True)
class MaskPattern:
    entity: str  # Presidio entity name
    placeholder: str  # text that replaces the value
    regex: str


# Order matters: earlier patterns are applied first. The lengths in the email pattern are
# the limits of the mail standard; without them a very long line takes minutes.
PATTERNS: tuple[MaskPattern, ...] = (
    MaskPattern(
        "EMAIL_ADDRESS",
        "<EMAIL>",
        r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,255}\.[A-Za-z]{2,}",
    ),
    MaskPattern(
        "UUID",
        "<UUID>",
        r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b",
    ),
    MaskPattern(
        "IP_ADDRESS",
        "<IP>",
        r"(?<![\d.])(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)(?![\d.])",
    ),
    MaskPattern("HDFS_BLOCK_ID", "<BLOCK_ID>", r"blk_-?\d+"),
)

BLOCK_ID_RE = re.compile(r"blk_-?\d+")
IP_RE = re.compile(next(p.regex for p in PATTERNS if p.entity == "IP_ADDRESS"))
