"""Masking for any log format.

template_text() replaces values that change from line to line (numbers, hex, IPs,
UUIDs, emails, URLs, paths) so that lines of the same kind fall into one template.
redact() hides secrets (API keys, tokens, passwords, private keys, connection strings)
and personal values (emails, IPs) before any text leaves the machine for a cloud model;
it keeps everything else, because the model needs the real message and code.
"""

from __future__ import annotations

import re

# --- secrets: applied to every text sent to a model --------------------------------------

SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("<PRIVATE_KEY>", re.compile(
        r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.S)),
    ("<JWT>", re.compile(r"\beyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]{8,}")),
    ("<API_KEY>", re.compile(
        r"\b(?:sk-[A-Za-z0-9_-]{16,}|gsk_[A-Za-z0-9]{20,}|sk-or-v1-[a-f0-9]{32,}|"
        r"AIza[0-9A-Za-z_-]{30,}|ghp_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}|"
        r"xox[abpr]-[A-Za-z0-9-]{10,}|AKIA[0-9A-Z]{16})\b")),
    ("<CREDENTIALS>", re.compile(r"(?<=://)[^/\s:@]+:[^/\s@]+(?=@)")),
    (r"\1<SECRET>", re.compile(
        r"(?i)(\b(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|"
        r"authorization|client[_-]?secret)[\"']?\s*[:=]\s*[\"']?)"
        r"(?!<|bearer\b)[^\s\"',;&]{4,}")),
    (r"\1<SECRET>", re.compile(r"(?i)(\bbearer )[A-Za-z0-9._~+/-]{8,}=*")),
    ("<EMAIL>", re.compile(r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,255}\.[A-Za-z]{2,}")),
    ("<IP>", re.compile(
        r"(?<![\d.])(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)(?![\d.])")),
)  # fmt: skip


def redact(text: str) -> tuple[str, int]:
    """Text with secrets and personal values replaced, and how many were replaced."""
    total = 0
    for placeholder, rx in SECRET_PATTERNS:
        text, n = rx.subn(placeholder, text)
        total += n
    return text, total


# --- structure: applied before template mining -------------------------------------------

TEMPLATE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("<URL>", re.compile(r"\b[a-z][a-z0-9+.-]{0,30}://\S+")),
    ("<EMAIL>", re.compile(r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,255}\.[A-Za-z]{2,}")),
    ("<UUID>", re.compile(
        r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")),
    ("<IP>", re.compile(
        r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?(?![\d.])")),
    ("<HEX>", re.compile(r"\b0[xX][0-9a-fA-F]+\b|\b[0-9a-fA-F]{12,}\b")),
    ("<PATH>", re.compile(r"(?<![\w.])(?:[A-Za-z]:)?(?:[\\/][\w.@~-]+){2,}[\\/]?")),
    ("<NUM>", re.compile(r"(?<![\w.])[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?(?![\w.])")),
)  # fmt: skip


def template_text(text: str) -> str:
    for placeholder, rx in TEMPLATE_PATTERNS:
        text = rx.sub(placeholder, text)
    return text
