"""Memory of past problems: seen before, when, what caused it and what fixed it.

Every error pattern has a fingerprint made of its fixed words (Pattern.fingerprint), so the
same problem is recognised in another log or on another day. Kept in one JSON file,
incidents.json, with masked text only. Every change reads the file again first, because the API, a
running `watch` and other commands share it.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

from emberwatch.pipeline.analysis import Pattern
from emberwatch.state import locked, state_dir, write_json

MAX_SIGHTINGS = 20  # kept per problem; the total is counted separately


class IncidentMemory:
    def __init__(self, path: Path | None = None) -> None:
        self.path = path or state_dir() / "incidents.json"
        self.entries: dict[str, dict[str, Any]] = self._load()

    def _load(self) -> dict[str, dict[str, Any]]:
        try:
            text = self.path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return {}
        try:
            data = json.loads(text)
            if not isinstance(data, dict):
                raise ValueError("not a JSON object")
            for entry in data.values():
                for s in entry["seen"]:
                    if "key" in s:  # written before sightings had an end: "source|time or line"
                        start = s.pop("key").rpartition("|")[2]
                        s["first"] = s["last"] = int(start) if start.isdecimal() else start
            return data
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            # Notes on past fixes are worth saving, so a damaged file is kept aside.
            aside = self.path.with_suffix(".damaged.json")
            self.path.replace(aside)
            print(f"emberwatch: {self.path} is damaged ({exc}); moved to {aside}", file=sys.stderr)
            return {}

    def record(self, patterns: Iterable[Pattern], source: str) -> dict[str, dict[str, Any]]:
        """Remember these error patterns of one log. Returns what was known about each one
        before (other sightings, a noted fix), by fingerprint; a problem met for the first
        time is not in the result.

        Reading a log again, or another part of it, is the same sighting (_same); the
        sighting then grows to cover both parts.
        """
        with locked(self.path):
            self.entries = self._load()
            return self._record(patterns, source)

    def _record(self, patterns: Iterable[Pattern], source: str) -> dict[str, dict[str, Any]]:
        now = datetime.now().isoformat(sep=" ", timespec="seconds")
        # Two patterns with the same fixed words are one problem, not two sightings.
        problems: dict[str, list[Pattern]] = {}
        for p in patterns:
            problems.setdefault(p.fingerprint, []).append(p)
        known: dict[str, dict[str, Any]] = {}
        for fingerprint, group in problems.items():
            new = _sighting(group, source, now)
            entry = self.entries.setdefault(
                fingerprint,
                {"pattern": group[0].template, "times_seen": 0, "fix": None, "seen": []},
            )
            same = [s for s in entry["seen"] if _same(s, new)]
            earlier = [s for s in entry["seen"] if s not in same]
            times_before = entry["times_seen"] - len(same)
            if earlier or entry["fix"]:
                known[fingerprint] = {
                    "times_before": times_before,
                    "last": earlier[-1] if earlier else None,
                    "fix": entry["fix"],
                }
            for s in same:
                if s["first"] < new["first"]:
                    new["first"], new["when"] = s["first"], s["when"]
                new["last"] = max(new["last"], s["last"])
                new["lines"] = max(new["lines"], s["lines"])
            entry["times_seen"] = times_before + 1
            entry["seen"] = [*earlier, new][-MAX_SIGHTINGS:]
        write_json(self.path, self.entries)
        return known

    def recall(
        self, patterns: Iterable[Pattern], source: str | None = None
    ) -> dict[str, dict[str, Any]]:
        """What is known about these patterns, by fingerprint, without remembering them:
        sightings in other logs than source, the noted fix, and the cause a model suggested
        for another log. The cause it suggested for the same log is left out: it came from the
        same lines, so a new investigation would take its own guess for a confirmation."""
        known: dict[str, dict[str, Any]] = {}
        for p in patterns:
            entry = self.entries.get(p.fingerprint)
            if entry is None:
                continue
            seen = [s for s in entry["seen"] if not _same_log(s["source"], source)]
            cause = entry.get("cause")
            # A cause written before its log was kept cannot be told apart, so it is not used.
            if cause and ("source" not in cause or _same_log(cause["source"], source)):
                cause = None
            if seen or entry["fix"] or cause:
                known[p.fingerprint] = {
                    "pattern": entry["pattern"],
                    "seen_in_other_logs": len(seen),
                    "last": seen[-1] if seen else None,
                    "fix": entry["fix"],
                    "cause": cause,
                }
        return known

    def set_cause(self, fingerprint: str, cause: str, model: str, source: str) -> None:
        """Keep the cause a model suggested for a log, for the same problem in another one."""
        when = datetime.now().isoformat(sep=" ", timespec="seconds")
        with locked(self.path):
            self.entries = self._load()
            self.entries[fingerprint]["cause"] = {
                "text": cause, "model": model, "source": source, "when": when,
            }  # fmt: skip
            write_json(self.path, self.entries)

    def set_fix(self, fingerprint: str, fix: str) -> dict[str, Any]:
        """Note what fixed a problem; raises KeyError for an unknown fingerprint."""
        with locked(self.path):
            self.entries = self._load()
            entry = self.entries[fingerprint]
            entry["fix"] = fix.strip() or None
            write_json(self.path, self.entries)
        return entry


def _same_log(a: str, b: str | None) -> bool:
    """BGL.log and the stored dataset BGL are one log."""
    return b is not None and a.lower().removesuffix(".log") == b.lower().removesuffix(".log")


def _sighting(group: list[Pattern], source: str, now: str) -> dict[str, Any]:
    """Where one log shows a problem: from its first to its last time or, in a log
    without times, line."""
    times = [t.isoformat(sep=" ") for p in group for t in (p.first_ts, p.last_ts) if t]
    lines = [n for p in group for n in (*p.error_lines[:1], p.last_line)]
    return {
        "source": source,
        "first": min(times or lines),
        "last": max(times or lines),
        "when": min(times, default=now),
        "lines": sum(p.n_errors for p in group),
    }


def _same(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Whether two sightings are parts of one: the same source and, in a log with times,
    times that overlap. Line numbers overlap in any two logs, so without times the parts
    must start or end at the same line, as two readings of one file do."""
    if a["source"] != b["source"] or type(a["first"]) is not type(b["first"]):
        return False
    if isinstance(a["first"], str):
        return a["first"] <= b["last"] and b["first"] <= a["last"]
    return a["first"] == b["first"] or a["last"] == b["last"]
