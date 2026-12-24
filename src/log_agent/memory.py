"""Memory of past problems: seen before, when, and what fixed it.

Every error pattern has a fingerprint made of its fixed words (Pattern.fingerprint), so the
same problem is recognised in another log or on another day. Kept in one JSON file,
incidents.json, with masked text only.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

from log_agent.pipeline.analysis import Pattern
from log_agent.state import state_dir, write_json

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
            return data
        except ValueError as exc:
            # Notes on past fixes are worth saving, so a damaged file is kept aside.
            aside = self.path.with_suffix(".damaged.json")
            self.path.replace(aside)
            print(f"log-agent: {self.path} is damaged ({exc}); moved to {aside}", file=sys.stderr)
            return {}

    def record(self, patterns: Iterable[Pattern], source: str) -> dict[str, dict[str, Any]]:
        """Remember these error patterns of one log. Returns what was known about each one
        before (other sightings, a noted fix), by fingerprint; a problem met for the first
        time is not in the result.

        Reading the same log again is the same sighting: it is recognised by its source and
        the time (or line) of the first error, and only its count is brought up to date.
        """
        now = datetime.now().isoformat(sep=" ", timespec="seconds")
        known: dict[str, dict[str, Any]] = {}
        for p in patterns:
            when = p.first_ts.isoformat(sep=" ") if p.first_ts else None
            key = f"{source}|{when or p.error_lines[0]}"
            entry = self.entries.setdefault(
                p.fingerprint, {"pattern": p.template, "times_seen": 0, "fix": None, "seen": []}
            )
            same = next((s for s in entry["seen"] if s["key"] == key), None)
            earlier = [s for s in entry["seen"] if s is not same]
            if earlier or entry["fix"]:
                known[p.fingerprint] = {
                    "times_before": entry["times_seen"] - (same is not None),
                    "last": earlier[-1] if earlier else None,
                    "fix": entry["fix"],
                }
            if same is not None:
                same["lines"] = p.n_errors
                continue
            entry["times_seen"] += 1
            entry["seen"].append(
                {"key": key, "source": source, "when": when or now, "lines": p.n_errors}
            )
            del entry["seen"][:-MAX_SIGHTINGS]
        write_json(self.path, self.entries)
        return known

    def set_fix(self, fingerprint: str, fix: str) -> dict[str, Any]:
        """Note what fixed a problem; raises KeyError for an unknown fingerprint."""
        entry = self.entries[fingerprint]
        entry["fix"] = fix.strip() or None
        write_json(self.path, self.entries)
        return entry
