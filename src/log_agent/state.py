"""Small JSON files under ~/.log-agent (or LOG_AGENT_HOME): model usage and the memory of
past problems."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any


def state_dir() -> Path:
    return Path(os.getenv("LOG_AGENT_HOME") or Path.home() / ".log-agent")


def write_json(path: Path, data: Any) -> None:
    """Replaces the file in one step, so a crash never leaves half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1)
    os.replace(tmp, path)
