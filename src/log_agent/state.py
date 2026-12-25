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


def load_config_env(path: Path | None = None) -> None:
    """Settings from ~/.log-agent/config.env (KEY=VALUE lines); the environment wins."""
    path = path or state_dir() / "config.env"
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip().strip('"').strip("'")
        if value and key not in os.environ:
            os.environ[key] = value
