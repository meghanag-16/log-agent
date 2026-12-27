"""Recorded answers of the agent for the example logs (demo/answers.json).

The dashboard plays them when no model can be reached, always with the name of the model and
the day. `emberwatch demo record` writes them; an answer made by rules is not kept.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

from emberwatch.state import project_path, write_json

PATH = Path("demo/answers.json")


def recorded(log_id: str, incident: int) -> dict[str, Any] | None:
    try:
        kept = json.loads(project_path(PATH).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    return kept.get(f"{log_id}/{incident}")


def record(log_id: str, incident: int, answer: dict[str, Any]) -> None:
    path = project_path(PATH)
    kept = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    kept[f"{log_id}/{incident}"] = answer | {"recorded": date.today().isoformat()}
    write_json(path, kept)
