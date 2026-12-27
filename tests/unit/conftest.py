import re
from pathlib import Path

import pytest

EXAMPLE = Path(__file__).resolve().parents[2] / ".env.example"
SETTINGS = re.findall(r"(?m)^#? ?([A-Z][A-Z0-9_]+)=", EXAMPLE.read_text(encoding="utf-8"))


@pytest.fixture(autouse=True)
def no_settings_of_this_computer(monkeypatch):
    """Unit tests see the defaults. Importing dbt loads the .env of the current folder, so the
    database names, passwords and models of one laptop would otherwise decide what passes."""
    for name in (*SETTINGS, "DATABASE_URL", "READONLY_DATABASE_URL"):
        monkeypatch.delenv(name, raising=False)
