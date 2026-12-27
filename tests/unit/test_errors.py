"""The error rule on real lines, and its copy in the dbt settings."""

from pathlib import Path

import pytest
import yaml

from emberwatch.logs import errors
from emberwatch.logs.errors import is_error

DBT_PROJECT = Path(__file__).parents[2] / "dbt" / "dbt_project.yml"

CASES = [
    # Normal lines that contain an error word (BGL, Zookeeper, OpenStack).
    ("INFO", "instruction cache parity error corrected", False),
    ("INFO", "total of 3 ddr error(s) detected and corrected", False),
    ("INFO", "Established session with negotiated timeout 10000 for client", False),
    ("INFO", "HTTP exception thrown: No instances found for any event", False),
    ("INFO", "program interrupt: imprecise exception......0", False),
    ("DEBUG", "retry on failure is enabled", False),
    # Failures that HDFS logs at INFO.
    ("INFO", "writeBlock <BLOCK_ID> received exception java.io.IOException: broken", True),
    ("INFO", "writeBlock <BLOCK_ID> received exception <*>", True),
    ("INFO", "<IP>:50010:Exception writing block <BLOCK_ID> to mirror <IP>:50010", True),
    ("INFO", "PacketResponder <*> Exception <*>", True),
    # The level decides.
    ("ERROR", "all good", True),
    ("FATAL", "<EMPTY>", True),
    # Without a level, or at WARN, the words decide.
    (None, "authentication failure; logname= uid=0", True),
    (None, "Connection timed out", True),
    (None, "Out of memory: Killed process 812 (java)", True),
    ("WARN", "<IP>:50010:Got exception while serving <BLOCK_ID> to /<IP>:", True),
    ("WARN", "Redundant addStoredBlock request received", False),
    (None, "12 passed, 0 failed", False),
    (None, "finished without errors", False),
    (None, "error=null status=ok", False),
    (None, "connect timeout=30 retries=2", False),
    (None, "writing to /var/log/error.log", False),
    (None, "loading error-handler and failover modules", False),
    (None, "0 errors, then the disk failed", True),
]


@pytest.mark.parametrize(("level", "text", "expected"), CASES)
def test_error_rule(level, text, expected):
    assert is_error(level, text) is expected


def test_dbt_uses_the_same_rule():
    var = yaml.safe_load(DBT_PROJECT.read_text(encoding="utf-8"))["vars"]
    assert var["thrown_pattern"] == errors.THROWN_PATTERN
    assert var["failure_pattern"] == errors.FAILURE_PATTERN
    assert var["harmless_pattern"] == errors.HARMLESS_PATTERN
    assert tuple(var["error_levels"]) == errors.ERROR_LEVELS
    assert tuple(var["info_levels"]) == errors.INFO_LEVELS


def test_errors_in_other_languages_and_words_of_your_own(monkeypatch):
    for text in ("conexión rechazada: fallo de red", "Verbindung fehlgeschlagen",
                 "échec de la connexion", "falha ao gravar", "accesso negato"):  # fmt: skip
        assert is_error(None, text) and is_error("WARN", text) and not is_error("INFO", text)
    for text in ("copia terminada sin errores", "0 Fehler", "aucune erreur", "nessun errore",
                 "Terrorismo", "fallback chosen"):  # fmt: skip
        assert not is_error(None, text)
    assert not is_error(None, "order 7: storno")
    monkeypatch.setenv("ERROR_WORDS", "storno, defekt")
    assert is_error(None, "order 7: storno") and not is_error(None, "stornos: none")
