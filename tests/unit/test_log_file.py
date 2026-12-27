"""Which files a client of the MCP server or the API can have read."""

import pytest

from emberwatch.mcp_server import tools
from emberwatch.mcp_server.tools import resolve_path


def test_a_file_over_the_size_limit_is_refused(tmp_path, monkeypatch):
    path = tmp_path / "a.log"
    path.write_bytes(b"x" * 100)
    monkeypatch.setattr(tools, "MAX_FILE_BYTES", 100)
    assert resolve_path("a.log", tmp_path) == path
    path.write_bytes(b"x" * 101)
    with pytest.raises(ValueError, match="larger than"):
        resolve_path("a.log", tmp_path)


def test_paths_outside_the_root_are_refused(tmp_path, monkeypatch):
    inside = tmp_path / "logs" / "a.log"
    inside.parent.mkdir()
    inside.write_text("x\n", encoding="utf-8")
    assert resolve_path("logs/a.log", tmp_path) == inside
    assert resolve_path(str(inside), tmp_path) == inside
    monkeypatch.setenv("LOG_FILES_ROOT", str(inside.parent))  # what the MCP server uses
    assert resolve_path("a.log") == inside
    with pytest.raises(ValueError, match="outside"):
        resolve_path(str(tmp_path / "b.log"))
    with pytest.raises(ValueError, match="outside"):
        resolve_path("../a.log", tmp_path / "logs")
    with pytest.raises(ValueError, match="not a file"):
        resolve_path("logs", tmp_path)
