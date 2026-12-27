import os
from pathlib import Path

import pytest

from emberwatch.config import load_settings
from emberwatch.state import load_config_env, state_dir

ENV_VARS = (
    "DATABASE_URL",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "POSTGRES_DB",
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "OLLAMA_HOST",
    "LLM_MODEL",
    "EMBED_MODEL",
)


def test_defaults_match_compose(monkeypatch):
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    s = load_settings()
    assert s.database_url == "postgresql://emberwatch:emberwatch@localhost:5433/emberwatch"
    assert s.ollama_host == "http://localhost:11434"
    assert s.llm_model == "qwen3:1.7b"
    assert s.embed_model == "qwen3-embedding:0.6b"


def test_url_built_from_parts(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")
    monkeypatch.setenv("POSTGRES_PORT", "6000")
    assert load_settings().database_url.endswith(":secret@localhost:6000/emberwatch")


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@db:5432/x")
    monkeypatch.setenv("OLLAMA_HOST", "http://ollama:11434/")
    s = load_settings()
    assert s.database_url == "postgresql://u:p@db:5432/x"
    assert s.ollama_host == "http://ollama:11434"


def test_special_characters_in_password_are_encoded(monkeypatch):
    from psycopg.conninfo import conninfo_to_dict

    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("POSTGRES_PASSWORD", "p@ss:w/rd#1")
    params = conninfo_to_dict(load_settings().database_url)
    assert params["password"] == "p@ss:w/rd#1"
    assert params["host"] == "localhost"


def test_keys_and_memory_kept_under_the_earlier_name_are_taken_over(tmp_path, monkeypatch):
    monkeypatch.delenv("EMBERWATCH_HOME", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    folder, earlier = tmp_path / ".emberwatch", tmp_path / ".log-agent"
    assert state_dir() == folder  # a new user: nothing to take over
    earlier.mkdir()
    (earlier / "config.env").write_text("GROQ_API_KEY=k\n")

    def in_use(*_):
        raise PermissionError("a file in it is open")

    with monkeypatch.context() as m:
        m.setattr(Path, "rename", in_use)
        assert state_dir() == earlier  # still found, and moved the next time
    assert state_dir() == folder and not earlier.exists()
    assert (folder / "config.env").read_text() == "GROQ_API_KEY=k\n"
    earlier.mkdir()
    assert state_dir() == folder and earlier.exists()  # never replaces what is there


def test_a_setting_that_is_no_number_is_named(monkeypatch):
    monkeypatch.setenv("DB_STATEMENT_TIMEOUT_MS", "30s")
    with pytest.raises(ValueError, match="DB_STATEMENT_TIMEOUT_MS must be a number, not '30s'"):
        load_settings()


def test_the_command_reads_env_of_the_project_and_the_environment_wins(tmp_path, monkeypatch):
    (tmp_path / "config.env").write_text("LLM_MODEL=a\nEMBED_MODEL=b\nPOSTGRES_PORT=1\n")
    (tmp_path / "x.env").write_text("\ufeffEMBED_MODEL='c'\nPOSTGRES_PORT=2\n", encoding="utf-8")
    monkeypatch.setenv("EMBERWATCH_HOME", str(tmp_path))
    monkeypatch.setenv("EMBERWATCH_ENV_FILE", str(tmp_path / "x.env"))
    monkeypatch.setenv("POSTGRES_PORT", "3")
    for name in ("LLM_MODEL", "EMBED_MODEL"):
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)
    load_config_env()
    found = [os.environ[k] for k in ("LLM_MODEL", "EMBED_MODEL", "POSTGRES_PORT")]
    assert found == ["a", "c", "3"]
    (tmp_path / "x.env").write_bytes("NAME=\xe9".encode("latin-1"))
    with pytest.raises(ValueError, match="not UTF-8"):
        load_config_env()
