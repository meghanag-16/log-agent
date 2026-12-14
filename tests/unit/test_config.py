from log_agent.config import load_settings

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
    assert s.database_url == "postgresql://logagent:logagent@localhost:5433/logagent"
    assert s.ollama_host == "http://localhost:11434"
    assert s.llm_model == "qwen3:1.7b"
    assert s.embed_model == "qwen3-embedding:0.6b"


def test_url_built_from_parts(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")
    monkeypatch.setenv("POSTGRES_PORT", "6000")
    assert load_settings().database_url.endswith(":secret@localhost:6000/logagent")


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
