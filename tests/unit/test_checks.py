import urllib.error

from log_agent import checks
from log_agent.config import load_settings


def test_ollama_reports_missing_models(monkeypatch):
    monkeypatch.setattr(checks, "_get_json", lambda url, timeout=5.0: {"models": []})
    ok, msg = checks.check_ollama(load_settings())
    assert not ok
    assert "not pulled" in msg


def test_ollama_ok_when_both_models_present(monkeypatch):
    s = load_settings()
    tags = {"models": [{"name": s.llm_model}, {"name": s.embed_model}]}
    monkeypatch.setattr(checks, "_get_json", lambda url, timeout=5.0: tags)
    ok, _ = checks.check_ollama(s)
    assert ok


def test_ollama_unreachable(monkeypatch):
    def boom(url, timeout=5.0):
        raise urllib.error.URLError("refused")

    monkeypatch.setattr(checks, "_get_json", boom)
    ok, msg = checks.check_ollama(load_settings())
    assert not ok
    assert "cannot reach" in msg


def test_redpanda_is_optional(monkeypatch):
    def boom(url, timeout=5):
        raise urllib.error.URLError("refused")

    monkeypatch.setattr(checks.urllib.request, "urlopen", boom)
    ok, msg = checks.check_redpanda(load_settings())
    assert ok
    assert "not running" in msg


def test_postgres_unreachable_is_reported(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://x:y@127.0.0.1:1/none")
    ok, msg = checks.check_postgres(load_settings())
    assert not ok
    assert "cannot connect" in msg


def test_packages_import():
    import log_agent.agent  # noqa: F401
    import log_agent.api  # noqa: F401
    import log_agent.detection  # noqa: F401
    import log_agent.ingestion  # noqa: F401
    import log_agent.masking  # noqa: F401
    import log_agent.parsing  # noqa: F401
