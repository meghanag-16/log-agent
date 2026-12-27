import urllib.error

import httpx

from emberwatch import checks
from emberwatch.config import load_settings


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


def test_postgres_unreachable_is_reported(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://x:y@127.0.0.1:1/none")
    ok, msg = checks.check_postgres(load_settings())
    assert not ok
    assert "cannot connect" in msg


def test_a_refused_key_is_reported_and_a_missing_one_is_not(monkeypatch):
    for name in ("GEMINI_API_KEY", "OPENROUTER_API_KEY", "LANGFUSE_PUBLIC_KEY",
                 "LANGFUSE_SECRET_KEY", "ALERT_WEBHOOK_URL"):  # fmt: skip
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GROQ_API_KEY", "old-key")
    asked = []

    def get(url, **options):
        asked.append((url, options.get("headers")))
        return httpx.Response(401)

    monkeypatch.setattr(httpx, "get", get)
    [(name, (ok, text))] = checks.check_models().items()
    assert name == "groq" and not ok and "refused" in text and "old-key" not in text
    assert asked == [("https://api.groq.com/openai/v1/models", {"Authorization": "Bearer old-key"})]
    assert all(ok for ok, _ in checks.check_recording().values()) and checks.check_alerts()[0]
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "pk")
    assert not checks.check_recording()["Langfuse"][0]  # half a pair records nothing
    monkeypatch.delenv("LANGFUSE_PUBLIC_KEY")
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "hooks.slack.com/x")
    assert not checks.check_alerts()[0]
