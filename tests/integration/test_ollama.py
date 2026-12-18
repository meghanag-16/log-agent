"""Ollama integration tests: need the Ollama container with both models pulled (CI pulls them)."""

import pytest

from log_agent import ollama_client
from log_agent.checks import check_ollama

pytestmark = [pytest.mark.integration, pytest.mark.ollama]


def test_models_pulled(settings):
    ok, msg = check_ollama(settings)
    assert ok, msg


def test_embedding_has_fixed_dimension(settings):
    vecs = ollama_client.embed(settings.ollama_host, settings.embed_model, ["a", "b c d"])
    assert len(vecs) == 2
    assert len(vecs[0]) == len(vecs[1]) > 0


def test_llm_returns_json(settings):
    out = ollama_client.generate_json(
        settings.ollama_host,
        settings.llm_model,
        'Reply with a JSON object with one key "status" set to "ok".',
    )
    assert isinstance(out, dict)
    assert "status" in out
