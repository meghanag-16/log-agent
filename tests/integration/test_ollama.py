"""Ollama integration tests: need the Ollama container with both models pulled (CI pulls them)."""

import pytest

from emberwatch.agent.investigate import Investigator
from emberwatch.checks import check_ollama
from emberwatch.llm.embeddings import embed
from emberwatch.sources import FileSource, SourceCache

pytestmark = [pytest.mark.integration, pytest.mark.ollama]


def test_models_pulled(settings):
    ok, msg = check_ollama(settings)
    assert ok, msg


def test_embedding_has_fixed_dimension(settings):
    vecs = embed(settings.ollama_host, settings.embed_model, ["a", "b c d"], timeout=60)
    assert len(vecs) == 2
    assert len(vecs[0]) == len(vecs[1]) > 0


def test_local_model_writes_a_report_that_passes_the_checks(
    settings, fixtures_dir, tmp_path, monkeypatch
):
    monkeypatch.setenv("EMBERWATCH_HOME", str(tmp_path))
    for key in ("GROQ_API_KEY", "GEMINI_API_KEY", "OPENROUTER_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    logs = SourceCache(settings, lambda path: path)
    logs.add(FileSource(fixtures_dir / "hdfs_sample.log"))
    result = Investigator(settings, logs=logs).investigate("hdfs_sample.log")
    assert result.source == "model", result.problems
    assert result.model.startswith("ollama:") and result.report.evidence
