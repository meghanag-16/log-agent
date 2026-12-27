"""Embeddings from the local Ollama model, for the runbook search in PostgreSQL."""

from __future__ import annotations

import httpx


def embed(host: str, model: str, texts: list[str], timeout: float = 120.0) -> list[list[float]]:
    """One vector per text. Raises ConnectionError when Ollama gives no usable answer."""
    try:
        r = httpx.post(f"{host}/api/embed", json={"model": model, "input": texts}, timeout=timeout)
        r.raise_for_status()
        return r.json()["embeddings"]
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        raise ConnectionError(f"no embeddings from {host}: {type(exc).__name__}: {exc}") from exc
