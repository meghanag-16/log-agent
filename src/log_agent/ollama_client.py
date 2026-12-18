"""Minimal Ollama HTTP client (standard library only).

Only the two calls the project needs: embeddings and one-shot generation.
"""

from __future__ import annotations

import json
import urllib.request
from typing import Any


def _post(host: str, path: str, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
    req = urllib.request.Request(
        f"{host}{path}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def embed(host: str, model: str, texts: list[str], timeout: float = 120.0) -> list[list[float]]:
    """Return one embedding vector per input text."""
    data = _post(host, "/api/embed", {"model": model, "input": texts}, timeout)
    return data["embeddings"]


def generate_json(
    host: str,
    model: str,
    prompt: str,
    timeout: float = 300.0,
    schema: dict[str, Any] | None = None,
    temperature: float = 0.0,
    num_ctx: int | None = None,
    think: bool = False,
) -> dict[str, Any]:
    """Ask the model for a JSON object and return it parsed.

    With a JSON schema, Ollama constrains the output to that schema (structured outputs);
    without one it only forces valid JSON. think=False turns off the reasoning trace on
    models that have one (such as qwen3); with think=True the trace is returned in a
    separate field and the response still holds only the JSON. num_ctx sets the model's
    context window explicitly: a prompt longer than the window is cut by Ollama without
    an error, so it is not left to the server's default.
    """
    options: dict[str, Any] = {"temperature": temperature}
    if num_ctx:
        options["num_ctx"] = num_ctx
    payload = {
        "model": model,
        "prompt": prompt,
        "format": schema if schema is not None else "json",
        "stream": False,
        "think": think,
        "options": options,
    }
    data = _post(host, "/api/generate", payload, timeout)
    return json.loads(data["response"])
