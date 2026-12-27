"""Model providers: a local Ollama model and three OpenAI-compatible cloud APIs.

Groq, OpenRouter and Gemini all accept the OpenAI chat-completions request, so one
client serves them; only the base URL, key, model and limits differ. Each provider
brings several free-tier models (see catalog.py), and each model is its own entry named
"provider:model" with its own limits. Keys come from the environment or
~/.emberwatch/config.env: GROQ_API_KEY, OPENROUTER_API_KEY, GEMINI_API_KEY. A provider
without a key is left out.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from typing import Any

import httpx

from emberwatch.llm.budget import Limits
from emberwatch.llm.catalog import CATALOG, FALLBACK, OPENROUTER_SHARED, parse_models

# One INFO line per request, which a program with logging set up would print.
logging.getLogger("httpx").setLevel(logging.WARNING)


class ProviderError(RuntimeError):
    def __init__(self, message: str, *, retry_after: float | None = None, rate_limited=False):
        super().__init__(message)
        self.retry_after = retry_after
        self.rate_limited = rate_limited


@dataclass
class Reply:
    text: str
    tokens: int
    headers: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Options:
    schema: dict[str, Any] | None = None  # JSON schema of the answer
    temperature: float = 0.2
    think: bool = False  # let a local reasoning model (qwen3) think first


@dataclass
class Provider:
    name: str
    kind: str  # "openai" or "ollama"
    base_url: str
    model: str
    api_key: str | None
    limits: Limits
    cloud: bool
    timeout: float = 120.0
    group: str = ""  # provider name ("gemini"); name is "gemini:<model>"
    budget_key: str = ""  # whose quota a call uses (per model, or per account)
    strong: bool = True  # False = lite model, tried first for triage

    def __post_init__(self) -> None:
        self.group = self.group or self.name
        self.budget_key = self.budget_key or self.name

    def chat(self, system: str, user: str, options: Options = Options()) -> Reply:  # noqa: B008
        """One question, answered with a JSON object."""
        if self.kind == "ollama":
            return self._ollama(system, user, options)
        return self._openai(system, user, options)

    def _openai(self, system: str, user: str, options: Options) -> Reply:
        body: dict[str, Any] = {
            "model": self.model,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
            "temperature": options.temperature,
            "max_tokens": 1200,
            # Not every free model accepts a JSON schema here, so the prompt names the keys
            # and the caller checks the answer.
            "response_format": {"type": "json_object"},
        }
        if self.group == "gemini":  # its thinking counts as part of the answer's length
            body["max_tokens"] = 8192
            if self.model.startswith("gemini-"):
                body["reasoning_effort"] = "low"
        headers = {"Authorization": f"Bearer {self.api_key}"}
        try:
            r = httpx.post(
                f"{self.base_url.rstrip('/')}/chat/completions",
                json=body,
                headers=headers,
                timeout=self.timeout,
            )
        except httpx.HTTPError as exc:
            raise ProviderError(f"{self.name}: {type(exc).__name__}: {exc}") from exc
        hdrs = dict(r.headers)
        if r.status_code == 429:
            raise ProviderError(
                f"{self.name}: rate limited", retry_after=_retry_after(hdrs), rate_limited=True
            )
        if r.status_code >= 400:
            raise ProviderError(f"{self.name}: HTTP {r.status_code}: {r.text[:300]}")
        try:
            data = r.json()
            choice = data["choices"][0]
            text = choice["message"].get("content") or ""
        except (ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
            raise ProviderError(f"{self.name}: unexpected answer {r.text[:200]}") from exc
        if not text and choice.get("finish_reason") == "length":
            raise ProviderError(f"{self.name}: thought until the length limit, without an answer")
        usage = data.get("usage") or {}
        tokens = int(usage.get("total_tokens") or estimate_tokens(system + user + text))
        return Reply(text, tokens, hdrs)

    def _ollama(self, system: str, user: str, options: Options) -> Reply:
        body: dict[str, Any] = {
            "model": self.model,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
            "stream": False,
            "think": options.think,
            # A schema makes Ollama write only answers of that shape, which a small model
            # needs. The context window is always set: Ollama cuts a longer prompt silently.
            "format": options.schema or "json",
            "options": {
                "temperature": options.temperature,
                "num_ctx": int(os.getenv("LLM_NUM_CTX", "8192")),
            },
        }
        try:
            r = httpx.post(f"{self.base_url.rstrip('/')}/api/chat", json=body, timeout=self.timeout)
        except httpx.HTTPError as exc:
            raise ProviderError(f"ollama: {type(exc).__name__}: {exc}") from exc
        if r.status_code >= 400:
            raise ProviderError(f"ollama: HTTP {r.status_code}: {r.text[:300]}")
        try:
            data = r.json()
            text = data["message"]["content"] or ""
        except (ValueError, KeyError, TypeError) as exc:
            raise ProviderError(f"ollama: unexpected answer {r.text[:200]}") from exc
        tokens = int(data.get("prompt_eval_count", 0)) + int(data.get("eval_count", 0))
        return Reply(text, tokens or estimate_tokens(system + user + text))


def _retry_after(headers: dict[str, str]) -> float | None:
    h = {k.lower(): v for k, v in headers.items()}
    value = h.get("retry-after")
    if value is None:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def estimate_tokens(text: str) -> int:
    return len(text) // 3 + 1


def _int(name: str, default: int | None) -> int | None:
    value = os.getenv(name)
    if value is None or not value.strip():
        return default
    return int(value) if value.strip().lower() not in ("none", "0") else None


def load_providers() -> dict[str, Provider]:
    """Every configured model, by "provider:model" (the local model is "ollama")."""
    out: dict[str, Provider] = {}
    timeout = float(os.getenv("LLM_TIMEOUT_SECONDS", "120"))
    urls = {
        "groq": "https://api.groq.com/openai/v1",
        "gemini": "https://generativelanguage.googleapis.com/v1beta/openai",
        "openrouter": "https://openrouter.ai/api/v1",
    }
    reserve = float(os.getenv("LLM_FIX_RESERVE", "0.2"))
    for group, url in urls.items():
        p = group.upper()
        key = os.getenv(f"{p}_API_KEY")
        if not key:
            continue
        fallback = FALLBACK[group]
        specs = list(CATALOG[group])
        if os.getenv(f"{p}_MODELS"):
            specs = parse_models(os.environ[f"{p}_MODELS"], CATALOG[group], fallback)
        if os.getenv(f"{p}_MODEL"):  # one preferred model, tried first
            first = parse_models(os.environ[f"{p}_MODEL"], CATALOG[group], fallback)
            specs = first + [m for m in specs if m.model != first[0].model]
        url = os.getenv(f"{p}_BASE_URL") or url  # a proxy or a compatible test server
        day_tz = "America/Los_Angeles" if group == "gemini" else "UTC"
        for spec in specs:
            rpm, rpd, tpm, tpd = spec.rpm, spec.rpd, spec.tpm, spec.tpd
            budget_key = f"{group}:{spec.model}"
            if group == "openrouter":  # one account-wide quota for all free models
                rpm, rpd = OPENROUTER_SHARED
                budget_key = group
            limits = Limits(
                rpm=_int(f"{p}_RPM", rpm),
                rpd=_int(f"{p}_RPD", rpd),
                tpm=_int(f"{p}_TPM", tpm),
                tpd=_int(f"{p}_TPD", tpd),
                day_tz=day_tz,
                reserve=reserve,
            )
            name = f"{group}:{spec.model}"
            out[name] = Provider(
                name, "openai", url, spec.model, key, limits, True, timeout,
                group=group, budget_key=budget_key, strong=spec.strong,
            )  # fmt: skip
    if os.getenv("OLLAMA_DISABLED", "").lower() not in ("1", "true", "yes"):
        out["ollama"] = Provider(
            "ollama", "ollama", os.getenv("OLLAMA_HOST", "http://localhost:11434"),
            os.getenv("LLM_MODEL", "qwen3:1.7b"), None, Limits(), False,
            float(os.getenv("LLM_TIMEOUT_SECONDS", "180")), strong=False,
        )  # fmt: skip
    return out


def parse_json(text: str) -> dict[str, Any]:
    """The first JSON object in a reply (models sometimes wrap it in a code fence)."""
    text = text.strip()
    if text.startswith("```"):
        text = text.strip("`")
        text = text[text.find("{") :] if "{" in text else text
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end < start:
        raise ValueError("no JSON object in the reply")
    return json.loads(text[start : end + 1])
