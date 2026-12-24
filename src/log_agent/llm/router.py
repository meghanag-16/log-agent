"""Pick a model for each task and keep within every provider's free limits.

Tasks:
- "fix": why something failed and what to do. Needs the strongest model, so cloud
  providers go first (in LLM_FIX_ORDER, default groq, gemini, openrouter), the local
  model last.
- "triage": short, simple questions. A small local model is good enough, so it goes
  first; cloud models are used only when the local one is not reachable, and never
  with the share of the daily quota kept back for "fix".

Each cloud provider brings several models (catalog.py); a provider name in the order
stands for all its models. A model is skipped when its budget says no (per minute, per
day, tokens, cooldown after a 429) or the prompt is larger than its per-minute token
limit. A failure moves to the next model; nothing is retried on the same one in a loop.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from log_agent.llm.budget import Budget
from log_agent.llm.providers import Provider, ProviderError, estimate_tokens, parse_json


class NoModelAvailable(RuntimeError):
    pass


@dataclass
class Routed:
    data: dict[str, Any]
    provider: str
    model: str
    tokens: int
    tried: list[str] = field(default_factory=list)  # "provider: why skipped or failed"


def _expand(name: str, task: str, providers: dict[str, Provider]) -> list[str]:
    """A provider name ("gemini") becomes its models in catalog order; for triage the
    lite models go first. A full "provider:model" name stays as it is."""
    if name in providers:
        return [name]
    models = [n for n, p in providers.items() if p.group == name]
    if task != "fix":
        models.sort(key=lambda n: providers[n].strong)  # stable: lite first
    return models


def _order(task: str, providers: dict[str, Provider]) -> list[str]:
    cloud_default = "groq,gemini,openrouter"
    if task == "fix":
        names = os.getenv("LLM_FIX_ORDER", f"{cloud_default},ollama").split(",")
    else:
        names = os.getenv("LLM_TRIAGE_ORDER", f"ollama,{cloud_default}").split(",")
    out: list[str] = []
    for n in names:
        for m in _expand(n.strip(), task, providers):
            if m not in out:
                out.append(m)
    return out


class Router:
    def __init__(self, providers: dict[str, Provider], budget: Budget | None = None) -> None:
        self.providers = providers
        self.budget = budget or Budget()

    def run(
        self,
        task: str,
        system: str,
        user: str,
        validate: Callable[[dict[str, Any]], dict[str, Any]],
        only: str | None = None,
    ) -> Routed:
        """Ask the first provider that fits; validate() checks (and may fix up) the JSON
        answer and raises ValueError when it is unusable, which moves on to the next."""
        if only:  # "gemini" = its models, or one exact "gemini:<model>"
            names = _expand(only, task, self.providers) or [only]
        else:
            names = _order(task, self.providers)
        if not names:
            raise NoModelAvailable("no model is configured (set a cloud API key or run Ollama)")
        est = estimate_tokens(system + user) + 1200
        tried: list[str] = []
        for name in names:
            p = self.providers.get(name)
            if p is None:
                tried.append(f"{name}: not configured")
                continue
            if p.cloud and p.limits.tpm is not None and est > p.limits.tpm:
                tried.append(f"{name}: skipped, prompt larger than {p.limits.tpm} tokens/min")
                continue
            if p.cloud:
                ok, why = self.budget.can_call(p.budget_key, p.limits, est, priority=task)
                if not ok:
                    tried.append(f"{name}: skipped, {why}")
                    continue
            try:
                reply = p.chat(system, user)
            except ProviderError as exc:
                if p.cloud and exc.rate_limited:
                    self.budget.cooldown(p.budget_key, p.limits, exc.retry_after or 60.0)
                tried.append(f"{name}: {exc}")
                continue
            if p.cloud:
                self.budget.record(p.budget_key, p.limits, reply.tokens)
                self.budget.from_headers(p.budget_key, p.limits, reply.headers)
            try:
                data = validate(parse_json(reply.text))
            except (ValueError, TypeError) as exc:
                tried.append(f"{name}: answer rejected ({exc})")
                continue
            return Routed(data, p.group, p.model, reply.tokens, tried)
        raise NoModelAvailable("; ".join(tried))
