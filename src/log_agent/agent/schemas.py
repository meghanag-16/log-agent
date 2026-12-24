"""Typed outputs of the agent.

Explanation is the JSON object the model must return, for an anomalous block, a
deploy-diff and a log file alike. Pydantic checks it; its JSON schema is also passed to
Ollama, which then constrains the model's output to that shape.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class Explanation(BaseModel):
    # Extra keys the model adds are dropped instead of failing the whole answer.
    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    summary: str = Field(
        min_length=1, max_length=1200, description="What happened, in one or two sentences."
    )
    likely_cause: str = Field(
        min_length=1, max_length=1200, description="The most likely cause, based on the data."
    )
    suggested_next_step: str = Field(
        min_length=1, max_length=1200, description="The first thing an engineer should check."
    )


class ExplanationError(RuntimeError):
    """The model answer was not valid JSON for the Explanation schema."""


# Where an explanation came from: the model, the explanation cache, or the rule-based
# fallback used when the model gave no valid answer in time.
Source = Literal["model", "cache", "fallback"]


@dataclass
class AgentResult:
    kind: Literal["anomaly", "diff", "file"]
    target_id: str
    explanation: Explanation
    runbook_ids: list[str]
    tools_called: list[str]
    masked_entities: int
    prompt_chars: int
    latency_ms: float
    raw_output: dict[str, Any]
    run_id: uuid.UUID | None = None
    context: dict[str, Any] = field(default_factory=dict)
    source: Source = "model"
    attempts: int = 1  # model calls made (0 for a cache hit)
    injection_flags: list[dict[str, Any]] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)  # why earlier answers were rejected
    warnings: list[str] = field(default_factory=list)  # degraded steps, e.g. no runbooks
    cache_key: str | None = None
    cacheable: bool = False  # a model answer that passed every check, with no flags
