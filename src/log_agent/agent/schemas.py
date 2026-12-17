"""Typed outputs of the agent.

Explanation is the JSON object the model must return, for an anomalous block and for a
deploy-diff alike. Pydantic checks it; its JSON schema is also passed to Ollama, which
then constrains the model's output to that shape.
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


@dataclass
class AgentResult:
    kind: Literal["anomaly", "diff"]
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
