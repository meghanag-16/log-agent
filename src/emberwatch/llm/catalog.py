"""Free-tier cloud models tried by default, with their published limits.

Order matters: within a provider, models are tried top to bottom for "fix"
questions (strongest first). For "triage" the "lite" models (strong=False) are tried first,
so the small daily quotas of the strong models stay free for them.

Sources (checked Dec 19 2026):
- Groq: console.groq.com/docs/rate-limits (free plan table). Limits are per model.
- Gemini: model ids from ai.google.dev/gemini-api/docs/models and
  ai.google.dev/gemma/docs/core/gemma_on_gemini_api; limits as shown in the AI Studio
  rate-limit page of the project owner's account (free tier). Limits are per model and
  the day resets at midnight Pacific time. Gemma models are listed for the native
  Gemini API; their use through the OpenAI-compatible endpoint is not confirmed by
  Google's docs, so they come last (a failure there just moves to the next model).
- OpenRouter: openrouter.ai/collections/free-models. Free models change often. The
  limit (20 requests a minute, 50 a day without bought credits) is per account, so all
  OpenRouter models share one budget.

Change the list without editing code: GROQ_MODELS, GEMINI_MODELS, OPENROUTER_MODELS
(comma separated, tried in that order). An entry may carry its own limits as
"model=rpm/rpd/tpm/tpd" (use - for no limit), e.g. "gemini-3.8-flash=5/20/250000/-".
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ModelSpec:
    model: str
    rpm: int | None
    rpd: int | None
    tpm: int | None
    tpd: int | None
    strong: bool = True  # False = lite model, preferred for triage


GROQ = [
    ModelSpec("openai/gpt-oss-120b", 10, 100, 8_000, 200_000),
    ModelSpec("qwen/qwen3.8-27b", 10, 100, 8_000, 200_000),
    ModelSpec("openai/gpt-oss-20b", 10, 100, 8_000, 200_000, strong=False),
]

GEMINI = [
    ModelSpec("gemini-3.8-flash", 5, 20, 250_000, None),
    ModelSpec("gemini-3.6-flash", 5, 20, 250_000, None),
    ModelSpec("gemini-3-flash-preview", 5, 20, 250_000, None),
    ModelSpec("gemini-3.5-flash-lite", 15, 500, 250_000, None, strong=False),
    ModelSpec("gemini-3.1-flash-lite", 15, 500, 250_000, None, strong=False),
    ModelSpec("gemini-2.5-flash-lite", 10, 20, 250_000, None, strong=False),
    ModelSpec("gemma-4-31b-it", 30, 14_400, 16_000, None, strong=False),
    ModelSpec("gemma-4-26b-a4b-it", 30, 14_400, 16_000, None, strong=False),
]

OPENROUTER = [
    ModelSpec("z-ai/glm-5.3:free", None, None, None, None),
    ModelSpec("nvidia/nemotron-3-ultra-550b-a55b:free", None, None, None, None),
    ModelSpec("recursive/flint-v1.1:free", None, None, None, None),
    ModelSpec("nvidia/nemotron-3.5-lightning:free", None, None, None, None, strong=False),
]
# Account-wide OpenRouter limit for free models without bought credits.
OPENROUTER_SHARED = (20, 50)

CATALOG = {"groq": GROQ, "gemini": GEMINI, "openrouter": OPENROUTER}


def _num(text: str) -> int | None:
    text = text.strip()
    return None if text in ("", "-", "none") else int(text)


# Limits for a model that is not in the catalog and has no limits of its own.
FALLBACK = {
    "groq": (10, 100, 8_000, 200_000),
    "gemini": (5, 20, None, None),
    "openrouter": (None, None, None, None),
}


def parse_models(value: str, known: list[ModelSpec], fallback=(None,) * 4) -> list[ModelSpec]:
    """A GROQ_MODELS-style list; known models keep their catalog limits, unknown ones
    get the provider's cautious fallback."""
    by_id = {m.model: m for m in known}
    out: list[ModelSpec] = []
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        model, _, lim = item.partition("=")
        model = model.strip()
        base = by_id.get(model) or ModelSpec(model, *fallback)
        if lim:
            parts = (lim.split("/") + ["-"] * 4)[:4]
            base = ModelSpec(model, *(_num(x) for x in parts), strong=base.strong)
        out.append(base)
    return out
