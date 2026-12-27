"""How the agent asks a model: through the router, so a configured cloud model answers first
and the local Ollama model is the backup."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from emberwatch.config import Settings
from emberwatch.llm.providers import Options, load_providers
from emberwatch.llm.router import NoModelAvailable, Routed, Router

SYSTEM = "You answer with one JSON object and nothing else."

# prompt, JSON schema of the answer, and whether this is a second try -> the answer.
# Raises ModelUnavailable, or ValueError when a model replied without a JSON object.
GenerateFn = Callable[[str, dict[str, Any], bool], Routed]


class ModelUnavailable(RuntimeError):
    """No model could be reached, or none answered within the time limit. Retrying the same
    call would most likely fail again, so the agent goes to its rule-based answer."""


def router_generator(settings: Settings, router: Router | None = None) -> GenerateFn:
    """A second try gets a little temperature, so the model does not repeat the rejected
    answer word for word, and optionally qwen3's reasoning step."""
    router = router or Router(load_providers())

    def generate(prompt: str, schema: dict[str, Any], retry: bool) -> Routed:
        options = Options(
            schema=schema,
            temperature=settings.llm_retry_temperature if retry else 0.0,
            think=settings.llm_retry_think if retry else False,
        )
        try:
            return router.run("fix", SYSTEM, prompt, lambda data: data, options=options)
        except NoModelAvailable as exc:
            if exc.rejected:
                raise ValueError(str(exc)) from exc
            raise ModelUnavailable(str(exc)) from exc

    return generate
