"""Checks on the model's answer that go beyond the Pydantic schema.

The schema only says that three non-empty strings came back. These checks reject an
answer that is well-formed but unsafe or useless, so it is retried like an invalid one:

- it contains something that looks like a real IP, email, UUID or block id: the prompt
  only ever holds placeholders, so such a value is invented or leaked;
- it contains prompt tags or chat-control tokens, a sign that injected text steered it;
- a field only repeats a placeholder or a filler word instead of saying something.
"""

from __future__ import annotations

import re

from log_agent.agent.schemas import Explanation
from log_agent.guardrails.injection import RULES
from log_agent.masking.patterns import PATTERNS

_VALUES = [(p.entity, re.compile(p.regex)) for p in PATTERNS]
_FILLER = re.compile(r"^\W*(n/?a|none|unknown|null|tbd|\.\.\.|-|<[A-Z_*]+>)\W*$", re.IGNORECASE)
MIN_WORDS = 3


def check_answer(answer: Explanation) -> list[str]:
    """Problems found in the answer; [] when it can be used."""
    problems: list[str] = []
    for field, text in answer.model_dump().items():
        for entity, rx in _VALUES:
            if rx.search(text):
                problems.append(f"{field} contains a value that looks like a real {entity}")
        if RULES["delimiter"].search(text):
            problems.append(f"{field} contains prompt tags or chat-control tokens")
        if _FILLER.match(text) or len(text.split()) < MIN_WORDS:
            problems.append(f"{field} is too short to be useful")
    return problems
