"""Mask name-shaped values in the variable slots of a log line.

spaCy's small model misses many lone first names ("requested by Priya"), and a name
filter loose enough to catch them would also mask log words. Log lines have a structure
that free text lacks: each line is its Drain3 template with values filled into the <*>
slots. The fixed words of a template were written by the developers of the service, so
a person's name can only reach a line through a slot. This module masks a slot value
when it is shaped like a name: one capitalised word of letters only, such as "Priya".

Only the slots are checked, so template words such as "Receiving" or "Broken" are never
touched. Log words that Drain3 turned into slots are excluded too: any word that is a
fixed word of a template, and KNOWN_LOG_WORDS, found with `emberwatch guard names`, which
counts the slot values this rule would mask on the full log.
"""

from __future__ import annotations

import re

NAME_PLACEHOLDER = "<PERSON>"
SLOT = "<*>"
NAME_SHAPE = re.compile(r"[A-Z][a-z]{1,19}")
# The same shape as a PostgreSQL regular expression, for the measuring query.
NAME_SHAPE_SQL = "^[A-Z][a-z]{1,19}$"

# Capitalised log words found in template slots on HDFS_v1 by `emberwatch guard names`
# (exception messages such as "... Interrupted." and "Broken pipe" that Drain3 turned
# into slots: 11 and 5 lines of 11,175,629). They are words, not names.
KNOWN_LOG_WORDS = frozenset({"Interrupted", "Broken"})
_WORD = re.compile(r"[A-Za-z]+")


def template_words(templates: list[str]) -> set[str]:
    """The fixed words of the templates, without punctuation ("Interrupted." gives
    "Interrupted"). A slot value equal to one of them is a log word, not a name."""
    return {w for t in templates for w in _WORD.findall(t)}


def mask_name_slots(
    text: str, template: str, known_words: set[str] | frozenset[str] = frozenset()
) -> tuple[str, int]:
    """The line with name-shaped slot values replaced, and how many were replaced.
    Words in known_words or KNOWN_LOG_WORDS are left alone.

    Tokens are matched by position, the rule the parser uses: masking never changes the
    number of whitespace-separated tokens. A line whose token count differs from its
    template is returned unchanged.
    """
    tokens = text.split()
    slots = template.split()
    if len(tokens) != len(slots) or SLOT not in slots:
        return text, 0
    n = 0
    for i, (tok, slot) in enumerate(zip(tokens, slots, strict=True)):
        if (
            slot == SLOT
            and NAME_SHAPE.fullmatch(tok)
            and tok not in KNOWN_LOG_WORDS
            and tok not in known_words
        ):
            tokens[i] = NAME_PLACEHOLDER
            n += 1
    if not n:
        return text, 0
    return " ".join(tokens), n
