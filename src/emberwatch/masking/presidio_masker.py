"""Presidio masking for text that is about to be sent to a model.

It adds the shared regex patterns as custom recognizers on top of Presidio's built-in
ones, so it hides everything the ingest masker hides plus values only NLP can find,
such as person names. It loads a spaCy model, so it is created once and reused.
"""

from __future__ import annotations

import logging
import re
from functools import lru_cache

from presidio_analyzer import AnalyzerEngine, Pattern, PatternRecognizer
from presidio_analyzer.nlp_engine import NlpEngineProvider
from presidio_anonymizer import AnonymizerEngine
from presidio_anonymizer.entities import OperatorConfig

from emberwatch.logs.masking import redact
from emberwatch.masking.patterns import PATTERNS

SPACY_MODEL = "en_core_web_sm"

# Presidio logs a warning for every spaCy entity type it does not map (CARDINAL, ORDINAL,
# ...), on every call. They are expected here and would flood the agent's output.
logging.getLogger("presidio-analyzer").setLevel(logging.ERROR)

# Built-in Presidio entities to look for, in addition to the custom patterns.
BUILTIN_ENTITIES = {
    "PERSON": "<PERSON>",
    "PHONE_NUMBER": "<PHONE>",
    "CREDIT_CARD": "<CREDIT_CARD>",
    "USER_NAME": "<USER>",
}


# A dot, underscore, dollar sign, slash or digit, or a lower-case letter followed by an
# upper-case one (CamelCase): signs of a code identifier such as java.nio.channels,
# BlockInfo or DataNode$DataXceiver, never of a person's name.
_CODE_LIKE = re.compile(r"[._$/\d]|[a-z][A-Z]")

# Words that, right before a single capitalised word, say it names a person:
# "user Alice", "owner: Bob", "requested by Carol", "login=Dave".
_NAME_CONTEXT = re.compile(
    r"\b(user|username|owner|login|name|by|contact|operator|admin|person)\s*[:=]?\s*$",
    re.IGNORECASE,
)

# key=value or key: value fields that hold an account name. The value is masked whatever
# it looks like (lower case, with digits), because the key already says what it is.
# Each look-behind has a fixed width, which Python's re requires.
USER_FIELD_KEYS = ("user", "username", "ugi", "owner", "login", "account")
USER_FIELD_REGEX = (
    "(?i)(?:"
    + "|".join(f"(?<=\\b{k}{sep})" for k in USER_FIELD_KEYS for sep in ("=", ":", ": "))
    + ")[A-Za-z][A-Za-z0-9_.-]*"
)


# Lower-case parts of real names: "Ludwig van Beethoven", "Maria de la Cruz".
_NAME_PARTS = {"van", "von", "der", "den", "de", "la", "le", "da", "di", "del", "bin", "al", "el"}


def is_false_person(entity: str, span: str, before: str = "") -> bool:
    """spaCy's small model tags log words as PERSON (measured on HDFS_v1 templates:
    "BlockInfo", "java.nio.channels", "Broken" in "Broken pipe"). A PERSON hit is
    dropped when it looks like code. A one-word hit is kept only when the text right
    before it (`before`) is a word such as "user", "owner" or "by", so "user Alice" is
    masked while "Broken pipe" is not. Names of several words such as "John Smith" are kept,
    but only after such a word when one of them starts in lower case: "Lustre mount FAILED"
    and "node card" (both BGL) say what broke, and a model that sees <PERSON> cannot know."""
    if entity != "PERSON":
        return False
    if _CODE_LIKE.search(span):
        return True
    words = span.split()
    if len(words) >= 2 and all(w[0].isupper() or w.lower() in _NAME_PARTS for w in words):
        return False
    return not _NAME_CONTEXT.search(before[-40:])


class PresidioMasker:
    def __init__(self, score_threshold: float = 0.4) -> None:
        provider = NlpEngineProvider(
            nlp_configuration={
                "nlp_engine_name": "spacy",
                "models": [{"lang_code": "en", "model_name": SPACY_MODEL}],
            }
        )
        self._analyzer = AnalyzerEngine(nlp_engine=provider.create_engine())
        # The built-in email recognizer validates domains with tldextract, which downloads
        # the public suffix list from the internet on first use (a network call during
        # masking), so the shared EMAIL_ADDRESS pattern replaces it.
        self._analyzer.registry.remove_recognizer("EmailRecognizer")
        for p in PATTERNS:
            self._analyzer.registry.add_recognizer(
                PatternRecognizer(
                    supported_entity=p.entity,
                    name=f"emberwatch_{p.entity.lower()}",
                    patterns=[Pattern(name=p.entity.lower(), regex=p.regex, score=0.9)],
                )
            )
        self._analyzer.registry.add_recognizer(
            PatternRecognizer(
                supported_entity="USER_NAME",
                name="emberwatch_user_name",
                patterns=[Pattern(name="user_field", regex=USER_FIELD_REGEX, score=0.9)],
            )
        )
        self._placeholders = {p.entity: p.placeholder for p in PATTERNS} | BUILTIN_ENTITIES
        self._operators = {
            entity: OperatorConfig("replace", {"new_value": placeholder})
            for entity, placeholder in self._placeholders.items()
        }
        self._anonymizer = AnonymizerEngine()
        self._threshold = score_threshold

    def mask(self, text: str) -> str:
        return self.mask_with_count(text)[0]

    def mask_with_count(self, text: str) -> tuple[str, int]:
        """Masked text and how many values were replaced."""
        results = self._analyzer.analyze(
            text=text,
            language="en",
            entities=list(self._placeholders),
            score_threshold=self._threshold,
        )
        results = [
            r
            for r in results
            if not is_false_person(r.entity_type, text[r.start : r.end], text[: r.start])
        ]
        out = self._anonymizer.anonymize(
            text=text, analyzer_results=results, operators=self._operators
        )
        return out.text, len(out.items)


@lru_cache(maxsize=1)
def get_masker() -> PresidioMasker:
    return PresidioMasker()


def mask_for_model(text: str) -> str:
    """Mask a piece of text right before it goes into a model prompt."""
    return mask_for_model_with_count(text)[0]


def mask_for_model_with_count(text: str) -> tuple[str, int]:
    """Like mask_for_model, and also return how many values were replaced. Log lines had their
    passwords and keys hidden when they were read; a question or a note was only typed."""
    masked, n = get_masker().mask_with_count(text)
    masked, secrets = redact(masked)
    return masked, n + secrets
