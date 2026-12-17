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

from log_agent.masking.patterns import PATTERNS

SPACY_MODEL = "en_core_web_sm"

# Presidio logs a warning for every spaCy entity type it does not map (CARDINAL, ORDINAL,
# ...), on every call. They are expected here and would flood the agent's output.
logging.getLogger("presidio-analyzer").setLevel(logging.ERROR)

# Built-in Presidio entities to look for, in addition to the custom patterns.
BUILTIN_ENTITIES = {
    "PERSON": "<PERSON>",
    "PHONE_NUMBER": "<PHONE>",
    "CREDIT_CARD": "<CREDIT_CARD>",
}


# A dot, underscore, dollar sign, slash or digit, or a lower-case letter followed by an
# upper-case one (CamelCase): signs of a code identifier such as java.nio.channels,
# BlockInfo or DataNode$DataXceiver, never of a person's name.
_CODE_LIKE = re.compile(r"[._$/\d]|[a-z][A-Z]")


def is_false_person(entity: str, span: str) -> bool:
    """spaCy's small model tags log words as PERSON (measured on HDFS_v1 templates:
    "BlockInfo", "java.nio.channels", "Broken" in "Broken pipe"). A PERSON hit is kept
    only when it is at least two words and does not look like code, so "John Smith" is
    still masked. The trade-off: a lone first name is not masked by this rule (the
    regex patterns for emails, IPs, UUIDs and block IDs are not affected)."""
    if entity != "PERSON":
        return False
    return bool(_CODE_LIKE.search(span)) or len(span.split()) < 2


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
        # the public suffix list from the internet on first use. That breaks the
        # "nothing leaves the machine" rule, so the shared EMAIL_ADDRESS pattern replaces it.
        self._analyzer.registry.remove_recognizer("EmailRecognizer")
        for p in PATTERNS:
            self._analyzer.registry.add_recognizer(
                PatternRecognizer(
                    supported_entity=p.entity,
                    name=f"log_agent_{p.entity.lower()}",
                    patterns=[Pattern(name=p.entity.lower(), regex=p.regex, score=0.9)],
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
        results = [r for r in results if not is_false_person(r.entity_type, text[r.start : r.end])]
        out = self._anonymizer.anonymize(
            text=text, analyzer_results=results, operators=self._operators
        )
        return out.text, len(out.items)


@lru_cache(maxsize=1)
def get_masker() -> PresidioMasker:
    return PresidioMasker()


def mask_for_model(text: str) -> str:
    """Mask a piece of text right before it goes into a model prompt."""
    return get_masker().mask(text)


def mask_for_model_with_count(text: str) -> tuple[str, int]:
    """Like mask_for_model, and also return how many values were replaced."""
    return get_masker().mask_with_count(text)
