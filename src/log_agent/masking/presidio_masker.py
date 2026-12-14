"""Presidio masking for text that is about to be sent to a model.

It adds the shared regex patterns as custom recognizers on top of Presidio's built-in
ones, so it hides everything the ingest masker hides plus values only NLP can find,
such as person names. It loads a spaCy model, so it is created once and reused.
"""

from __future__ import annotations

from functools import lru_cache

from presidio_analyzer import AnalyzerEngine, Pattern, PatternRecognizer
from presidio_analyzer.nlp_engine import NlpEngineProvider
from presidio_anonymizer import AnonymizerEngine
from presidio_anonymizer.entities import OperatorConfig

from log_agent.masking.patterns import PATTERNS

SPACY_MODEL = "en_core_web_sm"

# Built-in Presidio entities to look for, in addition to the custom patterns.
BUILTIN_ENTITIES = {
    "PERSON": "<PERSON>",
    "PHONE_NUMBER": "<PHONE>",
    "CREDIT_CARD": "<CREDIT_CARD>",
}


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
        results = self._analyzer.analyze(
            text=text,
            language="en",
            entities=list(self._placeholders),
            score_threshold=self._threshold,
        )
        return self._anonymizer.anonymize(
            text=text, analyzer_results=results, operators=self._operators
        ).text


@lru_cache(maxsize=1)
def get_masker() -> PresidioMasker:
    return PresidioMasker()


def mask_for_model(text: str) -> str:
    """Mask a piece of text right before it goes into a model prompt."""
    return get_masker().mask(text)
