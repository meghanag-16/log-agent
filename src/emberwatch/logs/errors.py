"""The one rule for "is this line an error?", used by every part of the project.

- ERROR and FATAL lines are errors.
- DEBUG and INFO lines are normal, unless the text reports an exception that was thrown
  ("received exception java.io.IOException: ..."). The program itself says the line is
  informational, and words alone mislead there: "ddr error(s) detected and corrected",
  "session with negotiated timeout 10000".
- WARN lines and lines without a level are errors when the text says that something
  failed, after phrases such as "0 errors" or "error corrected" are taken out.

The three patterns are repeated in dbt/dbt_project.yml, where the same rule marks message
templates in SQL (template_levels.sql); a unit test keeps the two copies equal. They
therefore use only syntax that means the same in Python and in PostgreSQL (no \\b).

Logs in five other languages are understood too, and ERROR_WORDS=storno,defekt adds words of
your own.
"""

from __future__ import annotations

import os
import re
from functools import lru_cache

ERROR_LEVELS = ("ERROR", "FATAL")
INFO_LEVELS = ("DEBUG", "INFO")

THROWN_PATTERN = (
    r"(^|[^\w])[A-Z]\w*(Exception|Error)(?!\w)"
    r"|(^|[^\w])Exception (in|while|when|writing|reading|during|<\*>)"
    r"|[Rr]eceived exception|Traceback \(most recent call last\)"
)
FAILURE_PATTERN = (
    r"(?i)(^|[^\w/.-])(exceptions?|errors?|errno|fail(s|ed|ing|ures?)?|fatal|panic(ked)?|"
    r"traceback|segfault|segmentation fault|refused|timed out|"
    r"timeouts?(?!\s*(=|:|of)?\s*[\d<])|denied|corrupt(ed|ion)?|killed|abort(ed|ing)?|"
    r"unreachable|crash(ed)?|out of memory|oom)(?![\w/-]|\.\w)"
)
HARMLESS_PATTERN = (
    r"(?i)(^|[^\w.])(0|no|zero|without|without any) (errors?|failures?|failed|exceptions?)(?!\w)"
    r"|(errors?|failures?|failed|errno)\s*[=:]\s*(0|none|null|false)(?![\w.])"
    r"|errors?(\(s\))? (\w+ ){0,4}corrected"
)

# Any log may also be written in Spanish, French, German, Portuguese or Italian. These words are
# not in the SQL copy of the rule, because the two stored datasets are English.
OTHER_LANGUAGES = (
    r"fall(o|os|ó|ido|ida|ito|ita|iti)|errores|denegad[oa]|rechazad[oa]|"
    r"erreurs?|échecs?|échoué(e|es|s)?|refusé(e|es|s)?|"
    r"fehlers?|fehlgeschlagen|verweigert|abgelehnt|gescheitert|abgebrochen|abgestürzt|"
    r"erros?|falh(a|as|ou|aram)|negad[oa]|recusad[oa]|"
    r"error[ei]|negat[oa]|rifiutat[oa]"
)
NONE_OF_THEM = (
    r"(?i)(?<![\w.])(0|keinen?|ohne|sin|ningún|aucune?|sans|nenhum|sem|nessun|senza) "
    r"(errores|fall[oa]s?|erreurs?|échecs?|fehler|erros?|falhas?|error[ei])(?!\w)"
)

_THROWN = re.compile(THROWN_PATTERN)
_FAILURE = re.compile(FAILURE_PATTERN)
_HARMLESS = re.compile(HARMLESS_PATTERN)
_NONE_OF_THEM = re.compile(NONE_OF_THEM)


@lru_cache(maxsize=8)
def _more_words(own: str) -> re.Pattern[str]:
    words = [re.escape(w.strip()) for w in own.split(",") if w.strip()]
    return re.compile(rf"(?i)(?<![\w/.-])({'|'.join([OTHER_LANGUAGES, *words])})(?![\w/-]|\.\w)")


def _failed(text: str) -> bool:
    if _FAILURE.search(text) and _FAILURE.search(_HARMLESS.sub(" ", text)):
        return True
    more = _more_words(os.getenv("ERROR_WORDS", ""))
    return bool(more.search(text) and more.search(_NONE_OF_THEM.sub(" ", text)))


def is_error(level: str | None, text: str) -> bool:
    """level is a normalised level (see formats.LEVELS) or None."""
    if level in ERROR_LEVELS:
        return True
    if _THROWN.search(text):
        return True
    return level not in INFO_LEVELS and _failed(text)
