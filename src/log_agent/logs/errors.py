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
"""

from __future__ import annotations

import re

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

_THROWN = re.compile(THROWN_PATTERN)
_FAILURE = re.compile(FAILURE_PATTERN)
_HARMLESS = re.compile(HARMLESS_PATTERN)


def is_error(level: str | None, text: str) -> bool:
    """level is a normalised level (see formats.LEVELS) or None."""
    if level in ERROR_LEVELS:
        return True
    if _THROWN.search(text):
        return True
    if level in INFO_LEVELS or not _FAILURE.search(text):
        return False
    return bool(_FAILURE.search(_HARMLESS.sub(" ", text)))
