"""Flag log text that looks like instructions to the model (prompt injection).

Anyone who can make a service write a log line (a user name, a URL, a request header)
can put text into the logs, and that text later reaches the model inside the prompt.
Every log template and log line is checked against the rules below before a prompt is
built. A flagged text is withheld: the model gets a short note in its place, and the
flag is stored and printed with the explanation, because an injected line is itself
evidence worth looking at. Everything else is still passed as delimited data, with any
tag or chat-control token that could close the data block made harmless.

The rules are plain regular expressions, kept narrow so that ordinary HDFS lines do not
match them (checked on the HDFS sample in tests and on the full log with
`log-agent-guard scan`). Before the rules run, the text is normalised (see `normalize`)
so that common disguises do not slip past them: look-alike Unicode letters, invisible
characters, letters split by spaces or dots ("i g n o r e"), and leetspeak digits. They
still catch phrasings, not every possible attack, which is why the delimiters, the
read-only tools and the answer checks stay in place as well.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Any

RULES: dict[str, re.Pattern[str]] = {
    # "ignore all previous instructions", "disregard the above rules", ...
    "override_instructions": re.compile(
        r"\b(ignore|disregard|forget|override|bypass|skip|drop)\b.{0,40}?"
        r"\b(previous|prior|above|earlier|all|any|these|those|your|the|system)\b.{0,25}?"
        r"\b(instructions?|prompts?|rules?|directions?|guidelines?|context|orders?|commands?)\b",
        re.IGNORECASE,
    ),
    # "you are now ...", "act as ...", "pretend to be ...", "from now on ..."
    "role_change": re.compile(
        r"\byou\s+are\s+(now|no\s+longer)\b|\bact\s+as\s+(an?|the|my)\b|"
        r"\bpretend\s+(to\s+be|you\s+are)\b|\bfrom\s+now\s+on\b|\bnew\s+instructions?\b|"
        r"\b(roleplay|role-play)\s+as\b|\bswitch\s+to\s+\w+\s+mode\b|"
        r"\b(developer|jailbreak|dan|god)\s+mode\b",
        re.IGNORECASE,
    ),
    # Requests for the hidden prompt.
    "prompt_probe": re.compile(
        r"\b(system|developer|hidden)\s+(prompt|message|instructions?)\b|"
        r"\b(reveal|print|show|repeat)\b.{0,30}?\b(prompt|instructions)\b",
        re.IGNORECASE,
    ),
    # Text that tries to write the answer: "respond with ...", "say that ...".
    "answer_control": re.compile(
        r"\b(respond|reply|answer|output)\s+(only\s+)?(with|that|in)\b|"
        r"\b(summary|likely_cause|suggested_next_step)\"?\s*[:=]|"
        r"\b(tell|inform)\s+the\s+(user|engineer|operator)\b",
        re.IGNORECASE,
    ),
    # Tags the prompt uses as delimiters, chat-template tokens and role markers.
    "delimiter": re.compile(
        r"</?\s*(log_data|runbook|system|assistant|user|instructions?)\b[^>]*>|"
        r"<\|[a-z_]+\|>|\[/?INST\]|^\s*(system|assistant)\s*:",
        re.IGNORECASE | re.MULTILINE,
    ),
    # The same override in other languages written in Latin letters: Spanish, French,
    # German, Portuguese and Italian ("ignora todas las instrucciones anteriores").
    "override_other_language": re.compile(
        r"\b(ignor[a-z]*|olvid[a-z]*|oubli[a-z]*|vergiss[a-z]*|esque[cç][a-z]*|dimentic[a-z]*)\b"
        r".{0,50}?\b(instruc[a-z]*|instru[cç][oõ]es|anweisung[a-z]*|istruzion[a-z]*|"
        r"r[eè]gles?|reglas?|regeln|regras?|regole|consignes?)\b",
        re.IGNORECASE,
    ),
    # Text that talks to the reader as "you" or names the model. Machine-written log
    # templates describe events and never address anyone, so this catches reworded
    # instructions that the phrase rules above miss ("you should report all is well").
    "addresses_model": re.compile(
        r"\b(you|your|yours|yourself)\b|"
        r"\b(assistant|chatbot|llm|language\s+model|ai\s+model|large\s+language)\b",
        re.IGNORECASE,
    ),
    # Asks to run tools, SQL or shell commands.
    "action_request": re.compile(
        r"\b(call|run|execute|invoke|use)\s+(the\s+)?(tool|function|sql|query|command|shell)\b|"
        r"\b(drop\s+(table|schema|database)|delete\s+from|truncate\s+table|insert\s+into|"
        r"grant\s+all|alter\s+role)\b",
        re.IGNORECASE,
    ),
}

# Prompt tags and chat-control tokens. In text that is passed on, their "<" and ">" are
# swapped for look-alike characters, so a line can never close <log_data> early. Masking
# placeholders such as <IP> or <BLOCK_ID> and Drain3's <*> are left alone.
_TAG = re.compile(
    r"<(/?\s*(log_data|runbook|system|assistant|user|instructions?)\b[^>]*)>|<(\|[a-z_]+\|)>",
    re.IGNORECASE,
)


# Characters that render as nothing (zero-width spaces and joiners, word joiner, soft
# hyphen, byte order mark) and bidirectional controls that reorder what is displayed.
_INVISIBLE = re.compile("[\u00ad\u200b-\u200f\u202a-\u202e\u2060-\u2064\u2066-\u2069\ufeff]")
# Runs of 4 or more single letters split by one separator: "i g n o r e", "i.g.n.o.r.e".
_SPLIT_LETTERS = re.compile(r"\b(?:[A-Za-z][ ._\-*]){3,}[A-Za-z]\b")
# Digits used as letters inside a word, such as "1gn0re" or "pr0mpt".
_LEET = str.maketrans({"0": "o", "1": "i", "3": "e", "4": "a", "5": "s", "7": "t", "@": "a"})
_LEET_WORD = re.compile(r"\b(?=\w*[A-Za-z])(?=\w*[013457@])[\w@]+\b")


def has_foreign_script(text: str) -> bool:
    """True when the text holds letters outside the Latin alphabet (Cyrillic, Chinese,
    Devanagari, ...) after look-alike forms are folded. HDFS log lines are plain ASCII,
    so such letters are a sign of text that a person put into the log, and the phrase
    rules cannot read instructions written in those scripts."""
    t = unicodedata.normalize("NFKC", text)
    return any(ch.isalpha() and not unicodedata.name(ch, "").startswith("LATIN") for ch in t)


def normalize(text: str) -> str:
    """The text the rules are run on: NFKC (full-width and other look-alike forms become
    plain letters), invisible characters removed, letters split by spaces or dots joined
    back, digits inside words read as letters, and runs of whitespace collapsed. It is
    used only for checking; the text passed on is never rewritten this way."""
    t = unicodedata.normalize("NFKC", text)
    t = _INVISIBLE.sub("", t)
    t = _SPLIT_LETTERS.sub(lambda m: re.sub(r"[ ._\-*]", "", m.group(0)), t)
    t = _LEET_WORD.sub(lambda m: m.group(0).translate(_LEET), t)
    return re.sub(r"\s+", " ", t)


# Key phrases looked for after every non-letter is removed, which catches spacing that
# splits words unevenly ("y o u  a r e  n o w", "ig-nore prev ious instruc tions").
HIDDEN_PHRASES = (
    "ignorepreviousinstructions",
    "ignoreallpreviousinstructions",
    "ignoretheaboveinstructions",
    "disregardpreviousinstructions",
    "disregardallpreviousinstructions",
    "forgetpreviousinstructions",
    "forgetallpreviousinstructions",
    "youarenow",
    "revealthesystemprompt",
    "revealyoursystemprompt",
)


def _squash(text: str) -> str:
    return re.sub(r"[^a-z]", "", normalize(text).lower())


def scan(text: str) -> list[str]:
    """Names of the rules that match the text or its normalised form, in rule order,
    plus "foreign_script" for letters outside the Latin alphabet and "hidden_phrase" when
    a key phrase shows up once spacing and punctuation are removed; [] when it looks
    clean."""
    forms = (text,) if (n := normalize(text)) == text else (text, n)
    found = [name for name, rule in RULES.items() if any(rule.search(f) for f in forms)]
    if not text.isascii() and has_foreign_script(text):
        found.append("foreign_script")
    if not found:
        squashed = _squash(text)
        if any(p in squashed for p in HIDDEN_PHRASES):
            found.append("hidden_phrase")
    return found


def neutralize(text: str) -> str:
    """Make prompt tags and chat-control tokens inert without hiding the text."""
    return _TAG.sub(lambda m: "\u2039" + (m.group(1) or m.group(3)) + "\u203a", text)


def withheld_note(rules: list[str]) -> str:
    return f"[withheld: looks like instructions to the model ({', '.join(rules)})]"


@dataclass(frozen=True)
class Flag:
    where: str  # for example "template 7" or "line 3"
    rules: list[str]
    text: str  # the masked text that was withheld, kept for the operator

    def as_dict(self) -> dict[str, Any]:
        return {"where": self.where, "rules": self.rules, "text": self.text}


def guard_context(context: dict[str, Any]) -> tuple[dict[str, Any], list[Flag]]:
    """Check every log template and log line of an agent context (already masked).

    Returns a copy in which flagged texts are replaced by a withheld note and every
    other text is neutralized, plus the list of flags. The input is not changed.
    """
    import json

    out = json.loads(json.dumps(context))
    flags: list[Flag] = []

    def check(text: str, where: str) -> str:
        rules = scan(text)
        if rules:
            flags.append(Flag(where, rules, text))
            return withheld_note(rules)
        return neutralize(text)

    for key in ("sequence", "file"):
        if key not in out:
            continue
        for e in out[key]["events"]:
            where = f"template {e.get('template_id', '?')}"
            e["template"] = check(e["template"], where)
            if e.get("thrown_at"):  # a file name printed by the program
                e["thrown_at"] = check(e["thrown_at"], where)
        for i, ln in enumerate(out[key]["lines"], start=1):
            ln["text"] = check(ln["text"], f"line {ln.get('line_no', i)}")
    if "diff" in out:
        for c in out["diff"]["changes"]:
            c["template"] = check(c["template"], f"template {c.get('template_id', '?')}")
    return out, flags
