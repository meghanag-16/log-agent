"""What the checks of an investigation returned, made safe and short enough for a prompt.

Every piece of log text is masked (name-shaped values by their place in the pattern, then
Presidio), checked for injected instructions, and written as plain lines with an id (E1, E2,
...) that the answer has to cite.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from emberwatch.guardrails.injection import Flag, neutralize, scan, withheld_note
from emberwatch.masking.name_slots import mask_name_slots, template_words

MaskFn = Callable[[str], tuple[str, int]]

MAX_CHARS = 2000  # per check; eight of them and the rules fit Groq's 8,000 tokens a minute
# Written by programs, so by anyone who can make one log something.
LOG_TEXT = {"text", "template", "thrown_at", "unconfirmed_cause_suggested_before"}
TYPED = {"fixed_by", "searched"}  # typed by the user: masked, but not taken for an attack


@dataclass
class Evidence:
    id: str
    check: str
    args: dict[str, Any]
    why: str
    chosen_by: str  # "start", "model" or "fixed order"
    ok: bool
    text: str  # as the model sees it, or what went wrong
    result: dict[str, Any] = field(default_factory=dict)  # masked, flagged text withheld

    def as_dict(self) -> dict[str, Any]:
        return {k: v for k, v in self.__dict__.items() if k != "result"}

    def for_prompt(self) -> str:
        args = ", ".join(f"{k}={neutralize(str(v))[:120]}" for k, v in self.args.items())
        head = f"{self.id} {self.check}({args})"
        if self.check == "search_runbooks" and self.ok:
            return f"{head}\n{self.text}"  # its sections come in their own <runbook> tags
        return f'<evidence id="{self.id}" check="{self.check}({args})">\n{self.text}\n</evidence>'


class Cleaner:
    """Masks and guards the results of one investigation, and counts what it did."""

    def __init__(self, mask: MaskFn) -> None:
        self._mask = mask
        self._done: dict[str, str] = {}
        self._words: set[str] = set()
        self.masked = 0
        self.flags: list[Flag] = []

    def clean(self, result: dict[str, Any], where: str) -> dict[str, Any]:
        self._words |= template_words(list(_templates(result)))
        return self._walk(result, where)

    def _walk(self, value: Any, where: str) -> Any:
        if isinstance(value, list):
            return [self._walk(v, where) for v in value]
        if not isinstance(value, dict):
            return neutralize(value) if isinstance(value, str) else value
        out = {}
        for key, v in value.items():
            if key in LOG_TEXT and isinstance(v, str):
                if key == "text" and isinstance(value.get("template"), str):
                    v, n = mask_name_slots(v, value["template"], self._words)
                    self.masked += n
                out[key] = self.log_text(v, where)
            elif key in TYPED and isinstance(v, str):
                out[key] = self.mask(v)
            else:
                out[key] = self._walk(v, where)
        return out

    def mask(self, text: str) -> str:
        masked, n = self._mask(text)
        self.masked += n
        return neutralize(masked)

    def log_text(self, text: str, where: str) -> str:
        """Text a program wrote: masked, and withheld when it reads like instructions."""
        if text not in self._done:
            masked, n = self._mask(text)
            self.masked += n
            rules = scan(masked)
            if rules:
                self.flags.append(Flag(where, rules, masked))
            self._done[text] = withheld_note(rules) if rules else neutralize(masked)
        return self._done[text]


def _templates(value: Any):
    if isinstance(value, list):
        for v in value:
            yield from _templates(v)
    elif isinstance(value, dict):
        if isinstance(value.get("template"), str):
            yield value["template"]
        for v in value.values():
            yield from _templates(v)


def render(check: str, result: dict[str, Any]) -> str:
    """A cleaned result as text, cut to MAX_CHARS at the end of a line. Of the lines before an
    incident the oldest are left out, as the last ones tell the most."""
    if check == "search_runbooks":
        return "\n".join(
            f'<runbook id="{h["runbook_id"]}" section="{h["section"]}">\n{h["title"]}\n'
            f"{h['text']}\n</runbook>"
            for h in result["hits"]
        )
    lines: list[str] = []
    for key, value in result.items():
        if key == "lines" and _is_log_lines(value):
            lines += ["log lines:"] + [_log_line(ln) for ln in value] if value else ["no lines"]
        elif key == "first_error":
            lines.append(f"first error line: {_log_line(value)}")
        elif isinstance(value, list) and value and isinstance(value[0], dict):
            lines += [f"{key}:"] + [f"- {_pairs(v)}" for v in value]
        elif isinstance(value, dict):
            lines.append(f"{key}: {_pairs(value) or 'none'}")
        elif value is not None:
            lines.append(f"{key}: {value if value != [] else 'none'}")
    if check == "lines_before":
        lines = [_cut(line, 200) for line in lines]
        head = lines.index("log lines:") + 1 if "log lines:" in lines else 0
        kept = _fitting(lines[:head] + lines[: head - 1 : -1]) if head else len(lines)
        if kept < len(lines):
            left_out = len(lines) - kept
            lines[head : head + left_out] = [f"({left_out} earlier lines left out)"]
        return "\n".join(lines)
    lines = [_cut(line, 400) for line in lines]
    kept = _fitting(lines)
    if kept < len(lines):
        lines[kept:] = [f"({len(lines) - kept} more lines left out)"]
    return "\n".join(lines)


def _cut(line: str, length: int) -> str:
    return line if len(line) <= length else line[: length - 3] + "..."


def _fitting(lines: list[str]) -> int:
    """How many of the lines fit into MAX_CHARS."""
    size = 0
    for i, line in enumerate(lines):
        size += len(line) + 1
        if size > MAX_CHARS:
            return i
    return len(lines)


def _is_log_lines(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(v, dict) for v in value)


def _pairs(value: dict[str, Any]) -> str:
    return ", ".join(f"{k}={v}" for k, v in value.items() if v is not None)


def _log_line(ln: dict[str, Any]) -> str:
    head = " ".join(str(ln[k]) for k in ("ts", "level", "component") if ln.get(k))
    share = ""
    if "share" in ln:
        share = f", {'about %.0f%%' % (100 * ln['share']) if ln['share'] >= 0.01 else 'under 1%'}"
        share += " of its lines"
    if ln.get("times", 1) > 1:
        share = f", the last of {ln['times']} like it"
    return f"line {ln['line_no']}: {head}: {ln['text']} (pattern {ln['pattern_id']}{share})"
