"""An incident report as Markdown, to save or to send to somebody.

It holds masked text only. The real machine names and block ids are left out on purpose:
they are shown on the screen, and a saved file travels further than a screen does.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from emberwatch.mcp_server import log_checks
from emberwatch.sources import LogSource

if TYPE_CHECKING:
    from emberwatch.agent.investigate import Investigation


def incident_report(source: LogSource, result: Investigation) -> str:
    i = log_checks.get_incident(source, result.incident)
    r = result.report
    when = f"{i['start']} to {i['end']}" if i["start"] else f"lines {i['lines'][0]}-{i['lines'][1]}"
    layers = ", ".join(f"{name} {n:,}" for name, n in i["errors_by_layer"].items()) or "none"
    out = [
        f"# Incident in {source.name}, {i['severity']} severity",
        "",
        f"- When: {when}",
        f"- Size: {i['n_errors']:,} error lines among {i['n_lines']:,} lines",
        f"- Error lines by layer: {layers}",
        f"- Flagged because: {'; '.join(i['reasons'])}",
        "",
        "## What happened",
        "",
        r.summary,
        "",
        f"## Likely cause ({r.confidence} confidence)",
        "",
        r.likely_cause,
        "",
        "## Next steps",
        "",
        *(f"{n}. {step}" for n, step in enumerate(r.next_steps, start=1)),
        "",
        "## Error patterns",
        "",
        "| lines | level | layer | why flagged | pattern |",
        "| ---: | --- | --- | --- | --- |",
        *(_row(p) for p in i["error_patterns"]),
        "",
        "## Evidence",
        "",
        "The checks the answer is based on. Values such as addresses and ids are masked.",
        "",
    ]
    for e in result.evidence:
        if e.id in r.evidence:
            args = ", ".join(f"{k}={v}" for k, v in e.args.items())
            out += [f"**{e.id} {e.check}** ({args})", "", *_code(e.text), ""]
    by = result.model or "rules, because no model gave a valid answer"
    out.append(f"Written by {by}. A model can be wrong: check the evidence before acting on it.")
    return "\n".join(out) + "\n"


def _row(p: dict[str, Any]) -> str:
    why = " and ".join([w for w in ("new", "spike") if p[w]]) or "-"
    text = " ".join(p["template"][:300].split()).replace("|", "\\|").replace("`", "'")
    return f"| {p['n_errors']:,} | {p['level'] or '-'} | {p['layer']} | {why} | `{text}` |"


def _code(text: str) -> list[str]:
    """An indented block, which no log line can close, unlike a fence."""
    return [f"    {line}" for line in text.splitlines()]
