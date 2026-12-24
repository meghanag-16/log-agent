"""Rule-based answer used when the model gives no valid answer (after the retries) or
cannot be reached in time.

It is built only from the facts the agent already collected (masked) and the runbook
sections it retrieved, so it never invents a cause: it states what the data shows,
names the closest runbook and copies that runbook's first next step. Every fallback is
stored with source = 'fallback' so it is never mistaken for a model answer.
"""

from __future__ import annotations

from typing import Any

from log_agent.agent.schemas import Explanation

NO_CAUSE = "Not inferred: the local model gave no valid answer, so no cause is claimed."


def _short(text: str, limit: int = 160) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _first_step(hits: list[dict[str, Any]]) -> str | None:
    """First bullet or sentence of the best-ranked "Next steps" section, if retrieved."""
    for h in hits:
        if "next" in h["section"].lower():
            for raw in h["text"].splitlines():
                line = raw.strip().lstrip("-*0123456789. ").strip()
                if line:
                    return f"{_short(line, 300)} (runbook {h['runbook_id']})"
    return None


def _step(hits: list[dict[str, Any]], default: str) -> str:
    step = _first_step(hits)
    if step:
        return step
    if hits:
        return f"Follow the runbook '{hits[0]['title']}' ({hits[0]['runbook_id']})."
    return default


def _cause(hits: list[dict[str, Any]]) -> str:
    if hits:
        return f"{NO_CAUSE} Closest runbook: '{hits[0]['title']}' ({hits[0]['runbook_id']})."
    return NO_CAUSE


def for_anomaly(context: dict[str, Any], hits: list[dict[str, Any]]) -> Explanation:
    a, seq = context["anomaly"], context["sequence"]
    errors = sorted((e for e in seq["events"] if e.get("is_error")), key=lambda e: -e["count"])
    if errors:
        top = errors[0]
        what = (
            f"{len(errors)} error template(s) appear; the most frequent is "
            f"'{_short(top['template'])}' ({top['count']}x)."
        )
    else:
        what = "No template in it is marked as an error, so the unusual part is the mix of events."
    summary = (
        f"The block was flagged by {a['model']} (score {a['score']:.3f}, threshold "
        f"{a['threshold']:.3f}). It has {seq['n_events']} log lines; {what}"
    )
    step = _step(hits, "Read the block's log lines with get_block_sequence and compare them "
                       "with a normal block lifecycle.")  # fmt: skip
    return Explanation(summary=summary, likely_cause=_cause(hits), suggested_next_step=step)


def for_diff(context: dict[str, Any], hits: list[dict[str, Any]]) -> Explanation:
    d = context["diff"]
    changes = d["changes"]
    counts = {k: sum(c["change"] == k for c in changes) for k in ("new", "spike", "vanished")}
    summary = (
        f"Around the simulated deploy at {d['deploy_at']}, the share of error lines went "
        f"from {d['error_share_before']:.2%} to {d['error_share_after']:.2%}, with "
        f"{counts['new']} new, {counts['spike']} spiking and {counts['vanished']} vanished "
        "error message patterns."
    )
    if changes:
        big = max(changes, key=lambda c: c["n_after"] + c["n_before"])
        summary += (
            f" The largest change is '{_short(big['template'])}' "
            f"({big['n_before']:,} -> {big['n_after']:,} lines)."
        )
    step = _step(hits, "Compare the changed error patterns with the deploy's change list.")
    return Explanation(summary=summary, likely_cause=_cause(hits), suggested_next_step=step)


def for_file(context: dict[str, Any], hits: list[dict[str, Any]]) -> Explanation:
    f = context["file"]
    errors = [e for e in f["events"] if e.get("is_error")]
    summary = (
        f"{f['file']}: {f['n_events']:,} lines read, {f['n_error_lines']:,} of them in "
        f"{len(errors)} error message pattern(s)"
    )
    if errors:
        top = max(errors, key=lambda e: e["count"])
        summary += (
            f"; the most frequent is '{_short(top['template'])}' ({top['count']:,}x, first "
            f"at line {top['first_line_no']})."
        )
    else:
        summary += "."
    step = _step(hits, "Open the first error line and read the lines just before it.")
    return Explanation(summary=summary, likely_cause=_cause(hits), suggested_next_step=step)


def build(kind: str, context: dict[str, Any], hits: list[dict[str, Any]]) -> Explanation:
    if kind == "anomaly":
        return for_anomaly(context, hits)
    if kind == "file":
        return for_file(context, hits)
    return for_diff(context, hits)
