"""Rule-based answer used when the model gives no valid answer (after the retries) or
cannot be reached in time.

It is built only from the facts the agent already collected (masked) and the runbook
sections it retrieved, so it never invents a cause: it states what the data shows,
names the closest runbook and copies that runbook's first next step. Every fallback is
stored with source = 'fallback' so it is never mistaken for a model answer.
"""

from __future__ import annotations

from typing import Any

from emberwatch.agent.schemas import Explanation

NO_CAUSE = "Not inferred: no model gave a valid answer, so no cause is claimed."


def _short(text: str, limit: int = 160) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 3] + "..."


def runbook_steps(hits: list[dict[str, Any]], limit: int = 3) -> list[str]:
    """The first bullets or sentences of the best-ranked "Next steps" section, if one was
    retrieved."""
    for h in hits:
        if "next" in h["section"].lower():
            lines = [raw.strip().lstrip("-*0123456789. ").strip() for raw in h["text"].splitlines()]
            found = [f"{_short(ln, 300)} (runbook {h['runbook_id']})" for ln in lines if ln]
            if found:
                return found[:limit]
    return []


def _step(hits: list[dict[str, Any]], default: str) -> str:
    if steps := runbook_steps(hits, 1):
        return steps[0]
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


def build(kind: str, context: dict[str, Any], hits: list[dict[str, Any]]) -> Explanation:
    if kind == "anomaly":
        return for_anomaly(context, hits)
    return for_diff(context, hits)
