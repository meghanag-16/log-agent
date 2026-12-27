"""The read-only checks an investigation is made of. Each one asks a LogSource (a file or a
stored dataset) one question and returns plain JSON with masked text.

A check that needs a place in the log takes an incident number or, for a release or any other
moment, a time. Models often give both, usually the start of the incident as the time.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any

from emberwatch.detection.incidents import Incident
from emberwatch.logs.timestamps import NO_YEAR
from emberwatch.mcp_server.tools import NotFound, diff_to_dict
from emberwatch.memory import IncidentMemory
from emberwatch.pipeline.windows import Window
from emberwatch.sources import LogSource

MAX_LINES = 50
LOOK_BACK = 300  # lines before an incident that are looked through
BUSIEST_WINDOWS = 8
ERROR_TEMPLATES_SHOWN = 12


def _iso(value: datetime | None) -> str | None:
    return value.isoformat(sep=" ", timespec="seconds") if value else None


def _limit(limit: int) -> int:
    if not 1 <= limit <= MAX_LINES:
        raise ValueError(f"limit must be between 1 and {MAX_LINES}")
    return limit


def _place(source: LogSource, incident: int | None, at: str | None) -> tuple[Incident | None, Any]:
    """The incident and its start, or None and the given time. With both, a time other than
    the start of the incident is the more exact place, so it counts."""
    if incident is None and at is None:
        raise ValueError("give an incident number or a time")
    found = source.incident(incident) if incident is not None else None
    if at is None or (found and not source.timed):
        return found, found.start
    if not source.timed:
        raise ValueError("this log has no times; give an incident number")
    time = datetime.fromisoformat(at.strip())
    if time.tzinfo:  # logs that name a zone are read as UTC
        time = time.astimezone(UTC).replace(tzinfo=None)
    first = source.windows[0].start
    if first.year == NO_YEAR != time.year:  # a log that writes no year
        time = time.replace(year=NO_YEAR)
        if time < first and source.windows[-1].start.year > NO_YEAR:
            time = time.replace(year=NO_YEAR + 1)
    return (found, time) if found and time == found.start else (None, time)


def _pattern(source: LogSource, pattern_id: int):
    try:
        return source.patterns[pattern_id]
    except KeyError:
        raise NotFound(f"pattern {pattern_id} does not exist in {source.name}") from None


def brief(source: LogSource, i: Incident) -> dict[str, Any]:
    lead = i.patterns[0] if i.patterns else None
    return {
        "incident": i.number,
        "severity": i.severity,
        "start": _iso(i.start),
        "end": _iso(i.end),
        "lines": [i.first_line, i.last_line] if i.last_line else None,
        "n_errors": i.n_errors,
        "template": source.patterns[lead].template if lead is not None else None,
    }


def log_overview(source: LogSource) -> dict[str, Any]:
    """Size, time span, error patterns and incidents of the log."""
    errors = sorted((p for p in source.patterns.values() if p.is_error), key=lambda p: -p.n_errors)
    count: dict[str, int] = {}
    for i in source.incidents:
        count[i.severity] = count.get(i.severity, 0) + 1
    return {
        "log": source.name,
        "n_lines": sum(w.n_lines for w in source.windows),
        "n_errors": sum(w.n_errors for w in source.windows),
        "first_ts": _iso(source.windows[0].start) if source.windows else None,
        "last_ts": _iso(source.windows[-1].start) if source.windows else None,
        "n_patterns": len(source.patterns),
        "n_error_patterns": len(errors),
        "errors_by_layer": source.errors_by_layer(),
        "incidents_by_severity": count,
        "top_incidents": [brief(source, i) for i in source.incidents[:5]],
        "top_error_patterns": [
            {"pattern_id": p.template_id, "template": p.template, "n_errors": p.n_errors}
            for p in errors[:ERROR_TEMPLATES_SHOWN]
        ],
    }


def list_incidents(source: LogSource, limit: int = 10) -> dict[str, Any]:
    return {
        "log": source.name,
        "total": len(source.incidents),
        "incidents": [brief(source, i) for i in source.incidents[: _limit(limit)]],
    }


def get_incident(source: LogSource, incident: int) -> dict[str, Any]:
    """Why it is an incident, the error patterns in it, and earlier incidents of this log
    with the same main pattern."""
    i = source.incident(incident)
    reasons = []
    if i.n_fatal:
        reasons.append(f"{i.n_fatal} FATAL lines")
    if i.new:
        reasons.append(f"{len(i.new)} error pattern(s) seen for the first time")
    if i.spike:
        reasons.append(f"{len(i.spike)} error pattern(s) far above their usual rate")
    if i.unusual:
        reasons.append("line volume or mix of patterns unlike the rest of the log")
    lead = i.patterns[0] if i.patterns else None
    earlier = [
        o for o in source.incidents
        if lead is not None and lead in o.errors and o.first_line <= i.first_line
        and (o.start, o.number) != (i.start, i.number)
        and (o.start is None or o.start < i.start)
    ]  # fmt: skip
    earlier.sort(key=lambda o: (o.start or datetime.min, o.first_line))
    return {
        "log": source.name,
        **brief(source, i),
        "n_lines": i.n_lines,
        "n_fatal": i.n_fatal,
        "reasons": reasons,
        "errors_by_layer": source.errors_by_layer(i.errors),
        "error_patterns": [
            {
                "pattern_id": t,
                "template": (p := source.patterns[t]).template,
                "n_errors": i.errors[t],
                "level": p.level,
                "layer": p.layer,
                "component": p.component,
                "new": t in i.new,
                # Of a new pattern the first line lies in this incident: what broke first.
                "first_seen": _iso(p.first_ts) if t in i.new else None,
                "spike": t in i.spike,
                "exception": _exception(p.trace) if p.trace else None,
                "thrown_at": _file_name(p.trace["at"]) if p.trace and p.trace["at"] else None,
            }
            for t in i.patterns[:ERROR_TEMPLATES_SHOWN]
        ],
        "n_error_patterns": len(i.errors),
        "earlier_in_this_log": {
            "count": len(earlier),
            "last": _iso(earlier[-1].start) if earlier else None,
        },
    }


def past_incidents(
    source: LogSource, incident: int, memory: IncidentMemory | None = None
) -> dict[str, Any]:
    """What the memory of past problems knows about the error patterns of an incident:
    other logs that had them, the cause a model suggested there, and what fixed it."""
    i = source.incident(incident)
    memory = memory or IncidentMemory()
    known = memory.recall((source.patterns[t] for t in i.patterns), source.name)
    return {
        "known": [
            {
                "template": k["pattern"],
                "seen_in_other_logs": k["seen_in_other_logs"],
                "last_seen": k["last"] and f"{k['last']['source']}, {k['last']['when'][:19]}",
                "unconfirmed_cause_suggested_before": k["cause"]["text"] if k["cause"] else None,
                "fixed_by": k["fix"],
            }
            for k in list(known.values())[:5]
        ]
    }


def compare_before_after(
    source: LogSource, incident: int | None = None, at: str | None = None, minutes: int = 60
) -> dict[str, Any]:
    """Error patterns that are new, vanished or far more frequent after the start of an
    incident, or after a time such as a release."""
    if not 1 <= minutes <= 1440:
        raise ValueError("minutes must be between 1 and 1440")
    found, start = _place(source, incident, at)
    if start is None:
        raise ValueError("this log has no times, so a before and after cannot be compared")
    if found is not None and start <= source.windows[0].start:
        raise ValueError("the incident starts with the log, so there is nothing before it")
    out = diff_to_dict(source.compare(start, minutes, minutes))
    out["compared_at"] = out.pop("deploy_at")
    out["changes"] = [{"pattern_id": c.pop("template_id"), **c} for c in out["changes"]]
    return out


def find_patterns(source: LogSource, text: str, limit: int = 10) -> dict[str, Any]:
    """The patterns that share words with a text, the rarest shared words counting most.
    Endings are cut off, so that "deleted blocks" finds "Deleting block"."""
    from sklearn.feature_extraction.text import ENGLISH_STOP_WORDS  # slow to import

    words = {
        re.sub(r"(?<=[a-z]{3})(ing|ed|es|s)$", "", w)
        for w in re.findall(r"[a-z]{3,}", text.lower())
        if w not in ENGLISH_STOP_WORDS
    }
    texts = {t: p.template.lower() for t, p in source.patterns.items()}
    weight = {}
    for w in words:
        n = sum(w in template for template in texts.values())
        if n:
            weight[w] = math.log(1 + len(texts) / n)
    score = {t: sum(x for w, x in weight.items() if w in tpl) for t, tpl in texts.items()}
    best = sorted(
        (t for t in score if score[t] > 0),
        key=lambda t: (-score[t], not source.patterns[t].is_error, -source.patterns[t].count),
    )
    return {
        "searched": text,
        "patterns": [
            {
                "pattern_id": t,
                "template": (p := source.patterns[t]).template,
                "n_lines": p.count,
                "n_errors": p.n_errors,
                "first_ts": _iso(p.first_ts),
                "last_ts": _iso(p.last_ts),
            }
            for t in best[: _limit(limit)]
        ],
    }


def _lines(source: LogSource, **conditions: Any) -> list[dict[str, Any]]:
    """Lines with their pattern, which tells the agent's masking where the values are."""
    return [
        ln | {"template": source.patterns[ln["pattern_id"]].template}
        for ln in source.lines(**conditions)
    ]


def _last_different(source: LogSource, limit: int, **until: Any) -> list[dict[str, Any]]:
    lines = _lines(source, limit=LOOK_BACK, newest=True, **until)
    count = Counter(ln["pattern_id"] for ln in lines)
    last = {ln["pattern_id"]: ln | {"times": count[ln["pattern_id"]]} for ln in lines}
    # Every component in turn gives its newest line: when a container stops, the machine
    # writes dozens of lines about it in a second and would push out the one that says why.
    turn: Counter = Counter()
    ranked = []
    for ln in sorted(last.values(), key=lambda ln: -ln["line_no"]):
        turn[ln["component"]] += 1
        ranked.append((turn[ln["component"]], -ln["line_no"], ln))
    ranked.sort(key=lambda r: r[:2])
    return sorted((ln for *_, ln in ranked[:limit]), key=lambda ln: ln["line_no"])


def pattern_history(source: LogSource, pattern_id: int) -> dict[str, Any]:
    """When a pattern occurs: its first and last time and the busiest time windows."""
    p = _pattern(source, pattern_id)
    hits: list[Window] = [w for w in source.windows if pattern_id in w.counts]
    busiest = sorted(hits, key=lambda w: -w.counts[pattern_id])[:BUSIEST_WINDOWS]
    return {
        "pattern_id": pattern_id,
        "template": p.template,
        "n_lines": p.count,
        "n_errors": p.n_errors,
        "level": p.level,
        "first_ts": _iso(p.first_ts),
        "last_ts": _iso(p.last_ts),
        "windows_with_it": len(hits),
        "windows_in_log": len(source.windows),
        "busiest_windows": [
            {"start": _iso(w.start) or f"line {w.first_line}", "n_lines": w.counts[pattern_id]}
            for w in hits
            if any(w is b for b in busiest)
        ],
    }


def show_lines(
    source: LogSource, pattern_id: int, incident: int | None = None, limit: int = 5
) -> dict[str, Any]:
    """The different texts a pattern has, from an incident or from the whole log."""
    template = _pattern(source, pattern_id).template
    place = source.incident(incident) if incident is not None else None
    found = source.variants(pattern_id, _limit(limit), place)
    return {"lines": [ln | {"template": template} for ln in found]}


def lines_before(
    source: LogSource, incident: int | None = None, at: str | None = None, limit: int = 15
) -> dict[str, Any]:
    """The last lines before the first error line of an incident, or before a time. Of a
    pattern that repeats only the last line is shown, with how often it came, so that steady
    traffic does not hide the one line that matters, and every component gets its share."""
    found, start = _place(source, incident, at)
    _limit(limit)
    if found is None:
        return {"lines": _last_different(source, limit, end=start)}
    first = _lines(source, errors_only=True, limit=1, **span(found))
    if not first:  # an unusual window without errors: what led to it is before its start
        until = {"end": start} if start else {"last_line": found.first_line - 1}
        return {"lines": _last_different(source, limit, **until)}
    end = first[0]
    until: dict[str, Any] = {"last_line": end["line_no"] - 1}
    if start:  # lines close to the incident; keeps the search in a stored log short
        until |= {"start": start - timedelta(hours=1), "end": found.end}
    return {"first_error": end, "lines": _last_different(source, limit, **until)}


def search_lines(
    source: LogSource, text: str, incident: int | None = None, limit: int = 10
) -> dict[str, Any]:
    """Lines that have every word of the text, in any case."""
    where = span(source.incident(incident)) if incident is not None else {}
    return {"searched": text, "lines": _lines(source, text=text, limit=_limit(limit), **where)}


def lines_around(
    source: LogSource, incident: int, before: int = 5, after: int = 45
) -> list[dict[str, Any]]:
    """The lines before and after the first error line of an incident, each with is_error. An
    incident without errors gives its first lines."""
    i = source.incident(incident)
    first = source.lines(errors_only=True, limit=1, **span(i))
    if first:
        n, hour = first[0]["line_no"], timedelta(hours=1)
        # The times keep the search in a stored log short.
        early: dict[str, Any] = {}
        late: dict[str, Any] = {}
        if i.start:
            early = {"start": i.start - hour, "end": i.end}
            late = {"start": i.start, "end": i.end + hour}
        found = source.lines(last_line=n - 1, newest=True, limit=before, **early)
        found += source.lines(first_line=n, limit=after, **late)
    else:
        found = source.lines(limit=before + after, **span(i))
    return [ln | {"is_error": source.patterns[ln["pattern_id"]].mostly_errors} for ln in found]


def span(i: Incident) -> dict[str, Any]:
    if i.start is None:
        return {"first_line": i.first_line, "last_line": i.last_line}
    return {"start": i.start, "end": i.end}


def _exception(trace: dict[str, Any]) -> str:
    """The first one of a pattern: a line such as "request failed" does not say what failed."""
    return f"{trace['exception']}: {trace['message']}".rstrip(": ")[:300]


def _file_name(place: str) -> str:
    """shop.py:6 from C:\\Users\\name\\shop.py:6: a full path can hold a person's name."""
    return place.replace("\\", "/").rsplit("/", 1)[-1]
