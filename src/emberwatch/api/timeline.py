"""Lines and error lines over time, in as many steps as a chart can show."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from emberwatch.sources import LogSource

STEPS = (1, 2, 5, 10, 15, 30, 60, 120, 180, 360, 720, 1440)  # minutes


def timeline(source: LogSource, points: int = 200) -> dict[str, Any]:
    """A step without lines is there with zeros, so that silence can be seen. A log without
    times is cut by line numbers."""
    w = source.windows
    if not w:
        return {"step_minutes": None, "points": []}
    if not source.timed:
        size = -(-len(w) // points)
        groups = [w[i : i + size] for i in range(0, len(w), size)]
        return {
            "step_minutes": None,
            "points": [
                {"line": g[0].first_line, "n_lines": sum(x.n_lines for x in g),
                 "n_errors": sum(x.n_errors for x in g)}
                for g in groups
            ],
        }  # fmt: skip
    minutes = (w[-1].start - w[0].start).total_seconds() / 60 + source.minutes
    step = next((n for n in STEPS if n >= source.minutes and minutes / n <= points), None)
    step = step or STEPS[-1] * -(-int(minutes) // (STEPS[-1] * points))
    size = timedelta(minutes=step)
    midnight = w[0].start.replace(hour=0, minute=0, second=0, microsecond=0)
    start = midnight + (w[0].start - midnight) // size * size
    n = int((w[-1].start - start) // size) + 1
    lines, errors = [0] * n, [0] * n
    for x in w:
        at = int((x.start - start) // size)
        lines[at] += x.n_lines
        errors[at] += x.n_errors
    return {
        "step_minutes": step,
        "points": [
            {"start": str(start + k * size), "n_lines": lines[k], "n_errors": errors[k]}
            for k in range(n)
        ],
    }
