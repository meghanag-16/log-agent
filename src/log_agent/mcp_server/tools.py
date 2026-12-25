"""Read-only queries behind the MCP tools.

Every function takes an open connection and returns plain JSON-ready data. Only masked
text is returned (content_masked and Drain3 templates, which are built from masked
text), never the raw content or the stored parameters. Detection labels are left out
on purpose: the agent must explain a block from its log lines, not from the answer.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Sequence
from datetime import datetime
from itertools import islice
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from log_agent.agent import runbooks
from log_agent.deploy_diff.windows import DiffResult, WindowSpec, run_diff, truncate_to_minute
from log_agent.ingestion import datasets
from log_agent.ingestion.datasets import SERVED_DATASET
from log_agent.pipeline.analysis import analyse, analyse_file, read_lines
from log_agent.pipeline.lines import Event

MAX_FILE_BYTES = 200 * 1024 * 1024
MAX_SHOWN_LINES = 40  # masked lines returned (error lines first)


class NotFound(LookupError):
    """The block, template, diff or run does not exist."""


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat(sep=" ")


def _error_flags(conn: psycopg.Connection, dbt_schema: str, ids: list[int]) -> dict[int, bool]:
    """is_error per template from the dbt table, or {} when dbt has not been run."""
    try:
        rows = conn.execute(
            sql.SQL(
                "SELECT template_id, is_error FROM {}.template_error_flags "
                "WHERE dataset = %s AND template_id = ANY(%s)"
            ).format(sql.Identifier(dbt_schema)),
            (SERVED_DATASET, ids),
        ).fetchall()
    except psycopg.errors.UndefinedTable:
        return {}
    return {int(t): bool(e) for t, e in rows}


def list_anomalies(
    conn: psycopg.Connection,
    detection_schema: str,
    run_id: str | None = None,
    model: str = "random_forest",
    limit: int = 10,
    test_only: bool = True,
) -> dict[str, Any]:
    s = sql.Identifier(detection_schema)
    try:
        if run_id is None:
            row = conn.execute(
                sql.SQL(
                    "SELECT run_id FROM {}.model_runs WHERE model = %s "
                    "ORDER BY created_at DESC LIMIT 1"
                ).format(s),
                (model,),
            ).fetchone()
            if row is None:
                raise NotFound(f"no {model} runs; run: log-agent-detect train")
            run_id = str(row[0])
        where = sql.SQL("AND split = 'test'") if test_only else sql.SQL("")
        rows = conn.execute(
            sql.SQL(
                "SELECT block_id, score, split FROM {}.anomalies WHERE run_id = %s {} "
                "ORDER BY score DESC, block_id LIMIT %s"
            ).format(s, where),
            (uuid.UUID(str(run_id)), limit),
        ).fetchall()
    except psycopg.errors.UndefinedTable as exc:
        raise NotFound("no detection results; run: log-agent-detect train") from exc
    return {
        "run_id": str(run_id),
        "blocks": [{"block_id": b, "score": float(sc), "split": sp} for b, sc, sp in rows],
    }


def get_anomaly(
    conn: psycopg.Connection, detection_schema: str, block_id: str, run_id: str | None = None
) -> dict[str, Any]:
    """The detection result for a flagged block. Without run_id, the newest random
    forest run that flagged it is used, then the newest run of any model."""
    s = sql.Identifier(detection_schema)
    run_filter = sql.SQL("AND a.run_id = %s") if run_id else sql.SQL("")
    params: tuple = (block_id, uuid.UUID(str(run_id))) if run_id else (block_id,)
    try:
        row = conn.execute(
            sql.SQL(
                "SELECT a.run_id, r.model, r.split, a.score, r.threshold, a.split, "
                "r.precision, r.recall, r.f1, r.created_at "
                "FROM {s}.anomalies AS a JOIN {s}.model_runs AS r USING (run_id) "
                "WHERE a.block_id = %s {f} "
                "ORDER BY (r.model = 'random_forest') DESC, r.created_at DESC LIMIT 1"
            ).format(s=s, f=run_filter),
            params,
        ).fetchone()
    except psycopg.errors.UndefinedTable as exc:
        raise NotFound("no detection results; run: log-agent-detect train") from exc
    if row is None:
        raise NotFound(f"block {block_id} was not flagged by any stored detection run")
    rid, model, split_kind, score, threshold, part, p, r, f1, created = row
    return {
        "block_id": block_id,
        "run_id": str(rid),
        "model": model,
        "split_kind": split_kind,
        "block_part": part,
        "score": float(score),
        "threshold": float(threshold),
        "run_test_precision": float(p),
        "run_test_recall": float(r),
        "run_test_f1": float(f1),
        "run_created_at": _iso(created),
    }


def get_block_sequence(
    conn: psycopg.Connection,
    raw_schema: str,
    dbt_schema: str,
    block_id: str,
    max_lines: int = 40,
) -> dict[str, Any]:
    """All events of one block in log order: a per-template summary and the first
    max_lines masked lines."""
    s = sql.Identifier(raw_schema)
    rows = conn.execute(
        sql.SQL(
            "SELECT l.ts, l.level, l.component, l.content_masked, l.template_id, t.template "
            "FROM {s}.log_line_sessions AS b "
            "JOIN {s}.raw_logs AS l "
            "  ON l.dataset = b.dataset AND l.source = b.source AND l.line_no = b.line_no "
            "JOIN {s}.templates AS t ON t.dataset = l.dataset AND t.template_id = l.template_id "
            "WHERE b.dataset = %s AND b.session_id = %s ORDER BY l.source, l.line_no"
        ).format(s=s),
        (SERVED_DATASET, block_id),
    ).fetchall()
    if not rows:
        raise NotFound(f"block {block_id} has no log lines")
    flags = _error_flags(conn, dbt_schema, sorted({int(r[4]) for r in rows}))
    events: dict[int, dict[str, Any]] = {}
    for _, level, _, _, tid, template in rows:
        e = events.setdefault(
            int(tid),
            {"template_id": int(tid), "template": template, "count": 0, "levels": [],
             "is_error": flags.get(int(tid))},
        )  # fmt: skip
        e["count"] += 1
        if level and level not in e["levels"]:
            e["levels"].append(level)
    return {
        "block_id": block_id,
        "n_events": len(rows),
        "first_ts": _iso(rows[0][0]),
        "last_ts": _iso(rows[-1][0]),
        "events": list(events.values()),  # in order of first appearance
        "template_sequence": [int(r[4]) for r in rows],
        "lines": [
            {
                "ts": _iso(ts),
                "level": level,
                "component": comp,
                "text": text,
                "template_id": int(tid),
            }
            for ts, level, comp, text, tid, _ in rows[:max_lines]
        ],
        "lines_truncated": max(0, len(rows) - max_lines),
    }


def get_template(
    conn: psycopg.Connection,
    raw_schema: str,
    dbt_schema: str,
    template_id: int,
    examples: int = 3,
) -> dict[str, Any]:
    r = sql.Identifier(raw_schema)
    row = conn.execute(
        sql.SQL("SELECT template FROM {}.templates WHERE dataset = %s AND template_id = %s").format(
            r
        ),
        (SERVED_DATASET, template_id),
    ).fetchone()
    if row is None:
        raise NotFound(f"template {template_id} does not exist")
    out: dict[str, Any] = {"template_id": template_id, "template": row[0]}
    try:
        stats = conn.execute(
            sql.SQL(
                "SELECT n_lines, levels, first_ts, last_ts, is_error, level_is_error, "
                "text_is_error FROM {}.template_error_flags "
                "WHERE dataset = %s AND template_id = %s"
            ).format(sql.Identifier(dbt_schema)),
            (SERVED_DATASET, template_id),
        ).fetchone()
    except psycopg.errors.UndefinedTable:
        stats = None
    if stats:
        n, levels, first, last, is_error, by_level, by_text = stats
        out |= {
            "n_lines": int(n),
            "levels": list(levels or []),
            "first_ts": _iso(first),
            "last_ts": _iso(last),
            "is_error": bool(is_error),
            "error_by_level": bool(by_level),
            "error_by_keyword": bool(by_text),
        }
    out["example_lines"] = [
        t
        for (t,) in conn.execute(
            sql.SQL(
                "SELECT content_masked FROM {}.raw_logs WHERE dataset = %s AND template_id = %s "
                "ORDER BY source, line_no LIMIT %s"
            ).format(r),
            (SERVED_DATASET, template_id, examples),
        ).fetchall()
    ]
    return out


def diff_to_dict(result: DiffResult, errors_only: bool = True) -> dict[str, Any]:
    w = result.window
    return {
        "deploy_at": _iso(w.at),
        "before_minutes": w.before_minutes,
        "after_minutes": w.after_minutes,
        "spike_ratio": result.spike_ratio,
        "min_count": result.min_count,
        "lines_before": result.lines_before,
        "lines_after": result.lines_after,
        "error_share_before": round(result.error_share_before, 6),
        "error_share_after": round(result.error_share_after, 6),
        "changes": [
            {
                "template_id": c.template_id,
                "template": c.template,
                "change": c.change,
                "is_error": c.is_error,
                "n_before": c.n_before,
                "n_after": c.n_after,
                "share_ratio": None if c.ratio is None else round(c.ratio, 2),
                "seen_earlier": c.seen_earlier,
            }
            for c in result.selected(errors_only)
        ],
        "hidden_non_error_changes": len(result.changes) - len(result.selected(errors_only)),
    }


def run_deploy_diff(
    conn: psycopg.Connection,
    dbt_schema: str,
    at: str,
    before_minutes: int = 60,
    after_minutes: int = 60,
    spike_ratio: float = 3.0,
    min_count: int = 10,
    errors_only: bool = True,
    dataset: str = SERVED_DATASET,
) -> dict[str, Any]:
    """Compute a diff without saving it (the tool is read-only)."""
    when = truncate_to_minute(datetime.fromisoformat(at.strip()))
    result = run_diff(
        conn, dbt_schema, WindowSpec(when, before_minutes, after_minutes), spike_ratio, min_count,
        datasets.get(dataset).name,
    )  # fmt: skip
    return diff_to_dict(result, errors_only)


def get_deploy_diff(
    conn: psycopg.Connection, diff_schema: str, diff_id: str, errors_only: bool = True
) -> dict[str, Any]:
    s = sql.Identifier(diff_schema)
    try:
        run = conn.execute(
            sql.SQL(
                "SELECT deploy_at, deploy_label, time_source, before_minutes, after_minutes, "
                "spike_ratio, min_count, lines_before, lines_after, error_lines_before, "
                "error_lines_after FROM {}.diff_runs WHERE diff_id = %s"
            ).format(s),
            (uuid.UUID(str(diff_id)),),
        ).fetchone()
    except psycopg.errors.UndefinedTable as exc:
        raise NotFound("no saved diffs; run: log-agent-diff run --suggested 1") from exc
    if run is None:
        raise NotFound(f"diff {diff_id} does not exist")
    at, label, source, before, after, ratio, min_count, lb, la, eb, ea = run
    where = sql.SQL("AND is_error") if errors_only else sql.SQL("")
    rows = conn.execute(
        sql.SQL(
            "SELECT template_id, template, change, is_error, n_before, n_after, ratio, "
            "seen_earlier FROM {}.diff_templates WHERE diff_id = %s {} "
            "ORDER BY array_position(ARRAY['new','spike','vanished'], change), "
            "is_error DESC, n_after DESC, n_before DESC"
        ).format(s, where),
        (uuid.UUID(str(diff_id)),),
    ).fetchall()
    n_all = conn.execute(
        sql.SQL("SELECT count(*) FROM {}.diff_templates WHERE diff_id = %s").format(s),
        (uuid.UUID(str(diff_id)),),
    ).fetchone()[0]
    return {
        "diff_id": str(diff_id),
        "deploy_at": _iso(at),
        "deploy_label": label,
        "time_source": source,
        "before_minutes": before,
        "after_minutes": after,
        "spike_ratio": ratio,
        "min_count": min_count,
        "lines_before": lb,
        "lines_after": la,
        "error_share_before": round(eb / lb, 6) if lb else 0.0,
        "error_share_after": round(ea / la, 6) if la else 0.0,
        "changes": [
            {
                "template_id": t,
                "template": tpl,
                "change": ch,
                "is_error": e,
                "n_before": nb,
                "n_after": na,
                "share_ratio": None if r is None else round(r, 2),
                "seen_earlier": seen,
            }
            for t, tpl, ch, e, nb, na, r, seen in rows
        ],
        "hidden_non_error_changes": int(n_all) - len(rows),
    }


def search_runbooks(
    conn: psycopg.Connection,
    agent_schema: str,
    query: str,
    embed: runbooks.EmbedFn,
    embed_model: str,
    k: int = 4,
    mode: runbooks.RetrievalMode = "hybrid",
    without: Sequence[str] = (),
) -> dict[str, Any]:
    hits = runbooks.search(conn, agent_schema, query, embed, embed_model, k, mode, without)
    return _hits(query, hits)


def _hits(query: str, hits: list[runbooks.SearchHit]) -> dict[str, Any]:
    return {
        "query": query,
        "hits": [
            {
                "runbook_id": h.runbook_id,
                "title": h.title,
                "section": h.section,
                "text": h.body,
                "distance": round(h.distance, 4),
            }
            for h in hits
        ],
    }


def search_runbook_files(query: str, k: int = 4, without: Sequence[str] = ()) -> dict[str, Any]:
    """The same answer from the runbook files, without a database or an embedding model."""
    chunks = runbooks.load_runbooks(runbooks.runbooks_dir())
    chunks = [c for c in chunks if c.runbook_id not in without]
    return _hits(query, runbooks.search_files(chunks, query, k))


# --- a log file on this machine ---------------------------------------------------------


def resolve_path(path: str, root: Path | None = None) -> Path:
    """Files can only be read under LOG_FILES_ROOT (default: the folder the MCP server was
    started in, which an IDE sets to the open workspace)."""
    root = (root or Path(os.getenv("LOG_FILES_ROOT") or Path.cwd())).resolve()
    p = Path(path).expanduser()
    p = (p if p.is_absolute() else root / p).resolve()
    if not p.is_relative_to(root):
        raise ValueError(f"{path} is outside {root} (set LOG_FILES_ROOT to allow it)")
    if not p.is_file():
        raise ValueError(f"{path} is not a file")
    if p.stat().st_size > MAX_FILE_BYTES:
        raise ValueError(f"{path} is larger than {MAX_FILE_BYTES // (1024 * 1024)} MB")
    return p


def analyze_log_file(
    path: str, max_lines: int = 20_000, from_end: bool = True, root: Path | None = None
) -> dict[str, Any]:
    """Run a log file of any format through the shared pipeline, in memory, and return
    masked facts. Needs no database and stores nothing."""
    if not 1 <= max_lines <= 200_000:
        raise ValueError("max_lines must be between 1 and 200000")
    p = resolve_path(path, root)
    errors: list[dict[str, Any]] = []
    others: list[dict[str, Any]] = []

    def collect(ev: Event) -> None:
        kept = errors if ev.is_error else others
        if len(kept) < MAX_SHOWN_LINES:
            kept.append(
                _file_line(ev.line_no, ev.ts, ev.record.level, ev.record.component, ev.masked,
                           ev.template_id)
            )  # fmt: skip

    total = sum(1 for _ in read_lines(p))
    if from_end:
        a = analyse_file(p, last=max_lines, on_event=collect)
    else:
        a = analyse(islice(read_lines(p), max_lines), on_event=collect)
    # The first line of every error pattern, then the other error lines, then normal ones,
    # so that a rare failure is not hidden behind a frequent one.
    firsts = [
        _file_line(e.error_lines[0], None, e.level, e.component, e.example, e.template_id)
        for e in a.errors
    ]
    lines: dict[int, dict[str, Any]] = {}
    for ln in [*firsts, *errors, *others]:
        lines[ln["line_no"]] = ln  # keeps its first place, takes the entry with a time
    return {
        "file": p.name,
        "path": str(p),
        "total_lines": total,
        "read": "last" if from_end else "first",
        "format": a.format,
        "n_events": sum(e.count for e in a.patterns),
        "n_error_lines": a.n_errors,
        "first_ts": _iso(a.first_ts),
        "last_ts": _iso(a.last_ts),
        "events": [
            {
                "template_id": e.template_id,
                "template": e.template,
                "count": e.count,
                "levels": [e.level] if e.level else [],
                "is_error": e.is_error,
                "first_line_no": e.error_lines[0] if e.is_error else e.first_line,
                "thrown_at": _file_name(e.trace["at"]) if e.trace and e.trace["at"] else None,
            }
            for e in a.patterns
        ],
        "lines": list(lines.values())[:MAX_SHOWN_LINES],
    }


def _file_line(line_no, ts, level, component, text, template_id) -> dict[str, Any]:
    return {
        "line_no": line_no,
        "ts": _iso(ts),
        "level": level,
        "component": component,
        "text": text,
        "template_id": template_id,
    }


def _file_name(place: str) -> str:
    """app.py:6 from C:\\Users\\name\\app.py:6: a full path can hold a person's name."""
    return place.replace("\\", "/").rsplit("/", 1)[-1]
