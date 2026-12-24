"""Read-only queries behind the API that the MCP tools do not already cover.

Every function takes an open connection (the SELECT-only reader role when it is set up)
and returns plain JSON-ready data. Like the MCP tools, nothing here returns unmasked log
text: raw_logs.content, raw_logs.params and the line_params view are never read.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from log_agent.config import Settings
from log_agent.ingestion.datasets import SERVED_DATASET


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat(sep=" ")


def _rows(conn: psycopg.Connection, query: sql.Composable, params: Any = None) -> list[dict]:
    cur = conn.execute(query, params)
    names = [d.name for d in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


def _jsonable(row: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in row.items():
        if isinstance(v, datetime):
            v = _iso(v)
        elif isinstance(v, uuid.UUID):
            v = str(v)
        out[k] = v
    return out


# --- ingestion -------------------------------------------------------------------------


def ingest_status(conn: psycopg.Connection, raw_schema: str) -> dict[str, Any]:
    """Row counts of the served dataset's ingestion tables and its file checkpoints.

    count(<column>) instead of count(*): the reader role holds column grants on raw_logs,
    and count(*) would need SELECT on the whole table.
    """
    r = sql.Identifier(raw_schema)
    counted = {
        "raw_logs": "line_no",
        "log_line_sessions": "session_id",
        "templates": "template_id",
        "session_labels": "session_id",
    }
    counts = {}
    for table, column in counted.items():
        counts[table] = conn.execute(
            sql.SQL("SELECT count({}) FROM {}.{} WHERE dataset = %s").format(
                sql.Identifier(column), r, sql.Identifier(table)
            ),
            (SERVED_DATASET,),
        ).fetchone()[0]
    anomalies = conn.execute(
        sql.SQL(
            "SELECT count(session_id) FILTER (WHERE is_anomaly) FROM {}.session_labels "
            "WHERE dataset = %s"
        ).format(r),
        (SERVED_DATASET,),
    ).fetchone()[0]
    checkpoints = _rows(
        conn,
        sql.SQL(
            "SELECT source, last_line_no, updated_at FROM {}.ingest_checkpoints "
            "WHERE dataset = %s ORDER BY source"
        ).format(r),
        (SERVED_DATASET,),
    )
    return {
        "dataset": SERVED_DATASET,
        "counts": counts,
        "labelled_anomalies": int(anomalies or 0),
        "checkpoints": [_jsonable(c) for c in checkpoints],
    }


def list_templates(conn: psycopg.Connection, raw_schema: str, dbt_schema: str) -> list[dict]:
    """Every Drain3 template, with line counts and error flags when dbt has been run."""
    r, d = sql.Identifier(raw_schema), sql.Identifier(dbt_schema)
    try:
        rows = _rows(
            conn,
            sql.SQL(
                "SELECT t.template_id, t.template, t.updated_at, f.n_lines, f.levels, "
                "f.first_ts, f.last_ts, f.is_error, f.level_is_error, f.text_is_error "
                "FROM {r}.templates AS t "
                "LEFT JOIN {d}.template_error_flags AS f USING (dataset, template_id) "
                "WHERE t.dataset = %s "
                "ORDER BY f.n_lines DESC NULLS LAST, t.template_id"
            ).format(r=r, d=d),
            (SERVED_DATASET,),
        )
    except psycopg.errors.UndefinedTable:  # dbt not built yet: templates without stats
        rows = _rows(
            conn,
            sql.SQL(
                "SELECT template_id, template, updated_at FROM {}.templates "
                "WHERE dataset = %s ORDER BY template_id"
            ).format(r),
            (SERVED_DATASET,),
        )
    return [_jsonable(x) for x in rows]


# --- detection -------------------------------------------------------------------------


def detection_runs(conn: psycopg.Connection, detection_schema: str, limit: int = 50) -> list[dict]:
    rows = _rows(
        conn,
        sql.SQL(
            "SELECT run_id, created_at, model, split, params, threshold, n_train, n_test, "
            "n_test_anomalies, precision, recall, f1, tp, fp, fn, tn, train_seconds, "
            "cardinality(vocabulary) AS n_templates, "
            "(SELECT count(block_id) FROM {s}.anomalies AS a WHERE a.run_id = r.run_id) "
            "AS n_flagged "
            "FROM {s}.model_runs AS r ORDER BY created_at DESC LIMIT %s"
        ).format(s=sql.Identifier(detection_schema)),
        (limit,),
    )
    return [_jsonable(x) for x in rows]


def latest_run_id(conn: psycopg.Connection, detection_schema: str, model: str) -> str | None:
    row = conn.execute(
        sql.SQL(
            "SELECT run_id FROM {}.model_runs WHERE model = %s ORDER BY created_at DESC LIMIT 1"
        ).format(sql.Identifier(detection_schema)),
        (model,),
    ).fetchone()
    return None if row is None else str(row[0])


def anomalies(
    conn: psycopg.Connection,
    detection_schema: str,
    run_id: str,
    limit: int = 50,
    offset: int = 0,
    test_only: bool = True,
) -> dict[str, Any]:
    """Flagged blocks of one run, highest score first, with the HDFS label. The label is
    shown to the operator for evaluation; the agent never sees it."""
    s = sql.Identifier(detection_schema)
    where = sql.SQL("AND split = 'test'") if test_only else sql.SQL("")
    rid = uuid.UUID(str(run_id))
    total = conn.execute(
        sql.SQL("SELECT count(block_id) FROM {}.anomalies WHERE run_id = %s {}").format(s, where),
        (rid,),
    ).fetchone()[0]
    rows = _rows(
        conn,
        sql.SQL(
            "SELECT block_id, score, split, is_anomaly FROM {}.anomalies "
            "WHERE run_id = %s {} ORDER BY score DESC, block_id LIMIT %s OFFSET %s"
        ).format(s, where),
        (rid, limit, offset),
    )
    return {"run_id": str(rid), "total": int(total), "blocks": rows}


def block_detection(
    conn: psycopg.Connection, raw_schema: str, detection_schema: str, block_id: str
) -> dict[str, Any]:
    """The HDFS label of a block and every stored run that flagged it."""
    label = conn.execute(
        sql.SQL(
            "SELECT label FROM {}.session_labels WHERE dataset = %s AND session_id = %s"
        ).format(sql.Identifier(raw_schema)),
        (SERVED_DATASET, block_id),
    ).fetchone()
    try:
        flagged = _rows(
            conn,
            sql.SQL(
                "SELECT a.run_id, r.model, r.split AS split_kind, a.split AS block_part, "
                "a.score, r.threshold, r.created_at FROM {s}.anomalies AS a "
                "JOIN {s}.model_runs AS r USING (run_id) WHERE a.block_id = %s "
                "ORDER BY r.created_at DESC"
            ).format(s=sql.Identifier(detection_schema)),
            (block_id,),
        )
    except psycopg.errors.UndefinedTable:
        flagged = []
    return {"label": label[0] if label else None, "flagged_by": [_jsonable(x) for x in flagged]}


# --- explanations ----------------------------------------------------------------------

_EXPLANATION_COLS = (
    "explanation_id, created_at, kind, target_id, run_id, llm_model, summary, likely_cause, "
    "suggested_next_step, runbook_ids, tools_called, masked_entities, prompt_chars, "
    "latency_ms, source, attempts, injection_flags, problems"
)


def explanations(
    conn: psycopg.Connection,
    agent_schema: str,
    kind: str | None = None,
    target_id: str | None = None,
    source: str | None = None,
    limit: int = 50,
) -> list[dict]:
    filters, params = [], []
    for column, value in (("kind", kind), ("target_id", target_id), ("source", source)):
        if value:
            filters.append(sql.SQL("{} = %s").format(sql.Identifier(column)))
            params.append(value)
    where = sql.SQL("WHERE ") + sql.SQL(" AND ").join(filters) if filters else sql.SQL("")
    rows = _rows(
        conn,
        sql.SQL("SELECT {} FROM {}.explanations {} ORDER BY created_at DESC LIMIT %s").format(
            sql.SQL(_EXPLANATION_COLS), sql.Identifier(agent_schema), where
        ),
        (*params, limit),
    )
    return [_jsonable(x) for x in rows]


def explanation(conn: psycopg.Connection, agent_schema: str, explanation_id: str) -> dict | None:
    rows = _rows(
        conn,
        sql.SQL("SELECT {}, raw_output FROM {}.explanations WHERE explanation_id = %s").format(
            sql.SQL(_EXPLANATION_COLS), sql.Identifier(agent_schema)
        ),
        (uuid.UUID(str(explanation_id)),),
    )
    return _jsonable(rows[0]) if rows else None


# --- deploy-diff -----------------------------------------------------------------------


def diff_runs(conn: psycopg.Connection, diff_schema: str, limit: int = 50) -> list[dict]:
    rows = _rows(
        conn,
        sql.SQL(
            "SELECT r.diff_id, r.created_at, r.deploy_at, r.deploy_label, r.time_source, "
            "r.before_minutes, r.after_minutes, r.spike_ratio, r.min_count, r.lines_before, "
            "r.lines_after, r.error_lines_before, r.error_lines_after, r.summary, "
            "(SELECT count(template_id) FROM {s}.diff_templates AS t "
            " WHERE t.diff_id = r.diff_id AND t.is_error) AS n_error_changes "
            "FROM {s}.diff_runs AS r ORDER BY r.created_at DESC LIMIT %s"
        ).format(s=sql.Identifier(diff_schema)),
        (limit,),
    )
    return [_jsonable(x) for x in rows]


def diff_summary(conn: psycopg.Connection, diff_schema: str, diff_id: str) -> str | None:
    row = conn.execute(
        sql.SQL("SELECT summary FROM {}.diff_runs WHERE diff_id = %s").format(
            sql.Identifier(diff_schema)
        ),
        (uuid.UUID(str(diff_id)),),
    ).fetchone()
    return row[0] if row else None


def timeline(
    conn: psycopg.Connection,
    dbt_schema: str,
    start: datetime | None = None,
    end: datetime | None = None,
) -> list[dict]:
    """Lines and error lines per minute (the dbt table minute_totals)."""
    filters, params = [sql.SQL("dataset = %s")], [SERVED_DATASET]
    if start is not None:
        filters.append(sql.SQL("minute >= %s"))
        params.append(start)
    if end is not None:
        filters.append(sql.SQL("minute < %s"))
        params.append(end)
    where = sql.SQL("WHERE ") + sql.SQL(" AND ").join(filters)
    rows = conn.execute(
        sql.SQL(
            "SELECT minute, n_lines, n_error_lines FROM {}.minute_totals {} ORDER BY minute"
        ).format(sql.Identifier(dbt_schema), where),
        params,
    ).fetchall()
    return [{"minute": _iso(m), "n_lines": int(n), "n_error_lines": int(e)} for m, n, e in rows]


# --- runbooks --------------------------------------------------------------------------


def indexed_runbooks(conn: psycopg.Connection, agent_schema: str) -> list[dict]:
    rows = _rows(
        conn,
        sql.SQL(
            "SELECT runbook_id, chunk_no, title, section, embed_model, indexed_at "
            "FROM {}.runbook_chunks ORDER BY runbook_id, chunk_no"
        ).format(sql.Identifier(agent_schema)),
    )
    return [_jsonable(x) for x in rows]


# --- data quality ----------------------------------------------------------------------


def dbt_results(target_dir: Path) -> dict[str, Any] | None:
    """Summary of the last dbt build, read from dbt's own run_results.json."""
    path = target_dir / "run_results.json"
    if not path.is_file():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    items = []
    for r in data.get("results", []):
        uid = r.get("unique_id", "")
        kind = uid.split(".", 1)[0]
        items.append(
            {
                "kind": kind,
                "name": uid.split(".")[-1] if kind != "test" else uid.split(".")[2],
                "status": r.get("status"),
                "seconds": round(float(r.get("execution_time") or 0.0), 3),
                "failures": r.get("failures"),
                "message": r.get("message"),
            }
        )
    tests = [i for i in items if i["kind"] == "test"]
    return {
        "generated_at": data.get("metadata", {}).get("generated_at"),
        "elapsed_seconds": round(float(data.get("elapsed_time") or 0.0), 1),
        "n_models": sum(i["kind"] == "model" for i in items),
        "n_tests": len(tests),
        "tests_passed": sum(i["status"] == "pass" for i in tests),
        "tests_warned": sum(i["status"] == "warn" for i in tests),
        "tests_failed": sum(i["status"] in ("fail", "error") for i in tests),
        "results": items,
    }


def schemas(s: Settings) -> dict[str, str]:
    return {
        "raw": s.raw_schema,
        "dbt": s.dbt_schema,
        "detection": s.detection_schema,
        "deploy_diff": s.diff_schema,
        "agent": s.agent_schema,
    }


# --- report (the dashboard's one page) -------------------------------------------------


def incidents(
    conn: psycopg.Connection,
    detection_schema: str,
    dbt_schema: str,
    run_id: str,
    limit: int = 10,
) -> list[dict]:
    """Flagged test blocks of one run, grouped by the error templates they contain.

    Blocks that fail the same way log the same error templates, so one group is one cause
    seen many times. The group's example block (highest score) is the one the agent
    explains; is_anomaly (HDFS label) is only used to say how many flags were right.
    """
    d, det = sql.Identifier(dbt_schema), sql.Identifier(detection_schema)
    rows = _rows(
        conn,
        sql.SQL(
            "WITH flagged AS ("
            "  SELECT block_id, score, is_anomaly FROM {det}.anomalies "
            "  WHERE run_id = %s AND split = 'test'), "
            "sig AS ("
            "  SELECT f.block_id, f.score, f.is_anomaly, "
            "    coalesce(array_agg(c.template_id ORDER BY c.template_id) "
            "      FILTER (WHERE e.is_error), '{{}}') AS error_templates "
            "  FROM flagged AS f "
            "  JOIN {d}.session_event_counts AS c "
            "    ON c.dataset = %s AND c.session_id = f.block_id "
            "  LEFT JOIN {d}.template_error_flags AS e "
            "    ON e.dataset = c.dataset AND e.template_id = c.template_id "
            "  GROUP BY f.block_id, f.score, f.is_anomaly) "
            "SELECT error_templates, count(*) AS n_blocks, "
            "  count(*) FILTER (WHERE is_anomaly) AS n_confirmed, "
            "  max(score) AS max_score, "
            "  (array_agg(block_id ORDER BY score DESC, block_id))[1:20] AS blocks "
            "FROM sig GROUP BY error_templates "
            "ORDER BY n_blocks DESC, error_templates LIMIT %s"
        ).format(det=det, d=d),
        (uuid.UUID(str(run_id)), SERVED_DATASET, limit),
    )
    ids = sorted({t for r in rows for t in r["error_templates"]})
    texts = {}
    if ids:
        texts = dict(
            conn.execute(
                sql.SQL(
                    "SELECT template_id, template FROM {}.template_error_flags "
                    "WHERE dataset = %s AND template_id = ANY(%s)"
                ).format(d),
                (SERVED_DATASET, ids),
            ).fetchall()
        )
    for r in rows:
        r["templates"] = [
            {"template_id": t, "template": texts.get(t)} for t in r["error_templates"]
        ]
        r["example_block"] = r["blocks"][0]
        r["max_score"] = float(r["max_score"])
    return rows


def latest_explanations(
    conn: psycopg.Connection, agent_schema: str, kind: str, target_ids: list[str]
) -> dict[str, dict]:
    """Newest stored explanation per target id."""
    if not target_ids:
        return {}
    rows = _rows(
        conn,
        sql.SQL(
            "SELECT DISTINCT ON (target_id) {} FROM {}.explanations "
            "WHERE kind = %s AND target_id = ANY(%s) ORDER BY target_id, created_at DESC"
        ).format(sql.SQL(_EXPLANATION_COLS), sql.Identifier(agent_schema)),
        (kind, target_ids),
    )
    return {r["target_id"]: _jsonable(r) for r in rows}


def error_totals(conn: psycopg.Connection, dbt_schema: str) -> dict[str, Any]:
    row = conn.execute(
        sql.SQL(
            "SELECT sum(n_lines), sum(n_error_lines), min(minute), max(minute) "
            "FROM {}.minute_totals WHERE dataset = %s"
        ).format(sql.Identifier(dbt_schema)),
        (SERVED_DATASET,),
    ).fetchone()
    n, e, start, end = row
    return {
        "n_lines": int(n or 0),
        "n_error_lines": int(e or 0),
        "start": _iso(start),
        "end": _iso(end),
    }
