"""FastAPI service over every feature of the project.

Run it with:  uv run --env-file .env log-agent-api      (http://127.0.0.1:8000/docs)

Endpoints, by feature:

  service      GET  /health                     PostgreSQL, reader role, Ollama
               GET  /overview                   counts and headline numbers
  report       GET  /report                     the dashboard page: causes of the flagged
                                                blocks with explanations, error rises with
                                                summaries, detection and cache numbers
  ingestion    POST /ingest                     parse, mask and store posted log lines
               GET  /ingest/status              row counts and checkpoints
               GET  /templates                  Drain3 templates with counts and error flags
               GET  /quality                    the last dbt build: models and data tests
  detection    GET  /detection/runs             stored runs with test metrics
               GET  /anomalies                  flagged blocks of a run, highest score first
               GET  /blocks/{block_id}          a block's masked lines, events and runs
  agent        POST /explain/{id}               explain a flagged block (or, with
                                                kind=diff, a saved deploy-diff)
               GET  /explanations[/{id}]        stored explanations
  deploy-diff  GET  /diff/range, /diff/suggest, /diff/timeline
               POST /diff                       run a diff, save it, ask for its summary
               GET  /diffs[/{diff_id}]          saved diffs
  retrieval    GET  /runbooks                   runbook files and their indexed sections
               POST /runbooks/search            vector, keyword or hybrid search
               GET  /runbooks/eval              hit@1, hit@3, MRR on the labelled queries
  guardrails   GET  /guardrails/scan            injection rules over every template
               POST /guardrails/check           injection rules over any text
               GET  /guardrails/reader          prove the reader role cannot write
               GET  /guardrails/cache           explanation cache statistics

Reads go through the SELECT-only reader role (when READONLY_PASSWORD is set) inside
read-only transactions with the statement timeout, the same as the agent's MCP tools.
Only the three endpoints that store something (ingest, diff, explain) use the main role.
Handlers are plain functions, so FastAPI runs them in worker threads: a slow model call
does not block other requests.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import psycopg
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from psycopg import sql

from log_agent import checks, db
from log_agent.agent import runbooks
from log_agent.agent import service as agent_service
from log_agent.agent.graph import LogAgent, ModelUnavailable, ToolCallError
from log_agent.agent.runbooks import EmbedFn
from log_agent.agent.schemas import AgentResult, ExplanationError
from log_agent.api import queries
from log_agent.api.ingest import IngestBusy, ingest_lines
from log_agent.api.models import CheckTextRequest, DiffRequest, IngestRequest, SearchRequest
from log_agent.config import Settings, load_settings
from log_agent.deploy_diff import store as diff_store
from log_agent.deploy_diff.suggest import suggest
from log_agent.deploy_diff.windows import WindowSpec, data_range, run_diff, truncate_to_minute
from log_agent.guardrails import cache, injection, roles
from log_agent.mcp_server import tools

RUNBOOKS_DIR = Path("runbooks")
EVAL_CASES = Path("evals/runbook_retrieval.csv")
DBT_TARGET = Path("dbt/target")
MODELS = ("random_forest", "isolation_forest")

AgentFactory = Callable[[Settings, bool], LogAgent]
EmbedFactory = Callable[[Settings], EmbedFn]


def _default_agent(settings: Settings, use_cache: bool) -> LogAgent:
    return LogAgent(settings) if use_cache else LogAgent(settings, cache=None)


def _default_embed(settings: Settings) -> EmbedFn:
    from log_agent.mcp_server.server import ollama_embedder

    return ollama_embedder(settings)


def result_to_dict(result: AgentResult, explanation_id: uuid.UUID | None) -> dict[str, Any]:
    return {
        "explanation_id": str(explanation_id) if explanation_id else None,
        "kind": result.kind,
        "target_id": result.target_id,
        "run_id": str(result.run_id) if result.run_id else None,
        **result.explanation.model_dump(),
        "source": result.source,
        "attempts": result.attempts,
        "runbook_ids": result.runbook_ids,
        "tools_called": result.tools_called,
        "masked_entities": result.masked_entities,
        "prompt_chars": result.prompt_chars,
        "latency_ms": round(result.latency_ms, 1),
        "injection_flags": result.injection_flags,
        "problems": result.problems,
        "warnings": result.warnings,
    }


def create_app(
    settings: Settings | None = None,
    *,
    agent_factory: AgentFactory = _default_agent,
    embed_factory: EmbedFactory = _default_embed,
    runbooks_dir: Path = RUNBOOKS_DIR,
    eval_cases: Path = EVAL_CASES,
    dbt_target: Path = DBT_TARGET,
) -> FastAPI:
    s = settings or load_settings()
    app = FastAPI(
        title="log-agent API",
        description="log-agent: ingestion, anomaly detection, "
        "deploy-diff, explanations with runbook retrieval, and guardrails, over HDFS_v1.",
        version="0.1.0",
    )
    app.state.settings = s

    # --- connections and errors --------------------------------------------------------

    @contextmanager
    def reader() -> Iterator[psycopg.Connection]:
        with db.connect_readonly(s.reader_url, s.db_statement_timeout_ms) as conn:
            yield conn

    @contextmanager
    def writer() -> Iterator[psycopg.Connection]:
        with db.connect(s.database_url) as conn:
            yield conn

    @app.exception_handler(tools.NotFound)
    def not_found(request: Request, exc: tools.NotFound) -> JSONResponse:
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.exception_handler(db.NotBuilt)
    def not_built(request: Request, exc: db.NotBuilt) -> JSONResponse:
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.exception_handler(psycopg.DataError)
    def bad_value(request: Request, exc: psycopg.DataError) -> JSONResponse:
        """A value PostgreSQL cannot hold: a NUL character, a number that is too large."""
        return JSONResponse(status_code=422, content={"detail": f"invalid value: {exc}"})

    @app.exception_handler(psycopg.errors.UndefinedTable)
    def missing_table(request: Request, exc: psycopg.errors.UndefinedTable) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={
                "detail": "not built yet: "
                f"{exc.diag.message_primary}. Load data, run dbt build, train the detectors, "
                "index the runbooks or save a diff first (see the README)."
            },
        )

    @app.exception_handler(psycopg.errors.InsufficientPrivilege)
    def no_privilege(request: Request, exc: psycopg.errors.InsufficientPrivilege) -> JSONResponse:
        return JSONResponse(
            status_code=403,
            content={
                "detail": f"{exc.diag.message_primary}. The reader role has no grant on a "
                "new schema yet; run: log-agent-guard reader-role"
            },
        )

    @app.exception_handler(psycopg.errors.QueryCanceled)
    def too_slow(request: Request, exc: psycopg.errors.QueryCanceled) -> JSONResponse:
        return JSONResponse(
            status_code=504,
            content={"detail": f"query cancelled by the statement timeout: {exc}"},
        )

    @app.exception_handler(psycopg.OperationalError)
    def db_down(request: Request, exc: psycopg.OperationalError) -> JSONResponse:
        return JSONResponse(status_code=503, content={"detail": f"database unreachable: {exc}"})

    # --- service -----------------------------------------------------------------------

    @app.get("/health", tags=["service"])
    def health() -> dict[str, Any]:
        """Same checks as log-agent-check."""
        results = {
            "postgres": checks.check_postgres(s),
            "reader": checks.check_reader(s),
            "ollama": checks.check_ollama(s),
        }
        return {
            "ok": all(ok for ok, _ in results.values()),
            "services": {k: {"ok": ok, "detail": msg} for k, (ok, msg) in results.items()},
            "models": {"llm": s.llm_model, "embedding": s.embed_model},
            "retrieval_mode": s.retrieval_mode,
            "read_role": "reader" if s.readonly_database_url else "main (read-only transactions)",
        }

    @app.get("/overview", tags=["service"])
    def overview() -> dict[str, Any]:
        """Headline numbers for the homepage. Each part is filled in only when the feature
        behind it has produced data, so a fresh database still answers."""
        out: dict[str, Any] = {"schemas": queries.schemas(s)}
        with reader() as conn:
            for name, fn in (
                ("ingestion", lambda: queries.ingest_status(conn, s.raw_schema)),
                ("runs", lambda: queries.detection_runs(conn, s.detection_schema, 20)),
                ("log_range", lambda: data_range(conn, s.dbt_schema)),
                ("diffs", lambda: queries.diff_runs(conn, s.diff_schema, 1000)),
                ("cache", lambda: cache.stats(conn, s.agent_schema)),
                ("runbooks", lambda: queries.indexed_runbooks(conn, s.agent_schema)),
            ):
                try:
                    out[name] = fn()
                except (psycopg.Error, RuntimeError):
                    out[name] = None
        rng = out.get("log_range")
        if rng:
            out["log_range"] = {
                "start": rng[0].isoformat(sep=" "),
                "end": rng[1].isoformat(sep=" "),
            }
        quality = queries.dbt_results(dbt_target)
        out["quality"] = (
            None if quality is None else {k: v for k, v in quality.items() if k != "results"}
        )
        return out

    # --- ingestion ---------------------------------------------------------------------

    @app.post("/ingest", tags=["ingestion"])
    def ingest(body: IngestRequest) -> dict[str, Any]:
        """Parse, mask and store log lines through the same pipeline as the batch loader.
        Run dbt build afterwards to include them in detection
        features and deploy-diff tables."""
        try:
            with writer() as conn:
                return ingest_lines(
                    conn, s.raw_schema, body.dataset, body.source, body.lines, body.first_line_no
                )
        except IngestBusy as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.get("/ingest/status", tags=["ingestion"])
    def ingest_status() -> dict[str, Any]:
        with reader() as conn:
            return queries.ingest_status(conn, s.raw_schema)

    @app.get("/templates", tags=["ingestion"])
    def templates() -> list[dict]:
        with reader() as conn:
            return queries.list_templates(conn, s.raw_schema, s.dbt_schema)

    @app.get("/templates/{template_id}", tags=["ingestion"])
    def template(template_id: int, examples: int = Query(5, ge=1, le=50)) -> dict[str, Any]:
        with reader() as conn:
            return tools.get_template(conn, s.raw_schema, s.dbt_schema, template_id, examples)

    @app.get("/quality", tags=["ingestion"])
    def quality() -> dict[str, Any]:
        """Results of the last dbt build (models and data-quality tests)."""
        found = queries.dbt_results(dbt_target)
        if found is None:
            raise HTTPException(404, "no dbt results yet; run dbt build from the project folder")
        return found

    # --- detection ---------------------------------------------------------------------

    @app.get("/detection/runs", tags=["detection"])
    def detection_runs(limit: int = Query(50, ge=1, le=500)) -> list[dict]:
        with reader() as conn:
            return queries.detection_runs(conn, s.detection_schema, limit)

    @app.get("/anomalies", tags=["detection"])
    def anomalies(
        run_id: uuid.UUID | None = None,
        model: Literal["random_forest", "isolation_forest"] = "random_forest",
        limit: int = Query(50, ge=1, le=1000),
        offset: int = Query(0, ge=0),
        test_only: bool = True,
    ) -> dict[str, Any]:
        """Flagged blocks of a run (default: the newest run of the model)."""
        with reader() as conn:
            rid = str(run_id) if run_id else queries.latest_run_id(conn, s.detection_schema, model)
            if rid is None:
                raise HTTPException(404, f"no {model} runs yet; run: log-agent-detect train")
            return queries.anomalies(conn, s.detection_schema, rid, limit, offset, test_only)

    @app.get("/blocks/{block_id}", tags=["detection"])
    def block(block_id: str, max_lines: int = Query(200, ge=1, le=2000)) -> dict[str, Any]:
        """A block's masked log lines, events per template, label and flagging runs."""
        with reader() as conn:
            seq = tools.get_block_sequence(conn, s.raw_schema, s.dbt_schema, block_id, max_lines)
            seq |= queries.block_detection(conn, s.raw_schema, s.detection_schema, block_id)
        return seq

    # --- agent -------------------------------------------------------------------------

    @app.post("/explain/{target_id}", tags=["agent"])
    def explain(
        target_id: str,
        kind: Literal["anomaly", "diff"] = "anomaly",
        run_id: uuid.UUID | None = None,
        use_cache: bool = True,
        save: bool = True,
    ) -> dict[str, Any]:
        """Explain a flagged block (target_id = block id) or a saved deploy-diff
        (kind=diff, target_id = diff id) with the local model, runbook retrieval and every
        guardrail. Takes tens of seconds on a CPU unless the answer is cached."""
        with reader() as conn:  # a clear 404 before the model is involved
            if kind == "anomaly":
                tools.get_anomaly(
                    conn, s.detection_schema, target_id, str(run_id) if run_id else None
                )
            else:
                try:
                    diff_id = uuid.UUID(target_id)
                except ValueError as exc:
                    raise HTTPException(422, "a diff id is a UUID") from exc
                tools.get_deploy_diff(conn, s.diff_schema, str(diff_id))
        agent = agent_factory(s, use_cache)
        try:
            with writer() as conn:
                target_conn = conn if save else None
                if kind == "anomaly":
                    result, eid = agent_service.explain_anomaly(
                        target_conn, s, agent, target_id, str(run_id) if run_id else None
                    )
                else:
                    result, eid = agent_service.explain_diff(target_conn, s, agent, diff_id)
        except (ToolCallError, ExplanationError, ModelUnavailable) as exc:
            raise HTTPException(503, f"explanation failed: {exc}") from exc
        return result_to_dict(result, eid)

    @app.get("/explanations", tags=["agent"])
    def explanations(
        kind: Literal["anomaly", "diff"] | None = None,
        target_id: str | None = None,
        source: Literal["model", "cache", "fallback"] | None = None,
        limit: int = Query(50, ge=1, le=500),
    ) -> list[dict]:
        with reader() as conn:
            return queries.explanations(conn, s.agent_schema, kind, target_id, source, limit)

    @app.get("/explanations/{explanation_id}", tags=["agent"])
    def explanation(explanation_id: uuid.UUID) -> dict[str, Any]:
        with reader() as conn:
            found = queries.explanation(conn, s.agent_schema, str(explanation_id))
        if found is None:
            raise HTTPException(404, f"explanation {explanation_id} does not exist")
        return found

    # --- deploy-diff -------------------------------------------------------------------

    @app.get("/diff/range", tags=["deploy-diff"])
    def diff_range() -> dict[str, Any]:
        with reader() as conn:
            rng = data_range(conn, s.dbt_schema)
        if rng is None:
            raise HTTPException(404, "no log lines loaded")
        return {"start": rng[0].isoformat(sep=" "), "end": rng[1].isoformat(sep=" ")}

    @app.get("/diff/suggest", tags=["deploy-diff"])
    def diff_suggest(
        before_minutes: int = Query(60, ge=1, le=1440),
        after_minutes: int = Query(60, ge=1, le=1440),
        top: int = Query(5, ge=1, le=50),
        min_error_lines: int = Query(10, ge=0),
    ) -> list[dict]:
        """Candidate deploy times: minutes where the share of error lines rises most."""
        with reader() as conn:
            picks = suggest(conn, s.dbt_schema, before_minutes, after_minutes, top, min_error_lines)
        return [
            {
                "rank": i,
                "at": c.at.isoformat(sep=" "),
                "share_before": round(c.share_before, 6),
                "share_after": round(c.share_after, 6),
                "jump_points": round(c.jump * 100, 2),
                "lines_before": c.lines_before,
                "lines_after": c.lines_after,
                "error_lines_before": c.error_lines_before,
                "error_lines_after": c.error_lines_after,
            }
            for i, c in enumerate(picks, start=1)
        ]

    @app.get("/diff/timeline", tags=["deploy-diff"])
    def diff_timeline(start: datetime | None = None, end: datetime | None = None) -> list[dict]:
        """Lines and error lines per minute, for the error-share chart."""
        with reader() as conn:
            return queries.timeline(conn, s.dbt_schema, start, end)

    @app.post("/diff", tags=["deploy-diff"])
    def diff(body: DiffRequest) -> dict[str, Any]:
        """Compare the window before a (simulated) deploy time with the window after it,
        save the diff, and ask the local model for its summary. The diff is kept even
        when the model fails; the reason is returned in explain_error."""
        with writer() as conn:
            if body.suggested is not None:
                picks = suggest(
                    conn, s.dbt_schema, body.before_minutes, body.after_minutes, body.top,
                    body.min_error_lines,
                )  # fmt: skip
                if not 1 <= body.suggested <= len(picks):
                    raise HTTPException(422, f"there are {len(picks)} suggestions")
                at, time_source = picks[body.suggested - 1].at, "suggested"
            else:
                at, time_source = truncate_to_minute(body.at.replace(tzinfo=None)), "typed"
            try:
                window = WindowSpec(at, body.before_minutes, body.after_minutes)
                result = run_diff(conn, s.dbt_schema, window, body.spike_ratio, body.min_count)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc
            diff_id = None
            if body.save:
                diff_store.create_tables(conn, s.diff_schema)
                diff_id = diff_store.save_diff(conn, s.diff_schema, result, None, time_source)
            out = tools.diff_to_dict(result, errors_only=not body.all_templates)
            out |= {
                "diff_id": str(diff_id) if diff_id else None,
                "time_source": time_source,
                "error_lines_before": result.error_lines_before,
                "error_lines_after": result.error_lines_after,
                "summary": None,
                "explanation": None,
                "explain_error": None,
            }
            if body.explain:
                spec = None
                if diff_id is None:
                    spec = {
                        "at": f"{at:%Y-%m-%d %H:%M}",
                        "before_minutes": body.before_minutes,
                        "after_minutes": body.after_minutes,
                        "spike_ratio": body.spike_ratio,
                        "min_count": body.min_count,
                    }
                try:
                    res, eid = agent_service.explain_diff(
                        conn if diff_id else None, s, agent_factory(s, True), diff_id=diff_id,
                        window=spec,
                    )  # fmt: skip
                    out["explanation"] = result_to_dict(res, eid)
                    if res.source != "fallback":
                        out["summary"] = res.explanation.summary
                except Exception as exc:  # the diff itself is already saved
                    out["explain_error"] = f"{type(exc).__name__}: {exc}"
        return out

    @app.get("/diffs", tags=["deploy-diff"])
    def diffs(limit: int = Query(50, ge=1, le=500)) -> list[dict]:
        with reader() as conn:
            return queries.diff_runs(conn, s.diff_schema, limit)

    @app.get("/diffs/{diff_id}", tags=["deploy-diff"])
    def saved_diff(diff_id: uuid.UUID, all_templates: bool = False) -> dict[str, Any]:
        with reader() as conn:
            out = tools.get_deploy_diff(conn, s.diff_schema, str(diff_id), not all_templates)
            out["summary"] = queries.diff_summary(conn, s.diff_schema, str(diff_id))
            try:
                out["explanations"] = queries.explanations(
                    conn, s.agent_schema, "diff", str(diff_id), None, 20
                )
            except psycopg.errors.UndefinedTable:
                out["explanations"] = []
        return out

    # --- retrieval ---------------------------------------------------------------------

    @app.get("/runbooks", tags=["retrieval"])
    def runbook_list() -> dict[str, Any]:
        """Runbook files with their sections, and what is indexed in pgvector."""
        chunks = runbooks.load_runbooks(runbooks_dir) if runbooks_dir.is_dir() else []
        files: dict[str, dict[str, Any]] = {}
        for c in chunks:
            entry = files.setdefault(c.runbook_id, {"runbook_id": c.runbook_id, "title": c.title,
                                                    "sections": []})  # fmt: skip
            entry["sections"].append({"section": c.section, "body": c.body})
        try:
            with reader() as conn:
                indexed = queries.indexed_runbooks(conn, s.agent_schema)
        except psycopg.errors.UndefinedTable:
            indexed = []
        return {"runbooks": list(files.values()), "indexed": indexed}

    @app.post("/runbooks/search", tags=["retrieval"])
    def runbook_search(body: SearchRequest) -> dict[str, Any]:
        mode = body.mode or s.retrieval_mode
        try:
            with reader() as conn:
                found = tools.search_runbooks(
                    conn, s.agent_schema, body.query, embed_factory(s), s.embed_model, body.k, mode
                )
        except (OSError, TimeoutError) as exc:
            raise HTTPException(503, f"embedding model unreachable: {exc}") from exc
        return found | {"mode": mode}

    @app.get("/runbooks/eval", tags=["retrieval"])
    def runbook_eval(
        mode: Literal["vector", "keyword", "hybrid", "all"] = "all",
    ) -> dict[str, Any]:
        """Retrieval quality on the labelled queries (same as log-agent-explain eval)."""
        from log_agent.agent.cli import MODES, _memo, load_eval_cases, retrieval_scores

        cases = load_eval_cases(eval_cases)
        embed = _memo(embed_factory(s))
        modes = MODES if mode == "all" else (mode,)
        scores, per_query = {}, []
        started = time.perf_counter()
        try:
            with reader() as conn:
                for m in modes:
                    ranked = []
                    for q, expected in cases:
                        hits = runbooks.search(conn, s.agent_schema, q, embed, s.embed_model, 12, m)
                        ids = list(dict.fromkeys(h.runbook_id for h in hits))
                        ranked.append(ids)
                        rank = ids.index(expected) + 1 if expected in ids else None
                        per_query.append({"mode": m, "query": q, "expected": expected,
                                          "top3": ids[:3], "rank": rank})  # fmt: skip
                    scores[m] = retrieval_scores(ranked, [e for _, e in cases])
        except (OSError, TimeoutError) as exc:
            raise HTTPException(503, f"embedding model unreachable: {exc}") from exc
        return {
            "n_queries": len(cases),
            "embed_model": s.embed_model,
            "seconds": round(time.perf_counter() - started, 1),
            "scores": scores,
            "queries": per_query,
        }

    # --- guardrails --------------------------------------------------------------------

    @app.get("/guardrails/scan", tags=["guardrails"])
    def guard_scan() -> dict[str, Any]:
        """Injection rules over every Drain3 template (the full line scan stays on the
        command line: it took about 18 minutes over all HDFS_v1 lines on a laptop)."""
        with reader() as conn:
            rows = conn.execute(
                sql.SQL(
                    "SELECT dataset, template_id, template FROM {}.templates "
                    "ORDER BY dataset, template_id"
                ).format(sql.Identifier(s.raw_schema))
            ).fetchall()
        flagged = []
        for ds, tid, text in rows:
            rules = injection.scan(text)
            if rules:
                flagged.append(
                    {"dataset": ds, "template_id": tid, "template": text, "rules": rules}
                )
        return {"checked": len(rows), "flagged": flagged}

    @app.post("/guardrails/check", tags=["guardrails"])
    def guard_check(body: CheckTextRequest) -> dict[str, Any]:
        """What the injection rules make of a text: the rules it matches, its normalised
        form, and what the model would be shown in its place."""
        rules = injection.scan(body.text)
        return {
            "text": body.text,
            "flagged": bool(rules),
            "rules": rules,
            "normalized": injection.normalize(body.text),
            "shown_to_model": injection.withheld_note(rules)
            if rules
            else injection.neutralize(body.text),
        }

    @app.get("/guardrails/reader", tags=["guardrails"])
    def guard_reader() -> dict[str, Any]:
        """Log in as the SELECT-only role and try to write and to read unmasked text."""
        if not s.readonly_database_url:
            return {
                "configured": False,
                "ok": False,
                "detail": ["READONLY_PASSWORD is not set; run log-agent-guard reader-role"],
            }
        try:
            probe = roles.probe_reader(s.readonly_database_url, s.agent_schema, s.raw_schema)
        except psycopg.OperationalError as exc:
            return {"configured": True, "ok": False, "detail": [f"cannot log in: {exc}"]}
        return {
            "configured": True,
            "ok": probe.can_select and probe.write_blocked and probe.unmasked_blocked,
            "can_select": probe.can_select,
            "write_blocked": probe.write_blocked,
            "unmasked_blocked": probe.unmasked_blocked,
            "detail": probe.detail,
        }

    @app.get("/guardrails/cache", tags=["guardrails"])
    def guard_cache() -> dict[str, Any]:
        with reader() as conn:
            stats = cache.stats(conn, s.agent_schema)
            flagged = conn.execute(
                sql.SQL(
                    "SELECT count(explanation_id) FILTER (WHERE injection_flags <> '[]'::jsonb), "
                    "count(explanation_id) FILTER (WHERE cardinality(problems) > 0), "
                    "avg(attempts) FILTER (WHERE source <> 'cache') "
                    "FROM {}.explanations"
                ).format(sql.Identifier(s.agent_schema))
            ).fetchone()
        stats["explanations_with_flags"] = int(flagged[0] or 0)
        stats["explanations_with_rejected_answers"] = int(flagged[1] or 0)
        stats["mean_model_calls"] = None if flagged[2] is None else round(float(flagged[2]), 2)
        return stats

    # --- report: everything the dashboard's one page shows -----------------------------

    @app.get("/report", tags=["report"])
    def report(
        run_id: uuid.UUID | None = None,
        incidents: int = Query(8, ge=1, le=50),
        rises: int = Query(3, ge=0, le=10),
    ) -> dict[str, Any]:
        """What the agent found in the loaded logs, in one answer: dataset size and error
        share, detection quality, flagged blocks grouped by the error templates they share
        (each with its newest explanation), the minutes where the error share rose most
        (each with its saved diff summary), and the explanation-cache numbers. A part is
        null until the step behind it has run, so a fresh database still answers."""
        out: dict[str, Any] = {}
        with reader() as conn:

            def part(name: str, fn: Callable[[], Any]) -> None:
                try:
                    out[name] = fn()
                except (psycopg.Error, RuntimeError, ValueError):
                    conn.rollback()
                    out[name] = None

            part("dataset", lambda: queries.ingest_status(conn, s.raw_schema))
            part("errors", lambda: queries.error_totals(conn, s.dbt_schema))
            part("runs", lambda: queries.detection_runs(conn, s.detection_schema, 200))
            runs = out["runs"] or []
            newest: dict[tuple[str, str], dict] = {}
            for r in runs:  # runs are newest first
                newest.setdefault((r["model"], r["split"]), r)
            out["runs"] = list(newest.values())
            if run_id is not None:
                chosen = next((r for r in runs if r["run_id"] == str(run_id)), None)
                if chosen is None:
                    raise HTTPException(404, f"detection run {run_id} does not exist")
            else:  # newest run of each model and split; the one with the best F1
                chosen = max(out["runs"], key=lambda r: r["f1"] or 0.0, default=None)
            out["run"] = chosen
            out["incidents"] = None
            if chosen is not None:
                part(
                    "incidents",
                    lambda: queries.incidents(
                        conn, s.detection_schema, s.dbt_schema, chosen["run_id"], incidents
                    ),
                )
            if out["incidents"]:
                part(
                    "_found",
                    lambda: queries.latest_explanations(
                        conn, s.agent_schema, "anomaly",
                        [b for i in out["incidents"] for b in i["blocks"]],
                    ),
                )  # fmt: skip
                found = out.pop("_found") or {}
                for inc in out["incidents"]:
                    inc["explanation"] = next((found[b] for b in inc["blocks"] if b in found), None)
            out["rises"] = None
            if rises:
                part("rises", lambda: suggest(conn, s.dbt_schema, 60, 60, rises, 10))
                if out["rises"] is not None:
                    part("_diffs", lambda: queries.diff_runs(conn, s.diff_schema, 500))
                    diffs = out.pop("_diffs") or []
                    items = []
                    for rank, c in enumerate(out["rises"], start=1):
                        at = c.at.isoformat(sep=" ")
                        saved = next(
                            (
                                d for d in diffs
                                if d["deploy_at"] == at and d["before_minutes"] == 60
                                and d["after_minutes"] == 60 and d["summary"]
                            ),
                            None,
                        )  # fmt: skip
                        items.append(
                            {
                                "rank": rank,
                                "at": at,
                                "share_before": round(c.share_before, 6),
                                "share_after": round(c.share_after, 6),
                                "jump_points": round(c.jump * 100, 2),
                                "lines_after": c.lines_after,
                                "diff": saved,
                            }
                        )
                    out["rises"] = items
            part("cache", lambda: cache.stats(conn, s.agent_schema))
        return out

    return app
