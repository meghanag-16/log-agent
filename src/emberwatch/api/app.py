"""The service behind the dashboard, for any log.

Run it with:  uv run emberwatch api      (http://127.0.0.1:8000/docs)

  GET  /health                          PostgreSQL, reader role, Ollama
  GET  /logs                            the examples, the stored datasets and the live logs
  POST /logs?name=app.log               upload a log (the file is the body of the request)
  GET  /logs/{id}                       size, layers, error patterns, state of a live log
  GET  /logs/{id}/timeline              lines and error lines over time
  GET  /logs/{id}/incidents[/{n}]       incidents; one with its patterns, machines and blocks
  GET  /logs/{id}/lines                 masked lines: a search, an incident or the newest
  GET  /logs/{id}/patterns              the message patterns
  GET  /logs/{id}/steps/{line}          one line from raw text to message pattern
  GET  /logs/{id}/incidents/{n}/around  the lines before and after its first error
  GET  /logs/{id}/compare               error patterns before and after a time or an incident
  POST /logs/{id}/investigate           the agent explains an incident
  POST /logs/{id}/ask                   the agent answers a question
  POST /live, DELETE /live/{id}         follow pods, a file or an example; stop it
  POST /fixes                           note what fixed a problem
  GET  /demo/faults, POST /demo/faults/{name}, POST /demo/repair
                                        break and repair the demo shop on Kubernetes
  GET  /results                         the measured detection quality (evals/results.json)

Lines are masked. The two exceptions are for the person at the screen and are never given to
a model: the machines and blocks an incident touches, and the raw text in /steps. Handlers
are plain functions, so FastAPI runs them in worker threads: a slow model call does not block
other requests.
"""

from __future__ import annotations

import ipaddress
import json
import os
import secrets
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import urlsplit

import psycopg
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi import Path as PathParam
from fastapi.responses import JSONResponse

from emberwatch import checks, db, demo, tracing
from emberwatch.agent.graph import ToolCallError
from emberwatch.agent.investigate import Investigation, Investigator
from emberwatch.api import answers
from emberwatch.api.logs import EXAMPLES, Logs
from emberwatch.api.models import AskRequest, FixRequest, InvestigateRequest, LiveRequest
from emberwatch.api.timeline import timeline
from emberwatch.config import Settings, load_settings, number
from emberwatch.kubernetes import KubectlError
from emberwatch.logs.timestamps import parse_timestamp
from emberwatch.mcp_server import log_checks, tools
from emberwatch.memory import IncidentMemory
from emberwatch.pipeline.analysis import read_lines
from emberwatch.pipeline.lines import LogPipeline
from emberwatch.pipeline.lines import Settings as LineSettings
from emberwatch.report import incident_report
from emberwatch.sources import IndexedSource, SourceCache
from emberwatch.state import project_path

RESULTS = project_path("evals/results.json")
InvestigatorFactory = Callable[[Settings, SourceCache], Investigator]
UNPACKED = 5  # a .gz may unpack to this many times the upload limit
Number = Annotated[int, PathParam(ge=1, le=2**31 - 1)]


def create_app(
    settings: Settings | None = None, *, investigator: InvestigatorFactory | None = None
) -> FastAPI:
    s = settings or load_settings()
    make = investigator or (lambda settings, cache: Investigator(settings, logs=cache))
    logs = Logs(s)
    views = tracing.Views()
    token = os.getenv("API_TOKEN", "").strip()
    max_bytes = number("UPLOAD_MAX_MB", "200") * 1024 * 1024

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        logs.close()
        tracing.flush()

    app = FastAPI(
        title="Emberwatch API", description=__doc__, version="0.1.0", lifespan=lifespan
    )  # fmt: skip

    @app.middleware("http")
    async def same_site_only(request: Request, call_next: Any) -> Any:
        """Other websites open in the browser must not be able to use a service on this
        machine; a browser names the site a request comes from. A site can also point its own
        name at this machine, so without a token only names without a dot (localhost) and
        addresses are answered."""
        origin, host = request.headers.get("origin"), request.headers.get("host", "")
        if origin and urlsplit(origin).netloc != host:
            return JSONResponse(status_code=403, content={"detail": "request from another site"})
        if token:
            given = request.headers.get("authorization", "")
            if not secrets.compare_digest(given.encode(), f"Bearer {token}".encode()):
                detail = "send the header Authorization: Bearer <API_TOKEN>"
                return JSONResponse(status_code=401, content={"detail": detail})
        elif _is_domain(urlsplit(f"//{host}").hostname or ""):
            return JSONResponse(status_code=403, content={"detail": f"unknown host {host}"})
        return await call_next(request)

    def answer_with(status: int, *kinds: type[Exception]) -> None:
        def handler(request: Request, exc: Exception) -> JSONResponse:
            return JSONResponse(status_code=status, content={"detail": str(exc)})

        for kind in kinds:
            app.add_exception_handler(kind, handler)

    answer_with(404, LookupError, db.NotBuilt)  # LookupError includes tools.NotFound
    answer_with(422, ValueError, psycopg.DataError, ToolCallError)
    answer_with(503, psycopg.OperationalError, KubectlError)
    answer_with(503, OSError)  # a full disk, a file that is locked
    answer_with(504, psycopg.errors.QueryCanceled)

    @app.get("/health", tags=["service"])
    def health() -> dict[str, Any]:
        """Same checks as emberwatch check."""
        results = {
            "postgres": checks.check_postgres(s),
            "reader": checks.check_reader(s),
            "ollama": checks.check_ollama(s),
        }
        return {
            "ok": all(ok for ok, _ in results.values()),
            "services": {k: {"ok": ok, "detail": msg} for k, (ok, msg) in results.items()},
        }

    # --- logs --------------------------------------------------------------------------

    @app.get("/logs", tags=["logs"])
    def list_logs() -> list[dict[str, Any]]:
        return logs.list()

    @app.post("/logs", tags=["logs"], status_code=201)
    async def upload(request: Request, name: str = Query(max_length=200)) -> dict[str, str]:
        from anyio.to_thread import run_sync

        name = Path(name.replace("\\", "/")).name or "log"
        with logs.new_file(name) as path:
            size = 0
            with path.open("wb") as fh:
                async for chunk in request.stream():
                    size += len(chunk)
                    if size > max_bytes:
                        raise HTTPException(
                            413, f"larger than {max_bytes // 1024**2} MB (UPLOAD_MAX_MB)"
                        )
                    fh.write(chunk)
            try:
                log_id = await run_sync(logs.add_upload, path, name, UNPACKED * max_bytes)
                return {"id": log_id, "name": name}
            except (OSError, EOFError) as exc:  # not a gzip file, or a cut-off one
                raise HTTPException(422, f"the file cannot be read: {exc}") from exc

    @app.get("/logs/{log_id}", tags=["logs"])
    def overview(log_id: str) -> dict[str, Any]:
        source = logs.get(log_id)
        live = logs.live(log_id)
        return log_checks.log_overview(source) | {
            "id": log_id,
            "format": source.format,
            "live": live.state() if live else None,
        }

    @app.get("/logs/{log_id}/timeline", tags=["logs"])
    def get_timeline(log_id: str, points: int = Query(200, ge=10, le=2000)) -> dict[str, Any]:
        return timeline(logs.get(log_id), points)

    @app.get("/logs/{log_id}/incidents", tags=["logs"])
    def list_incidents(log_id: str, limit: int = Query(20, ge=1, le=500)) -> dict[str, Any]:
        source = logs.get(log_id)
        return {
            "total": len(source.incidents),
            "incidents": [
                log_checks.brief(source, i) | {"layers": source.errors_by_layer(i.errors)}
                for i in source.incidents[:limit]
            ],
        }

    @app.get("/logs/{log_id}/incidents/{number}", tags=["logs"])
    def get_incident(log_id: str, number: Number) -> dict[str, Any]:
        source = logs.get(log_id)
        found = log_checks.get_incident(source, number)
        views.event("look at an incident", {"log": source.name, "incident": number}, found)
        return found | {"affected": source.affected(source.incident(number)).__dict__}

    @app.get("/logs/{log_id}/incidents/{number}/around", tags=["logs"])
    def around(log_id: str, number: Number) -> list[dict[str, Any]]:
        return log_checks.lines_around(logs.get(log_id), number)

    @app.get("/logs/{log_id}/lines", tags=["logs"])
    def lines(
        log_id: str,
        text: str | None = Query(None, max_length=500),
        incident: int | None = Query(None, ge=1, le=2**31 - 1),
        errors_only: bool = False,
        newest: bool = False,
        limit: int = Query(50, ge=1, le=500),
        one_in: int = Query(1, ge=1, le=1_000_000, description="10 = a random tenth"),
    ) -> list[dict[str, Any]]:
        source = logs.get(log_id)
        span = log_checks.span(source.incident(incident)) if incident else {}
        found = source.lines(
            text=text, errors_only=errors_only, newest=newest, limit=limit, one_in=one_in, **span
        )  # fmt: skip
        if text:
            views.event("search", {"log": source.name, "text": text}, {"lines_found": len(found)})
        return found

    @app.get("/logs/{log_id}/patterns", tags=["logs"])
    def patterns(log_id: str, limit: int = Query(100, ge=1, le=1000)) -> list[dict[str, Any]]:
        """Every message pattern, the most frequent first."""
        found = sorted(logs.get(log_id).patterns.values(), key=lambda p: -p.count)
        return [
            {"lines": p.count, "error lines": p.n_errors, "level": p.level, "layer": p.layer,
             "pattern": p.template}
            for p in found[:limit]
        ]  # fmt: skip

    @app.get("/logs/{log_id}/steps/{line_no}", tags=["logs"])
    def steps(log_id: str, line_no: Number) -> dict[str, Any]:
        """What the pipeline makes of one line of an example log."""
        source = logs.get(log_id)
        if log_id not in EXAMPLES or not isinstance(source, IndexedSource):
            raise ValueError("only the example logs show their raw lines")
        raw = next((ln for n, ln in enumerate(read_lines(source.path), 1) if n == line_no), None)
        reader = LogPipeline(LineSettings(source.format, generic=True))
        rec = reader.parse(line_no, raw) if raw is not None else None
        [found] = source.lines(first_line=line_no, last_line=line_no, limit=1) or [None]
        if rec is None or found is None:
            raise tools.NotFound(f"line {line_no} does not exist or is empty")
        ts = parse_timestamp(rec)
        return {
            "raw": raw, "ts": str(ts) if ts else None, "level": rec.level,
            "component": rec.component, "layer": found["layer"], "message": rec.content,
            "masked": found["text"], "pattern_id": found["pattern_id"],
            "pattern": source.patterns[found["pattern_id"]].template,
            "n_like_it": source.patterns[found["pattern_id"]].count,
        }  # fmt: skip

    @app.get("/logs/{log_id}/compare", tags=["logs"])
    def compare(
        log_id: str,
        incident: int | None = Query(None, ge=1, le=2**31 - 1),
        at: str | None = Query(None, max_length=40),
        minutes: int = Query(60, ge=1, le=1440),
    ) -> dict[str, Any]:
        source = logs.get(log_id)
        found = log_checks.compare_before_after(source, incident, at, minutes)
        views.event("compare before and after", {"log": source.name, "incident": incident}, found)
        return found

    # --- the agent ---------------------------------------------------------------------

    @app.post("/logs/{log_id}/investigate", tags=["agent"])
    def investigate(log_id: str, body: InvestigateRequest) -> dict[str, Any]:
        cache, source = logs.frozen(log_id)
        result = make(s, cache).investigate(source.name, body.incident)
        out = _answer(result) | {"markdown": incident_report(source, result)}
        if result.model is None and (kept := answers.recorded(log_id, body.incident)):
            return kept | {"why_recorded": result.problems}
        return out

    @app.post("/logs/{log_id}/ask", tags=["agent"])
    def ask(log_id: str, body: AskRequest) -> dict[str, Any]:
        cache, source = logs.frozen(log_id)
        return _answer(make(s, cache).ask(source.name, body.question))

    @app.get("/logs/{log_id}/recorded/{number}", tags=["agent"])
    def recorded(log_id: str, number: Number) -> dict[str, Any]:
        """The recorded answer for an incident of an example log."""
        found = answers.recorded(log_id, number)
        if found is None:
            raise tools.NotFound("no recorded answer; make one with: emberwatch demo record")
        _record_playback(log_id, number, found)
        return found

    @app.post("/fixes", tags=["agent"])
    def fixed(body: FixRequest) -> dict[str, Any]:
        """Shown when the same problem comes back, in this log or another one."""
        try:
            entry = IncidentMemory().set_fix(body.problem_id, body.text)
        except KeyError as exc:
            raise tools.NotFound(f"no remembered problem {body.problem_id}") from exc
        tracing.event("note a fix", {"fix": body.text}, entry["pattern"])
        return {"pattern": entry["pattern"], "fix": entry["fix"]}

    # --- live logs ---------------------------------------------------------------------

    @app.post("/live", tags=["live"], status_code=201)
    def start_live(body: LiveRequest) -> dict[str, str]:
        return {"id": logs.start_live(body.kind, body.target)}

    @app.delete("/live/{log_id}", tags=["live"])
    def stop_live(log_id: str) -> dict[str, str]:
        """Stops following it; what came in so far can still be looked at."""
        logs.stop_live(log_id)
        return {"stopped": log_id}

    @app.get("/demo/faults", tags=["live"])
    def faults() -> list[dict[str, Any]]:
        return [
            {"name": f.name, "label": f.name.replace("-", " ").capitalize(), "title": f.title,
             "expect": f.expect,
             "command": f"kubectl {' '.join(f.change)} -n {demo.NAMESPACE}"}
            for f in demo.FAULTS.values()
        ]  # fmt: skip

    @app.post("/demo/faults/{name}", tags=["live"])
    def start_fault(name: str) -> dict[str, str]:
        started = {"started": demo.break_shop(name).title}
        tracing.event("break the demo shop", {"fault": name}, started)
        return started

    @app.post("/demo/repair", tags=["live"])
    def repair() -> dict[str, str]:
        demo.repair_shop()
        tracing.event("repair the demo shop", {})
        return {"repaired": demo.NAMESPACE}

    @app.get("/results", tags=["service"])
    def results() -> dict[str, Any]:
        if not RESULTS.is_file():
            raise tools.NotFound(f"{RESULTS} not found; start the API in the project folder")
        return json.loads(RESULTS.read_text(encoding="utf-8"))

    return app


def _record_playback(log_id: str, number: int, answer: dict[str, Any]) -> None:
    """The demo plays an answer that a model gave earlier: the same steps, marked as recorded."""
    about = {"log": log_id, "incident": number}
    kept = {"model": answer.get("model"), "recorded": answer.get("recorded")}
    with tracing.step("play a recorded answer", "agent", input=about, metadata=kept) as step:
        for c in answer.get("checks", []):
            with tracing.step(c["check"], "tool", input=c["args"], output=c["text"], metadata=kept):
                pass
        step.update(output=answer.get("report"))


def _is_domain(host: str) -> bool:
    if "." not in host:
        return False
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return True
    return False


def _answer(result: Investigation) -> dict[str, Any]:
    """The parts of an investigation a page shows; the full evidence is in the checks."""
    return {
        "incident": result.incident,
        "question": result.question,
        "report": result.report.model_dump(),
        "model": result.model,
        "problem_id": result.problem_id,
        "seconds": result.seconds,
        "runbooks": result.runbook_ids,
        "checks": [
            {"id": e.id, "check": e.check, "args": e.args, "why": e.why, "by": e.chosen_by,
             "ok": e.ok, "text": e.text, "used": e.id in result.report.evidence}
            for e in result.evidence
        ],
        "withheld": result.injection_flags,
        "masked_values": result.masked_values,
        "notes": [*result.problems, *result.warnings],
    }  # fmt: skip
