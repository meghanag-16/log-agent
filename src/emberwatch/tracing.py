"""Records what happens in Langfuse and in Confident AI: opened logs, searches, new incidents of
live logs, commands, and each step of the agent with its checks, model calls and answer.

Each service is on when its keys are set (~/.emberwatch/config.env or the environment). Both
take OpenTelemetry, so one recording goes to both. What is recorded is masked: it is what the
models see, and masked() goes over what a person typed. A problem with a service never stops
the work: steps are sent in the background, and the first failure is logged. `emberwatch check`
sends a test entry and tells whether it was accepted.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import Any

import httpx

log = logging.getLogger(__name__)
# Failed uploads are repeated in the background and would fill the terminal.
logging.getLogger("opentelemetry").setLevel(logging.CRITICAL)

LANGFUSE_REGIONS = tuple(
    f"https://{part}cloud.langfuse.com" for part in ("", "us.", "jp.")
)  # an account and its keys belong to one of them
LANGFUSE_TRACES = "/api/public/otel/v1/traces"
CONFIDENT_PAGE = "https://app.confident-ai.com"
CONFIDENT_TYPES = {"agent": "agent", "tool": "tool", "generation": "llm"}
BATCH = 32  # steps in one request; Confident AI takes 4 MB at most
SEND_SECONDS = 10
_lock = threading.Lock()
_recorders: dict[tuple[str, ...], Any] = {}  # settings: the OpenTelemetry provider


def _settings() -> tuple[str, ...]:
    names = ("LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY", "LANGFUSE_BASE_URL", "CONFIDENT_API_KEY",
             "CONFIDENT_OTEL_URL")  # fmt: skip
    return tuple(os.getenv(name, "").strip().rstrip("/") for name in names)


def enabled() -> bool:
    public, secret, _, confident, _ = _settings()
    return bool((public and secret) or confident)


def langfuse_url() -> str:
    """The address that takes the keys. Every region has its own accounts, so a key of the
    American one is refused at the default address."""
    public, secret, base, *_ = _settings()
    base = base or LANGFUSE_REGIONS[0]
    if base not in LANGFUSE_REGIONS:  # self-hosted
        return base
    for url in (base, *(u for u in LANGFUSE_REGIONS if u != base)):
        try:
            r = httpx.get(f"{url}/api/public/projects", auth=(public, secret), timeout=5)
        except httpx.HTTPError:
            break
        if r.status_code == 200:
            return url
        if r.status_code not in (401, 403):
            break
    return base


def _services() -> dict[str, tuple[str, dict[str, str]]]:
    """Address and headers of each service with keys."""
    import base64

    public, secret, _, confident, confident_url = _settings()
    out = {}
    if public and secret:
        login = base64.b64encode(f"{public}:{secret}".encode()).decode()
        headers = {"Authorization": f"Basic {login}", "x-langfuse-ingestion-version": "4"}
        out["Langfuse"] = (f"{langfuse_url()}{LANGFUSE_TRACES}", headers)
    if confident:
        part = "eu." if confident.startswith("confident_eu_") else ""
        base = confident_url or f"https://{part}otel.confident-ai.com"
        out["Confident AI"] = (f"{base}/v1/traces", {"x-confident-api-key": confident})
    return out


class _Sender:
    """An OpenTelemetry exporter that tells the first failure, and why it failed."""

    def __init__(self, name: str, url: str, headers: dict[str, str]) -> None:
        import requests
        from opentelemetry.exporter.otlp.proto.http import Compression
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        self.name = name
        self.problem = ""
        self._status: int | None = None
        session = requests.Session()
        session.hooks["response"].append(self._answered)
        self._exporter = OTLPSpanExporter(
            url, headers=headers, timeout=SEND_SECONDS, compression=Compression.Gzip,
            session=session,
        )  # fmt: skip

    def _answered(self, response: Any, *_: Any, **__: Any) -> None:
        self._status = response.status_code

    def export(self, spans: Sequence[Any]) -> Any:
        from opentelemetry.sdk.trace.export import SpanExportResult

        self._status = None
        result = self._exporter.export(spans)
        before, self.problem = self.problem, ""
        if result is not SpanExportResult.SUCCESS:
            self.problem = {
                None: "cannot be reached", 401: "the key is refused (HTTP 401)",
                403: "the key is refused (HTTP 403)",
                429: "the free limit is used up (HTTP 429)",
            }.get(self._status, f"HTTP {self._status}")  # fmt: skip
            if self.problem != before:
                log.warning("%s records nothing: %s", self.name, self.problem)
        return result

    def shutdown(self) -> None:
        self._exporter.shutdown()

    def force_flush(self, timeout_millis: int = 0) -> bool:
        return True


def _provider(senders: list[_Sender], at_once: bool = False) -> Any:
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor

    # Of its own and not the global one, so that no other library records anything here.
    provider = TracerProvider(resource=Resource({"service.name": "emberwatch"}))
    for sender in senders:
        provider.add_span_processor(
            SimpleSpanProcessor(sender) if at_once
            else BatchSpanProcessor(sender, schedule_delay_millis=1000, max_export_batch_size=BATCH)
        )  # fmt: skip
    return provider


def _recorder() -> Any:
    settings = _settings()
    with _lock:
        if settings not in _recorders:
            _recorders[settings] = _provider([_Sender(n, *to) for n, to in _services().items()])
        return _recorders[settings]


def send_test(name: str) -> dict[str, tuple[bool, str]]:
    """Sends one entry to each service with keys, and tells what it answered."""
    out = {}
    for service, to in _services().items() if enabled() else ():
        sender = _Sender(service, *to)
        provider = _provider([sender], at_once=True)
        with provider.get_tracer("emberwatch").start_as_current_span(name) as span:
            Step(span, root=name).update(input="test entry", output="arrived")
        # Where a person looks: the address that takes the entries shows nothing in a browser.
        page = CONFIDENT_PAGE if service == "Confident AI" else to[0].removesuffix(LANGFUSE_TRACES)
        out[service] = (not sender.problem, sender.problem or f"records everything, see {page}")
    return out


class Step:
    """One recorded step; update() does nothing when nothing is recorded."""

    def __init__(self, span: Any = None, kind: str = "span", root: str = "") -> None:
        self._span = span
        self._root = root  # the name, on the first step: it also describes the whole trace
        if span is None:
            return
        span.set_attribute("langfuse.observation.type", kind)
        if kind in CONFIDENT_TYPES:
            span.set_attribute("confident.span.type", CONFIDENT_TYPES[kind])
        if root:
            span.set_attributes({"langfuse.trace.name": root, "confident.trace.name": root})

    def update(
        self,
        *,
        input: Any = None,  # noqa: A002  both services call it so
        output: Any = None,
        metadata: dict[str, Any] | None = None,
        model: str | None = None,
        tokens: int | None = None,
        error: str | None = None,
    ) -> None:
        if self._span is None:
            return
        found = {}
        for key, value in (("input", input), ("output", output), ("metadata", metadata)):
            if value is None:
                continue
            as_json = json.dumps(value, default=str, ensure_ascii=False)
            found[f"langfuse.observation.{key}"] = value if isinstance(value, str) else as_json
            found[f"confident.span.{key}"] = as_json
            if self._root:
                found[f"confident.trace.{key}"] = as_json
        if model:
            found |= {"langfuse.observation.model.name": model, "gen_ai.request.model": model}
        if tokens is not None:
            found["langfuse.observation.usage_details"] = json.dumps({"total": tokens})
        if error:
            from opentelemetry.trace import Status, StatusCode

            found |= {"langfuse.observation.level": "ERROR",
                      "langfuse.observation.status_message": error}  # fmt: skip
            self._span.set_status(Status(StatusCode.ERROR, error))
        self._span.set_attributes(found)


@contextmanager
def step(name: str, kind: str = "span", **fields: Any) -> Iterator[Step]:
    """A step inside the current one, with the fields of Step.update. kind is agent, tool,
    generation (a model call) or span."""
    if not enabled():
        yield Step()
        return
    try:
        from opentelemetry import trace

        inside = trace.get_current_span().get_span_context().is_valid
        recording = (
            _recorder()
            .get_tracer("emberwatch")
            .start_as_current_span(name, record_exception=False, set_status_on_exception=False)
        )
    except Exception as exc:  # whatever is wrong there, the work goes on
        log.warning("nothing is recorded: %s: %s", type(exc).__name__, exc)
        yield Step()
        return
    with recording as span:
        if kind == "tool":
            span.set_attribute("gen_ai.tool.name", name)
        current = Step(span, kind, "" if inside else name)
        current.update(**fields)
        try:
            yield current
        except Exception as exc:
            current.update(error=type(exc).__name__)  # its text can hold unmasked values
            raise


def masked(value: Any) -> Any:
    """Without secrets and personal values, like everything a model sees."""
    from emberwatch.masking.presidio_masker import mask_for_model  # slow to import

    if isinstance(value, dict):
        return {k: masked(v) for k, v in value.items()}
    if isinstance(value, list):
        return [masked(v) for v in value]
    return mask_for_model(value) if isinstance(value, str) else value


def event(name: str, about: dict[str, Any], output: Callable[[], Any] | Any = None) -> None:
    """Something that happened, as a step without a length. Both parts are masked
    here; `output` may be a function, which is only called when recording is on."""
    if not enabled():
        return
    try:
        result = output() if callable(output) else output
        with step(name, input=masked(about), output=masked(result)):
            pass
    except Exception as exc:  # the record must not cost the work itself
        log.warning("%s was not recorded: %s: %s", name, type(exc).__name__, exc)


class Views:
    """What a person looks at. A page asks for the same thing again and again, which counts
    as one look within five minutes."""

    def __init__(self, seconds: float = 300) -> None:
        self._seconds = seconds
        self._seen: dict[str, float] = {}

    def event(self, name: str, about: dict[str, Any], output: Any = None) -> None:
        if not enabled():
            return
        now, key = time.monotonic(), f"{name} {about}"
        self._seen = {k: at for k, at in self._seen.items() if now - at < self._seconds}
        if key not in self._seen:
            self._seen[key] = now
            event(name, about, output)


def flush() -> None:
    """Send what is left; a command ends before the background sender would."""
    for provider in [*_recorders.values()]:
        provider.force_flush(SEND_SECONDS * 1000)
