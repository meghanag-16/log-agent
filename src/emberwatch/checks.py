"""Health checks for the local services.

Run with:  uv run emberwatch check
Checks PostgreSQL + pgvector, the reader role and Ollama (and that both models are pulled), and
whether the keys that are configured work: a wrong key would otherwise only show as a report
written by another model or by rules. What is not configured is optional and counts as fine.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from typing import Any

import httpx
import psycopg

from emberwatch import tracing
from emberwatch.alerts import load_webhook
from emberwatch.config import Settings, load_settings
from emberwatch.llm.providers import load_providers


def check_postgres(s: Settings) -> tuple[bool, str]:
    try:
        with psycopg.connect(s.database_url, connect_timeout=5) as conn:
            version = conn.execute("SHOW server_version").fetchone()[0]
            row = conn.execute(
                "SELECT extversion FROM pg_extension WHERE extname = 'vector'"
            ).fetchone()
    except psycopg.Error as exc:
        return False, f"cannot connect: {exc}"
    if row is None:
        return False, f"connected (PostgreSQL {version}) but pgvector extension is missing"
    return True, f"PostgreSQL {version}, pgvector {row[0]}"


def check_reader(s: Settings) -> tuple[bool, str]:
    """The SELECT-only role is optional; when it is configured it must be able to log in."""
    if not s.readonly_database_url:
        return (
            True,
            "not set up (optional: set READONLY_PASSWORD, run emberwatch guard reader-role)",
        )
    try:
        with psycopg.connect(s.readonly_database_url, connect_timeout=5) as conn:
            ro = conn.execute("SHOW default_transaction_read_only").fetchone()[0]
    except psycopg.Error as exc:
        return False, f"cannot log in as the reader: {exc}"
    return True, f"logs in, read-only by default: {ro}"


def _get_json(url: str, timeout: float = 5.0) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def check_ollama(s: Settings) -> tuple[bool, str]:
    try:
        tags = _get_json(f"{s.ollama_host}/api/tags")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return False, f"cannot reach {s.ollama_host}: {exc}"
    names = {m.get("name", "") for m in tags.get("models", [])}
    missing = [m for m in (s.llm_model, s.embed_model) if m not in names]
    if missing:
        return False, f"reachable, but models not pulled yet: {', '.join(missing)}"
    return True, f"models present: {s.llm_model}, {s.embed_model}"


def _answer(url: str, **options: Any) -> tuple[bool, str]:
    try:
        r = httpx.get(url, timeout=10, **options)
    except (httpx.HTTPError, httpx.InvalidURL) as exc:
        return False, f"cannot be reached: {type(exc).__name__}"
    if r.status_code in (401, 403):
        return False, f"the key is refused (HTTP {r.status_code})"
    return r.status_code < 400, "the key works" if r.status_code < 400 else f"HTTP {r.status_code}"


def check_models() -> dict[str, tuple[bool, str]]:
    """One free request per cloud provider with a key; none of them asks a model."""
    first = {p.group: p for p in load_providers().values() if p.cloud}
    out = {}
    for group, p in first.items():
        url = f"{p.base_url.rstrip('/')}/{'key' if group == 'openrouter' else 'models'}"
        out[group] = _answer(url, headers={"Authorization": f"Bearer {p.api_key}"})
    return out or {"cloud models": (True, "no key (optional: emberwatch setup)")}


def check_recording(sender: str = "emberwatch check") -> dict[str, tuple[bool, str]]:
    """Langfuse and Confident AI: whether each takes a test entry, named after the sender."""
    off = True, "off, no key (optional: emberwatch setup)"
    out = {"Langfuse": off, "Confident AI": off}
    if bool(os.getenv("LANGFUSE_PUBLIC_KEY")) != bool(os.getenv("LANGFUSE_SECRET_KEY")):
        out["Langfuse"] = False, "needs both LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY"
    return out | tracing.send_test(sender)


def check_alerts() -> tuple[bool, str]:
    try:
        hook = load_webhook()
    except ValueError as exc:
        return False, str(exc)
    if hook is None:
        return True, "no webhook (optional: emberwatch setup)"
    return True, f"from {hook.min_severity} severity up; emberwatch alert-test sends a message"


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(prog="emberwatch check", description=__doc__).parse_args(argv)
    s = load_settings()
    results = {
        "postgres": check_postgres(s),
        "reader": check_reader(s),
        "ollama": check_ollama(s),
        **check_models(),
        **check_recording(),
        "alerts": check_alerts(),
    }
    for name, (ok, msg) in results.items():
        print(f"[{'OK' if ok else 'FAIL'}] {name}: {msg}")
    return 0 if all(ok for ok, _ in results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
