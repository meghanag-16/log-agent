"""Health checks for the local services.

Run with:  uv run --env-file .env log-agent-check
Checks PostgreSQL + pgvector, Ollama (and that both models are pulled),
and Redpanda only if it was started with the "stream" profile.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

import psycopg

from log_agent.config import Settings, load_settings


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
        return True, "not set up (optional: set READONLY_PASSWORD, run log-agent-guard reader-role)"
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


def check_redpanda(s: Settings) -> tuple[bool, str]:
    try:
        with urllib.request.urlopen(f"{s.redpanda_admin_url}/v1/status/ready", timeout=5) as r:
            return r.status == 200, "ready"
    except (urllib.error.URLError, TimeoutError, OSError):
        return True, "not running (optional, start with: docker compose --profile stream up -d)"


def main() -> int:
    s = load_settings()
    results = {
        "postgres": check_postgres(s),
        "reader": check_reader(s),
        "ollama": check_ollama(s),
        "redpanda": check_redpanda(s),
    }
    for name, (ok, msg) in results.items():
        print(f"[{'OK' if ok else 'FAIL'}] {name}: {msg}")
    return 0 if all(ok for ok, _ in results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
