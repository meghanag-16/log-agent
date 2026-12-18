"""Settings read from environment variables.

Values come from the .env file when commands are run with
`uv run --env-file .env ...`. Defaults match docker-compose.yml.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from urllib.parse import quote


@dataclass(frozen=True)
class Settings:
    database_url: str
    ollama_host: str
    llm_model: str
    embed_model: str
    redpanda_brokers: str
    redpanda_admin_url: str
    raw_schema: str = "raw"
    stream_topic: str = "hdfs-logs"
    dbt_schema: str = "analytics"
    detection_schema: str = "detection"
    diff_schema: str = "deploy_diff"
    agent_schema: str = "agent"
    # Guardrails. readonly_database_url belongs to a role that can only run SELECT
    # (created by `log-agent-guard reader-role`); None means it has not been set up yet,
    # and read-only access then falls back to read-only transactions on the main role.
    readonly_database_url: str | None = None
    readonly_user: str = "logagent_reader"
    llm_timeout_s: float = 180.0
    embed_timeout_s: float = 60.0
    tool_timeout_s: float = 60.0
    db_statement_timeout_ms: int = 30_000
    llm_max_retries: int = 1
    explanation_cache: bool = True
    llm_num_ctx: int = 8192  # model context window in tokens, sent with every call
    llm_retry_temperature: float = 0.3  # a retry with temperature 0 would repeat the answer
    llm_retry_think: bool = False  # let qwen3 reason before a retry (slower on a CPU)
    retrieval_mode: str = "hybrid"  # vector, keyword or hybrid (runbook search)

    @property
    def reader_url(self) -> str:
        """URL for every read-only use: the SELECT-only role when it is configured."""
        return self.readonly_database_url or self.database_url


def _url(user: str, password: str, host: str, port: str, db: str) -> str:
    # Percent-encode user and password so characters such as @ : / # in a password
    # do not break the URL (an unencoded @ would be read as the start of the host).
    return f"postgresql://{quote(user, safe='')}:{quote(password, safe='')}@{host}:{port}/{db}"


def _flag(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None or not value.strip():
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def load_settings() -> Settings:
    user = os.getenv("POSTGRES_USER", "logagent")
    password = os.getenv("POSTGRES_PASSWORD", "logagent")
    db = os.getenv("POSTGRES_DB", "logagent")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5433")
    default_url = _url(user, password, host, port, db)
    reader = os.getenv("READONLY_USER", "logagent_reader")
    reader_password = os.getenv("READONLY_PASSWORD", "")
    reader_url = os.getenv("READONLY_DATABASE_URL") or (
        _url(reader, reader_password, host, port, db) if reader_password else None
    )
    return Settings(
        database_url=os.getenv("DATABASE_URL", default_url),
        ollama_host=os.getenv("OLLAMA_HOST", "http://localhost:11434").rstrip("/"),
        llm_model=os.getenv("LLM_MODEL", "qwen3:1.7b"),
        embed_model=os.getenv("EMBED_MODEL", "qwen3-embedding:0.6b"),
        redpanda_brokers=os.getenv("REDPANDA_BROKERS", "localhost:19092"),
        redpanda_admin_url=os.getenv("REDPANDA_ADMIN_URL", "http://localhost:19644").rstrip("/"),
        raw_schema=os.getenv("RAW_SCHEMA", "raw"),
        stream_topic=os.getenv("STREAM_TOPIC", "hdfs-logs"),
        dbt_schema=os.getenv("DBT_SCHEMA", "analytics"),
        detection_schema=os.getenv("DETECTION_SCHEMA", "detection"),
        diff_schema=os.getenv("DIFF_SCHEMA", "deploy_diff"),
        agent_schema=os.getenv("AGENT_SCHEMA", "agent"),
        readonly_database_url=reader_url,
        readonly_user=reader,
        llm_timeout_s=float(os.getenv("LLM_TIMEOUT_SECONDS", "180")),
        embed_timeout_s=float(os.getenv("EMBED_TIMEOUT_SECONDS", "60")),
        tool_timeout_s=float(os.getenv("TOOL_TIMEOUT_SECONDS", "60")),
        db_statement_timeout_ms=int(os.getenv("DB_STATEMENT_TIMEOUT_MS", "30000")),
        llm_max_retries=int(os.getenv("LLM_MAX_RETRIES", "1")),
        explanation_cache=_flag("EXPLANATION_CACHE", True),
        llm_num_ctx=int(os.getenv("LLM_NUM_CTX", "8192")),
        llm_retry_temperature=float(os.getenv("LLM_RETRY_TEMPERATURE", "0.3")),
        llm_retry_think=_flag("LLM_RETRY_THINK", False),
        retrieval_mode=os.getenv("RETRIEVAL_MODE", "hybrid").strip().lower(),
    )
