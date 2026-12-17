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


def load_settings() -> Settings:
    user = os.getenv("POSTGRES_USER", "logagent")
    password = os.getenv("POSTGRES_PASSWORD", "logagent")
    db = os.getenv("POSTGRES_DB", "logagent")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5433")
    # Percent-encode user and password so characters such as @ : / # in a password
    # do not break the URL (an unencoded @ would be read as the start of the host).
    default_url = (
        f"postgresql://{quote(user, safe='')}:{quote(password, safe='')}@{host}:{port}/{db}"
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
    )
