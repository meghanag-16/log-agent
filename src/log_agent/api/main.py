"""Start the API:  uv run --env-file .env log-agent-api

Listens on API_HOST:API_PORT (default 127.0.0.1:8000, this machine only). Interactive
documentation of every endpoint: http://127.0.0.1:8000/docs. Run it from the project
folder: the runbooks, the retrieval eval set and the dbt results are read from there.
"""

from __future__ import annotations

import os
import sys

import uvicorn

from log_agent.api.app import create_app
from log_agent.state import load_config_env


def main() -> int:
    load_config_env()
    host = os.getenv("API_HOST", "127.0.0.1")
    port = int(os.getenv("API_PORT", "8000"))
    uvicorn.run(create_app(), host=host, port=port, log_level="info")
    return 0


if __name__ == "__main__":
    sys.exit(main())
