"""Start the API:  uv run emberwatch api

Listens on API_HOST:API_PORT (default 127.0.0.1:8000, this machine only). Interactive
documentation of every endpoint: http://127.0.0.1:8000/docs. With API_TOKEN set, every request
has to send it; API_HOST can then open the service to other machines. Put a proxy with HTTPS
in front of it there.
"""

from __future__ import annotations

import argparse
import os
import sys

import uvicorn

from emberwatch.api.app import create_app
from emberwatch.config import number
from emberwatch.state import load_config_env


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(
        prog="emberwatch api", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    ).parse_args(argv)
    load_config_env()
    host = os.getenv("API_HOST", "127.0.0.1")
    port = number("API_PORT", "8000")
    if host not in ("127.0.0.1", "localhost", "::1") and not os.getenv("API_TOKEN", "").strip():
        raise ValueError(
            f"API_HOST={host} opens the logs to the network; set API_TOKEN to a long random "
            "text first, which every request then has to send"
        )
    uvicorn.run(create_app(), host=host, port=port, log_level="info")
    return 0


if __name__ == "__main__":
    sys.exit(main())
