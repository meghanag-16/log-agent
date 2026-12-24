"""Start the dashboard:  uv run log-agent-dashboard

Runs `streamlit run` on the dashboard app with the project's dark theme (theme.py), so no
.streamlit folder is needed. Extra arguments are passed to Streamlit, for example
--server.port 8502. API_URL says where the API runs (default http://127.0.0.1:8000).
"""

from __future__ import annotations

import sys
from pathlib import Path

from log_agent.dashboard.theme import theme_options

APP = Path(__file__).with_name("app.py")


def streamlit_args(extra: list[str]) -> list[str]:
    flags = []
    for key, value in theme_options().items():
        text = str(value).lower() if isinstance(value, bool) else str(value)
        flags.append(f"--{key}={text}")
    return [
        "streamlit",
        "run",
        str(APP),
        *flags,
        "--browser.gatherUsageStats=false",
        "--client.toolbarMode=viewer",
        *extra,
    ]


def main() -> int:
    from streamlit.web import cli

    sys.argv = streamlit_args(sys.argv[1:])
    return cli.main()


if __name__ == "__main__":
    sys.exit(main())
