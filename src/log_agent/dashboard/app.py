"""Streamlit entry point. Start the dashboard with:  uv run log-agent-dashboard

One page: what the agent found in the loaded logs (see page.py). It reads everything from
the log-agent API (start it first: uv run --env-file .env log-agent-api).
"""

from __future__ import annotations

import streamlit as st

from log_agent.dashboard import page
from log_agent.dashboard.theme import CSS

st.set_page_config(page_title="log-agent", page_icon=":material/manage_search:", layout="wide")
st.markdown(CSS, unsafe_allow_html=True)
page.render()
