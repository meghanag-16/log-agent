"""Streamlit entry point. Start the dashboard with:  uv run emberwatch dashboard

Four pages: what the product is, HDFS_v1, a demo on BGL, and live logs. All data comes from
the Emberwatch API (start it first: uv run --env-file .env emberwatch api).
"""

from __future__ import annotations

import streamlit as st

from emberwatch.dashboard import pages, ui
from emberwatch.dashboard.theme import CSS, LOGO

st.set_page_config(page_title="Emberwatch", page_icon=":material/manage_search:", layout="wide")
st.markdown(CSS, unsafe_allow_html=True)
st.logo(LOGO, size="large")
pages.navigation().run()
ui.footer()
