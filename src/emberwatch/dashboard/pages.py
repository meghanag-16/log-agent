"""The pages of the dashboard and their order in the menu."""

from __future__ import annotations

import streamlit as st

from emberwatch.dashboard import bgl, hdfs, home, live

BY_NAME = {
    "home": (home.render, "Home", ":material/home:"),
    "hdfs": (hdfs.render, "HDFS", ":material/storage:"),
    "bgl": (bgl.render, "BGL demo", ":material/play_circle:"),
    "live": (live.render, "Live logs", ":material/stream:"),
}


def navigation() -> st.Page:
    return st.navigation(
        [
            st.Page(render, title=title, icon=icon, url_path=name, default=name == "home")
            for name, (render, title, icon) in BY_NAME.items()
        ],
        position="top",
    )
