"""Home: what the product is and what it gives you. How it works is shown on the other pages,
and results are only there too. Needs no API."""

from __future__ import annotations

import base64
from functools import cache
from pathlib import Path

import streamlit as st

from emberwatch.dashboard import ui

PHOTO = Path(__file__).with_name("images") / "charts-on-a-tablet.jpg"
PHOTO_ALT = "Two people at a wooden table, one of them pointing at a chart on a tablet"
# https://commons.wikimedia.org/wiki/File:Business_man_with_graph_chart_on_iPad.jpg (CC0), cropped.
PHOTO_CREDIT = "Photo: PxHere, CC0."
GIVES = (
    ("coral", "notifications_active", "Incidents instead of noise",
     "Thousands of error lines become a short list of incidents, ranked from critical to low."),
    ("mint", "fact_check", "A cause you can check",
     "Each report names the likely cause, how sure it is, the log lines behind it and what to "
     "do next."),
    ("sky", "forum", "Answers to your questions",
     "Ask “which errors came first?” and get an answer from your own log."),
    ("orchid", "history", "Memory for problems",
     "A problem that comes back is recognised, together with your note on what fixed it."),
    ("sun", "send", "Alerts where you work",
     "New incidents of a live log can be sent to Slack or Discord."),
    ("mint", "shield_lock", "Careful with your logs",
     "Passwords, addresses and ids are masked before a model sees a line, and the agent can "
     "only read."),
)  # fmt: skip
LAYERS = (
    ("sky", "language", "Web server", "nginx, Apache"),
    ("mint", "deployed_code", "Application", "your own services"),
    ("orchid", "database", "Database and storage", "PostgreSQL, HDFS"),
    ("sun", "hub", "Cluster", "Kubernetes events"),
    ("mint", "terminal", "System", "Linux, kubelet, containerd"),
    ("coral", "memory", "Hardware", "BlueGene/L link cards"),
)
SOURCES = (
    "Kubernetes", "Docker", "nginx", "Apache", "PostgreSQL", "Linux", "Python", "Java",
    "JSON lines", "HDFS", "Plain text",
)  # fmt: skip
PAGES = (
    ("bgl", "coral", "BGL demo", "Real failures of a supercomputer. Play a guided run, or look "
     "for the incidents yourself."),
    ("live", "mint", "Live logs", "Follow a Kubernetes cluster, or open a log of your own and "
     "let the agent look at it."),
    ("hdfs", "sky", "HDFS", "Eleven million lines of a storage cluster, and how the faulty data "
     "blocks are found."),
)  # fmt: skip


@cache
def _photo() -> str:
    data = base64.b64encode(PHOTO.read_bytes()).decode()
    return f'<img class="la-photo" src="data:image/jpeg;base64,{data}" alt="{PHOTO_ALT}">'


def _link(name: str, label: str) -> None:
    from emberwatch.dashboard import pages

    render_page, title, icon = pages.BY_NAME[name]
    st.page_link(st.Page(render_page, title=title, url_path=name), label=label, icon=icon)


def render() -> None:
    left, right = st.columns([11, 10], gap="large", vertical_alignment="center")
    with left:
        st.title("Find out what broke, without reading a million log lines")
        ui.lead(
            "Emberwatch reads the logs of your systems, picks out the incidents and explains the "
            "likely cause of each one, with the lines that show it."
        )
        with st.container(horizontal=True, key="go"):
            with st.container(key="go_main", width="content"):
                _link("bgl", "Watch the demo")
            _link("live", "Try your own log")
    with right:
        st.markdown(_photo(), unsafe_allow_html=True)
        st.caption(PHOTO_CREDIT)

    st.header("What you get")
    ui.cards([ui.card(title, text, color, icon) for color, icon, title, text in GIVES], least=19)

    st.header("From the web server down to the hardware")
    ui.lead(
        "Every line is labelled with the layer it comes from. A stopped database also shows as "
        "errors in the application and the web server, and Emberwatch puts them into one incident."
    )
    ui.cards([ui.card(title, text, color, icon) for color, icon, title, text in LAYERS], least=10)

    st.header("Works with the logs you already have")
    ui.lead(
        "Nothing is installed on the systems you watch. Use it here in the browser, in the "
        "terminal, or in VS Code, Cursor and Claude Code."
    )
    ui.chips(SOURCES)

    st.header("See it for yourself")
    for column, (name, color, title, text) in zip(st.columns(3), PAGES, strict=True):
        with column, st.container(key=f"card_{color}_{name}", height="stretch"):
            st.markdown(
                f'<div class="la-title">{title}</div><div class="la-about">{text}</div>',
                unsafe_allow_html=True,
            )
            _link(name, f"Open {title}")
