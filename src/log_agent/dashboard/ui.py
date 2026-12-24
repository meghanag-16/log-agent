"""Small building blocks of the dashboard page."""

from __future__ import annotations

import html
from collections.abc import Callable
from typing import Any

import altair as alt
import streamlit as st

from log_agent.dashboard import client
from log_agent.dashboard.theme import ACCENT, MUTED, PANEL, TEXT, altair_config


def fetch(path: str, *, quiet: bool = False, **params: Any) -> Any:
    """GET from the API; on failure show why (and what to run) instead of crashing."""
    try:
        return client.get(path, **params)
    except client.ApiError as exc:
        if not quiet:
            show_error(exc)
        return None


def show_error(exc: client.ApiError) -> None:
    if exc.status == 404:
        st.info(f"Nothing to show yet: {exc.detail}", icon=":material/info:")
    else:
        st.error(f"Problem: {exc.detail}", icon=":material/error:")


def action(label: str, fn: Callable[[], Any], spinner: str) -> Any:
    """Run a POST from a button, with a spinner; returns the result or None."""
    with st.spinner(spinner):
        try:
            return fn()
        except client.ApiError as exc:
            show_error(exc)
            return None


def pills(items: list[str]) -> None:
    if items:
        st.markdown(
            "".join(f'<span class="la-pill">{html.escape(i)}</span>' for i in items),
            unsafe_allow_html=True,
        )


def pct(x: float | None, digits: int = 2) -> str:
    return "-" if x is None else f"{x * 100:.{digits}f}%"


def num(x: float | int | None) -> str:
    return "-" if x is None else f"{x:,}"


def chart(c: alt.Chart | alt.LayerChart | alt.VConcatChart, height: int | None = None) -> None:
    if height:
        c = c.properties(height=height)
    c = c.configure(**altair_config())
    st.altair_chart(c, width="stretch", theme=None)


__all__ = ["ACCENT", "MUTED", "PANEL", "TEXT"]
