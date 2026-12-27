"""Small building blocks of the dashboard pages."""

from __future__ import annotations

import html
import re
from collections.abc import Callable, Iterable
from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from emberwatch.dashboard import client
from emberwatch.dashboard.theme import ACCENT, ERROR, LINE, PANEL, SEVERITY, altair_config

__all__ = ["ERROR", "PANEL"]


def fetch(path: str, **params: Any) -> Any:
    """GET from the API; on failure show why (and what to run) instead of crashing."""
    try:
        return client.get(path, **params)
    except client.ApiError as exc:
        show_error(exc)
        return None


def show_error(exc: client.ApiError) -> None:
    if exc.status in (404, 422):
        st.info(exc.detail, icon=":material/info:")
    else:
        st.error(exc.detail, icon=":material/error:")


def action(fn: Callable[[], Any], spinner: str) -> Any:
    """Run a request from a button, with a spinner; returns the result or None."""
    with st.spinner(spinner):
        try:
            return fn()
        except client.ApiError as exc:
            show_error(exc)
            return None


def lead(text: str) -> None:
    """The sentence or two below a heading that say what the part is about."""
    st.markdown(f'<div class="la-lead">{html.escape(text)}</div>', unsafe_allow_html=True)


def card(title: str, text: str, color: str, icon: str = "", mark: str = "") -> str:
    """A glossy card. icon is the name of a Material symbol; mark is a short text in its place."""
    top = ""
    if icon or mark:
        kind = " la-symbol" if icon else ""
        top = f'<div class="la-icon{kind}" aria-hidden="true">{html.escape(icon or mark)}</div>'
    return (
        f'<div class="la-card la-{color}">{top}<div class="la-title">{html.escape(title)}</div>'
        f"<div>{html.escape(text)}</div></div>"
    )


def fact(value: str, text: str, color: str) -> str:
    """A card with a number of the log."""
    return (
        f'<div class="la-card la-{color}"><div class="la-value">{html.escape(value)}</div>'
        f"<div>{html.escape(text)}</div></div>"
    )


def cards(items: list[str], least: float = 16) -> None:
    """Cards side by side and equally high, as many in a row as fit; least is a width in rem."""
    st.markdown(
        f'<div class="la-grid" style="--least: {least}rem">{"".join(items)}</div>',
        unsafe_allow_html=True,
    )


def chips(names: Iterable[str]) -> None:
    found = "".join(f'<span class="la-chip">{html.escape(n)}</span>' for n in names)
    st.markdown(f'<div class="la-chips">{found}</div>', unsafe_allow_html=True)


def badge(severity: str) -> str:
    color = SEVERITY.get(severity, "sky")
    return f'<span class="la-badge la-{color}">{html.escape(severity)}</span>'


def incident(i: dict[str, Any], note: str = "", calm: bool = False) -> None:
    """One incident as a card. calm: it is over, so its card is no longer in a warning colour."""
    color = "mint" if calm else SEVERITY.get(i["severity"], "sky")
    parts = [
        i["start"][:16] if i["start"] else "",
        f"{i['n_errors']:,} error lines",
        ", ".join(i["layers"]),
    ]
    about = "".join(f"<span>{html.escape(p)}</span>" for p in parts if p)
    extra = f'<span class="la-key">{html.escape(note)}</span>' if note else ""
    message = " ".join((i["template"] or "unusual volume or mix of lines").split())[:200]
    st.markdown(
        f'<div class="la-card la-incident la-{color}"><div class="la-row">{badge(i["severity"])}'
        f'{about}{extra}</div><div class="la-mono">{html.escape(message)}</div></div>',
        unsafe_allow_html=True,
    )


def metrics(key: str, items: list[tuple[str, str | int, str]]) -> None:
    """Numbers in a row: label, value, accent."""
    for n, (column, (label, value, color)) in enumerate(
        zip(st.columns(len(items)), items, strict=True)
    ):
        with column.container(key=f"stat_{color}_{key}_{n}"):
            st.metric(label, value)


def footer() -> None:
    st.markdown(
        '<div class="la-foot"><b>Emberwatch</b> finds incidents in logs and explains them. A '
        "report can be wrong, so check the lines it cites.</div>",
        unsafe_allow_html=True,
    )


def plain(text: str) -> str:
    """Text of a model or a log inside Markdown, shown as it is: no links, pictures or tags."""
    return re.sub(r"([\\`*_\[\]<>$#~|:])", r"\\\1", text)


def num(x: float | int | None) -> str:
    return "-" if x is None else f"{x:,}"


# Streamlit needs one number for each side.
PADDING = {"left": 16, "right": 16, "top": 16, "bottom": 16}


def chart(c: alt.Chart | alt.LayerChart, height: int) -> None:
    c = c.properties(height=height, padding=PADDING).configure(**altair_config())
    st.altair_chart(c, width="stretch", theme=None)


def lines_table(lines: list[dict[str, Any]], height: int) -> None:
    if not lines:
        st.caption("No lines.")
        return
    table = pd.DataFrame(
        {
            "Line": [ln["line_no"] for ln in lines],
            "Time": [ln["ts"] for ln in lines],
            "Level": [ln["level"] for ln in lines],
            "Layer": [ln["layer"] for ln in lines],
            "Message (masked)": [ln["text"] for ln in lines],
        }
    )
    errors = [ln.get("is_error", False) for ln in lines]
    if any(errors):
        table = table.style.apply(
            lambda _: [f"color: {ERROR}" if e else "" for e in errors],
            subset=["Level", "Message (masked)"],
        )
    st.dataframe(
        table,
        hide_index=True, width="stretch", height=height,
        column_config={"Message (masked)": st.column_config.TextColumn(width="large")},
    )  # fmt: skip


def results(dataset: str) -> None:
    """The measured detection quality on a dataset: F1 as bars, everything as a table."""
    found = fetch("/results")
    if found is None:
        return
    r = found[dataset]
    df = pd.DataFrame(r["methods"])
    order = df.sort_values("f1", ascending=False)["method"].tolist()
    base = alt.Chart(df).encode(
        y=alt.Y("method:N", sort=order, title=None, axis=alt.Axis(labelLimit=260)),
        x=alt.X(
            "f1:Q",
            title="F1",
            scale=alt.Scale(domain=[0, 1]),
            axis=alt.Axis(tickCount=5, format=".1f"),
        ),
        tooltip=["method:N", "precision:Q", "recall:Q", "f1:Q"],
    )
    # The method in use stands out; the others are what it is compared with.
    main = [m["method"] for m in r["methods"] if m.get("main")]
    bars = base.mark_bar(height=16, cornerRadiusEnd=4).encode(
        color=alt.condition(
            alt.FieldOneOfPredicate("method", main), alt.value(ACCENT), alt.value(LINE)
        )
    )
    values = base.mark_text(align="left", dx=6).encode(text=alt.Text("f1:Q", format=".3f"))
    chart(bars + values, height=36 * len(df) + 30)
    st.dataframe(
        df[["method", "labels", "precision", "recall", "f1"]].rename(
            columns={"method": "Method", "labels": "Labels used", "precision": "Precision",
                     "recall": "Recall", "f1": "F1"}
        ),
        hide_index=True, width="stretch",
        column_config={
            k: st.column_config.NumberColumn(format="%.3f") for k in ("Precision", "Recall", "F1")
        },
    )  # fmt: skip
    st.caption(f"Measured on {r['about']}.")
