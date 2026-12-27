"""One log on a page: its size, errors over time, incidents, the agent and a search. Used for
the examples, uploads and live logs."""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from emberwatch.dashboard import client, ui
from emberwatch.dashboard.theme import PALETTE, SEVERITY

SHOWN = 50  # incidents in the list
FITS = 80  # characters of a message that its row in the list shows


def show(log_id: str, key: str) -> None:
    with st.spinner("Reading the log..."):
        log = ui.fetch(f"/logs/{log_id}")
    if log is None:
        return
    metrics(log, key)
    timeline(log_id)
    explore(log_id, key)


def metrics(log: dict[str, Any], key: str) -> None:
    found = log["incidents_by_severity"]
    ui.metrics(
        key,
        [
            ("Lines", ui.num(log["n_lines"]), "sky"),
            ("Error lines", ui.num(log["n_errors"]), "coral"),
            ("Message patterns", ui.num(log["n_patterns"]), "orchid"),
            ("Incidents", ui.num(sum(found.values())), "sun"),
        ],
    )
    layers = ", ".join(f"{name} {n:,}" for name, n in log["errors_by_layer"].items())
    st.caption(f"{log['first_ts'] or ''} to {log['last_ts'] or ''}. Error lines by layer: "
               f"{layers or 'none'}")  # fmt: skip


def timeline(log_id: str, until: float = 1.0, height: int = 180, steps: int = 0) -> None:
    """until shows only the first part of the errors. A log with fewer steps than `steps` leaves
    room on the left, so that a live log of one minute is not one block."""
    data = ui.fetch(f"/logs/{log_id}/timeline", points=120)
    if not data or not data["points"]:
        return
    points = data["points"]
    timed = data["step_minutes"] is not None
    df = pd.DataFrame(points)
    df["shown"] = df["n_errors"].where(df.index < max(1, round(until * len(df))), 0)
    x = "start" if timed else "line"
    if timed:
        df["start"] = pd.to_datetime(df["start"])
        df["end"] = df["start"] + pd.Timedelta(minutes=data["step_minutes"])
        step = data["step_minutes"]
        title = f"errors per {step} min" if step < 60 else f"errors per {step // 60} h"
        first = min(df["start"].iloc[0], df["end"].iloc[-1] - steps * pd.Timedelta(minutes=step))
        span = alt.Scale(domain=[t.isoformat() for t in (first, df["end"].iloc[-1])])
        # The clock of the tables, 24 hours; by itself the axis has 12.
        midnight = "hours(datum.value) + minutes(datum.value) == 0"
        clock = f"timeFormat(datum.value, {midnight} ? '%b %d' : '%H:%M')"
        labels = alt.Axis(labelExpr=clock, labelOverlap=True)
        axis = {"x": alt.X("start:T", title=None, scale=span, axis=labels), "x2": "end:T"}
    else:
        df["end"] = df["line"].shift(-1).fillna(df["line"].iloc[-1] + 1)
        title = "error lines"
        axis = {"x": alt.X("line:Q", title="line number"), "x2": "end:Q"}
    chart = (
        alt.Chart(df)
        .mark_bar(color=ui.ERROR, stroke=ui.PANEL, strokeWidth=1)
        .encode(
            **axis,
            y2=alt.datum(0),
            y=alt.Y("shown:Q", title=title, axis=alt.Axis(tickCount=4, format=",d"),
                    scale=alt.Scale(domain=[0, max(1, int(df["n_errors"].max()))])),
            tooltip=[
                alt.Tooltip(f"{x}:T", format="%Y-%m-%d %H:%M", title="from")
                if timed else alt.Tooltip(f"{x}:Q", title="from line"),
                alt.Tooltip("n_errors:Q", format=",", title="error lines"),
                alt.Tooltip("n_lines:Q", format=",", title="all lines"),
            ],
        )
    )  # fmt: skip
    ui.chart(chart, height=height)


def explore(log_id: str, key: str) -> None:
    look, search, ask = st.tabs(["Incidents", "Search", "Ask the agent"])
    with look:
        _incidents(log_id, key)
    with search:
        _search(log_id, key)
    with ask:
        _ask(log_id, key)


def _incidents(log_id: str, key: str) -> None:
    found = ui.fetch(f"/logs/{log_id}/incidents", limit=SHOWN)
    if found is None:
        return
    items = found["incidents"]
    if not items:
        st.success("No incidents so far.", icon=":material/check_circle:")
        return
    layers = sorted({name for i in items for name in i["layers"]})
    if len(layers) > 1:
        only = st.pills("Only incidents with errors in", layers, key=f"{key}_layer")
        items = [i for i in items if only is None or only in i["layers"]]
    table = pd.DataFrame(
        {
            "No.": [i["incident"] for i in items],
            "Severity": [i["severity"] for i in items],
            "Start": [i["start"] or f"line {i['lines'][0]}" for i in items],
            "Error lines": [i["n_errors"] for i in items],
            "Layers": [", ".join(i["layers"]) for i in items],
            "Main message": [i["template"] or "unusual volume or mix of lines" for i in items],
        }
    )
    # The incidents of a live log change places as they grow, so the ticked one is remembered by
    # where it begins and not by its row.
    ids, kept = [_begin(i) for i in items], f"{key}_picked_{log_id}"
    before = st.session_state.get(kept)
    ticked = {"selection": {"rows": [ids.index(before)]}} if before in ids else None
    picked = st.dataframe(
        table.style.map(_severity_color, subset=["Severity"]),
        hide_index=True, width="stretch", height=min(300, 38 + 35 * len(items)),
        on_select="rerun", selection_mode="single-row", selection_default=ticked,
        key=f"{key}_table_{log_id}_{hash(tuple(ids))}",
        column_config={"Main message": st.column_config.TextColumn(width="large")},
    )  # fmt: skip
    if len(items) > 1:
        most = f"The {SHOWN} most severe of {found['total']:,}. " if found["total"] > SHOWN else ""
        st.caption(f"{most}Tick a row to see that incident below.")
    rows = picked["selection"]["rows"]
    row = rows[0] if rows and rows[0] < len(items) else 0
    st.session_state[kept] = ids[row] if rows else None
    _details(log_id, items[row], key)


def _begin(i: dict[str, Any]) -> int | str:
    """The first line of an incident, or its start in a stored log, which has no line numbers."""
    return i["lines"][0] if i["lines"] else i["start"]


def _severity_color(severity: str) -> str:
    return f"color: {PALETTE[SEVERITY.get(severity, 'sky')]}; font-weight: 600"


def _details(log_id: str, listed: dict[str, Any], key: str) -> None:
    """What the list does not say about an incident; its row above has the rest."""
    number = listed["incident"]
    i = ui.fetch(f"/logs/{log_id}/incidents/{number}")
    if i is None:
        return
    st.subheader(f"Incident {number}")
    when = f"{i['start']} to {i['end']}" if i["start"] else f"lines {i['lines'][0]}-{i['lines'][1]}"
    n = i["n_error_patterns"]
    kinds = f" {n} different error messages." if n > 1 else ""
    st.caption(f"{when}. {'; '.join(i['reasons'])}.{kinds}")
    if len(listed["template"] or "") > FITS:
        st.code(listed["template"], language=None, wrap_lines=True)
    _affected(i["affected"])
    answer_key = f"{key}_answer_{log_id}_{_begin(i)}"  # its number can change
    if st.button("Investigate with the agent", type="primary", icon=":material/psychology:",
                 key=f"{answer_key}_go"):  # fmt: skip
        answer = ui.action(
            lambda: client.post(f"/logs/{log_id}/investigate", {"incident": number}, slow=True),
            "The agent runs its checks and a model writes the report...",
        )
        if answer:
            st.session_state[answer_key] = answer
    if answer := st.session_state.get(answer_key):
        report(answer, answer_key)

    with st.expander("Log lines of this incident", icon=":material/subject:"):
        _lines(log_id, i, f"{answer_key}_errors")
    with st.expander("What changed when it began", icon=":material/compare_arrows:"):
        diff = ui.fetch(f"/logs/{log_id}/compare", incident=number)
        if diff:
            st.caption(
                f"60 minutes before and after {diff['compared_at']}: {diff['lines_before']:,} and "
                f"{diff['lines_after']:,} lines; share of error lines "
                f"{diff['error_share_before']:.1%} and {diff['error_share_after']:.1%}."
            )
            st.dataframe(
                pd.DataFrame(
                    [
                        {"Change": c["change"], "Before": c["n_before"], "After": c["n_after"],
                         "Message": c["template"]}
                        for c in diff["changes"]
                    ]
                ),
                hide_index=True, width="stretch",
                column_config={"Message": st.column_config.TextColumn(width="large")},
            )  # fmt: skip


def _lines(log_id: str, i: dict[str, Any], key: str) -> None:
    """The lines around the first error, or all error lines when those leave some out."""
    path = f"/logs/{log_id}/incidents/{i['incident']}/around"
    lines = ui.fetch(path) or []
    about = "The first error and the lines before and after it. Errors are in colour."
    more = i["n_errors"] > sum(ln["is_error"] for ln in lines)
    if more and st.toggle("Only error lines, from the whole incident", key=key):
        lines = ui.fetch(
            f"/logs/{log_id}/lines", incident=i["incident"], errors_only=True, limit=200
        ) or []  # fmt: skip
        about = f"{len(lines)} of {i['n_errors']:,} error lines."
    if i["n_errors"]:
        st.caption(about)
    ui.lines_table(lines, height=300)


def _affected(a: dict[str, Any]) -> None:
    for what, found, total in (
        ("Machines", a["machines"], a["n_machines"]),
        ("Blocks", a["blocks"], a["n_blocks"]),
    ):
        if found:
            more = f" and {total - len(found):,} more" if total > len(found) else ""
            st.markdown(f"**{what} affected ({total:,}).** "
                        + ", ".join(f"`{name}`" for name, _ in found) + more)  # fmt: skip
    if a["machines"] or a["blocks"]:
        st.caption("Real names, only on this screen. The agent and the report see masked values.")
    if a["note"]:
        st.caption(a["note"])


def report(answer: dict[str, Any], key: str) -> None:
    """What the agent wrote about an incident, its checks, and what to do with it."""
    r = answer["report"]
    with st.container(key=f"card_mint_{key}"):
        if answer.get("recorded"):
            st.caption(f"Recorded answer of {answer['model']} from {answer['recorded']}.")
        st.markdown(f"**What happened.** {ui.plain(r['summary'])}")
        st.markdown(f"**Likely cause ({r['confidence']} confidence).** "
                    f"{ui.plain(r['likely_cause'])}")  # fmt: skip
        st.markdown("**Next steps**")
        st.markdown("\n".join(f"{n}. {ui.plain(s)}" for n, s in enumerate(r["next_steps"], 1)))
        _source(answer)
    checks(answer["checks"])
    left, right = st.columns([1, 3], vertical_alignment="bottom")
    left.download_button(
        "Download report", answer["markdown"], file_name="incident.md", mime="text/markdown",
        key=f"{key}_file", icon=":material/download:", on_click="ignore", width="stretch",
    )  # fmt: skip
    if answer["problem_id"] and not answer.get("recorded"):
        with right.popover("Note what fixed it"):
            text = st.text_input("Shown when this problem comes back", key=f"{key}_fix")
            if st.button("Save", key=f"{key}_save", disabled=not text):
                body = {"problem_id": answer["problem_id"], "text": text}
                if ui.action(lambda: client.post("/fixes", body), "Saving..."):
                    st.success("Saved.")


def _source(answer: dict[str, Any]) -> None:
    by = answer["model"] or "rules, because no model gave a valid answer"
    st.caption(f"Written in {answer['seconds']:.0f} s from {len(answer['checks'])} checks by {by}.")
    if answer["model"] is None:
        for note in answer["notes"]:
            st.caption(ui.plain(note[:300]))
    if answer["withheld"]:
        st.warning(f"{len(answer['withheld'])} log line(s) looked like instructions to the model "
                   "and were kept from it.", icon=":material/gpp_maybe:")  # fmt: skip


def checks(found: list[dict[str, Any]]) -> None:
    with st.expander("The checks behind it"):
        for c in found:
            used = ", used in the answer" if c["used"] else ""
            st.markdown(f"**{c['id']} {c['check']}**{used}. {ui.plain(c['why'])}")
            st.code(c["text"][:3000], language=None, wrap_lines=True)


def _search(log_id: str, key: str) -> None:
    text = st.text_input("Lines that have all of these words", key=f"{key}_words")
    if text:
        found = ui.fetch(f"/logs/{log_id}/lines", text=text, limit=100)
        if found == []:
            st.info("No line has all of these words.", icon=":material/info:")
        elif found:
            ui.lines_table(found, height=320)


def _ask(log_id: str, key: str) -> None:
    question = st.text_input(
        "Question about this log", key=f"{key}_question",
        placeholder="When did the first machine check happen?",
    )  # fmt: skip
    kept = f"{key}_reply_{log_id}"
    if st.button("Ask", type="primary", key=f"{key}_ask", disabled=not question):
        out = ui.action(
            lambda: client.post(f"/logs/{log_id}/ask", {"question": question}, slow=True),
            "The agent looks it up...",
        )
        if out:
            st.session_state[kept] = out
    if out := st.session_state.get(kept):
        with st.container(key=f"card_mint_{kept}"):
            st.markdown(ui.plain(out["report"]["answer"]))
            _source(out)
        checks(out["checks"])
