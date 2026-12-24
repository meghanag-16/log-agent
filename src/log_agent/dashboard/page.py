"""The dashboard's one page: what the agent found in the loaded logs.

Everything comes from GET /report. "Run the agent" fills in what is missing: an
explanation for every cause that has none, and a model summary for every error rise
that has none. Each answer says what happened, why, and what to do about it.
"""

from __future__ import annotations

import html

import altair as alt
import pandas as pd
import streamlit as st

from log_agent.dashboard import client, ui

MODEL_NAMES = {"random_forest": "Random forest", "isolation_forest": "Isolation Forest"}
SPLIT_NAMES = {"time": "chronological split", "random": "random split"}
SOURCE_NOTE = {
    "model": "answered by the local model",
    "cache": "reused from an earlier identical case",
    "fallback": "rule-based answer (the model gave no valid answer)",
}
SETUP = """uv run --env-file .env log-agent-ingest download HDFS_v1
uv run --env-file .env log-agent-ingest batch HDFS_v1
uv run --env-file .env log-agent-ingest labels HDFS_v1
uv run --env-file .env dbt build --project-dir dbt --profiles-dir dbt
uv run --env-file .env log-agent-detect ablation
uv run --env-file .env log-agent-explain index"""
IDE_CONFIG = """{
  "servers": {
    "log-agent": {
      "command": "uv",
      "args": ["run", "--directory", "<path to log-agent>", "--env-file", ".env",
               "log-agent-mcp"],
      "env": {"LOG_FILES_ROOT": "${workspaceFolder}"}
    }
  }
}"""


def _run_name(run: dict) -> str:
    model = MODEL_NAMES.get(run["model"], run["model"])
    return f"{model}, {SPLIT_NAMES.get(run['split'], run['split'])}"


def _cause_title(inc: dict) -> str:
    if not inc["templates"]:
        return "Unusual mix of normal messages (no error lines)"
    first = inc["templates"][0]["template"] or f"template {inc['templates'][0]['template_id']}"
    return first if len(first) <= 90 else first[:87] + "..."


# --- pieces ----------------------------------------------------------------------------


def _header(report: dict | None) -> None:
    st.title("log-agent")
    st.markdown(
        "A local AIOps analyst for the HDFS_v1 logs. It parses every line into message "
        "templates, flags HDFS blocks that behave unlike normal ones, groups them by the "
        "errors they share, and a small local model explains each group: what happened, "
        "why, and what to check first."
    )
    if report is None:
        return
    errors = report.get("errors") or {}
    if errors.get("start"):
        st.caption(f"Logs from {errors['start'][:16]} to {errors['end'][:16]}.")


def _metrics(report: dict) -> None:
    data = report.get("dataset") or {}
    counts = data.get("counts") or {}
    errors = report.get("errors") or {}
    run = report.get("run")
    incidents = report.get("incidents") or []
    c = st.columns(5)
    c[0].metric("Log lines analysed", ui.num(counts.get("raw_logs")))
    share = errors["n_error_lines"] / errors["n_lines"] if errors.get("n_lines") else None
    c[1].metric(
        "Error lines",
        ui.num(errors.get("n_error_lines")),
        ui.pct(share) + " of all lines" if share is not None else None,
        delta_color="off",
        delta_arrow="off",
    )
    if run:
        c[2].metric(
            "Blocks flagged",
            ui.num(run["tp"] + run["fp"]),
            f"in {ui.num(run['n_test'])} test blocks",
            delta_color="off",
            delta_arrow="off",
            help="Blocks of the held-out test part that the detector marked as anomalous.",
        )
        c[3].metric(
            "Distinct causes",
            len(incidents),
            "by shared errors",
            delta_color="off",
            delta_arrow="off",
        )
        c[4].metric(
            "Detection F1",
            f"{run['f1']:.3f}",
            f"precision {run['precision']:.2f}, recall {run['recall']:.2f}",
            delta_color="off",
            delta_arrow="off",
            help=f"{_run_name(run)}, measured against the HDFS labels.",
        )
    else:
        c[2].metric("Blocks flagged", "-")
        c[3].metric("Distinct causes", "-")
        c[4].metric("Detection F1", "-")


def _answer(e: dict) -> None:
    st.markdown(f"**What happened.** {e['summary']}")
    st.markdown(f"**Why.** {e['likely_cause']}")
    st.markdown(f"**How to fix it.** {e['suggested_next_step']}")
    note = SOURCE_NOTE.get(e.get("source"), e.get("source") or "")
    secs = (e.get("latency_ms") or 0) / 1000
    st.caption(f"{note.capitalize()} in {secs:.1f} s.")
    ui.pills(e.get("runbook_ids") or [])
    if e.get("injection_flags"):
        st.warning(
            f"{len(e['injection_flags'])} log line(s) looked like instructions to the model "
            "and were withheld from it.",
            icon=":material/gpp_maybe:",
        )


def _explain_block(block_id: str, run_id: str | None) -> dict | None:
    return ui.action(
        "explain",
        lambda: client.post(f"/explain/{block_id}", run_id=run_id, slow=True),
        "The local model is reading the block (tens of seconds on a CPU)...",
    )


def _incident(n: int, inc: dict, run: dict) -> None:
    with st.container(border=True):
        confirmed = inc["n_confirmed"] / inc["n_blocks"] if inc["n_blocks"] else 0
        st.markdown(
            f'<div class="la-cause">Cause {n}</div>'
            f'<div class="la-title">{html.escape(_cause_title(inc))}</div>',
            unsafe_allow_html=True,
        )
        st.caption(
            f"{inc['n_blocks']:,} flagged blocks · {confirmed:.0%} of them are anomalies in "
            f"the HDFS labels · example block {inc['example_block']}"
        )
        if len(inc["templates"]) > 1:
            st.markdown(
                "Error messages in these blocks:\n"
                + "\n".join(f"- `{t['template']}`" for t in inc["templates"])
            )
        e = inc.get("explanation")
        if e is None and st.button(
            "Explain this cause", key=f"explain_{n}", icon=":material/psychology:"
        ):
            e = _explain_block(inc["example_block"], run["run_id"])
        if e:
            _answer(e)
        else:
            st.caption("Not explained yet.")
        with st.expander("Log lines of the example block (masked)"):
            block = ui.fetch(f"/blocks/{inc['example_block']}", quiet=True, max_lines=40)
            if block:
                st.code(
                    "\n".join(
                        f"{ln['ts']} {ln['level'] or ''} {ln['text']}" for ln in block["lines"]
                    ),
                    language=None,
                )


def _rises_chart(rises: list[dict]) -> None:
    rows = ui.fetch("/diff/timeline", quiet=True)
    if not rows:
        return
    df = pd.DataFrame(rows)
    df["minute"] = pd.to_datetime(df["minute"])
    df["error_share"] = (df["n_error_lines"] / df["n_lines"].where(df["n_lines"] > 0)).fillna(0)
    line = (
        alt.Chart(df)
        .mark_line(color=ui.ACCENT, strokeWidth=2)
        .encode(
            x=alt.X("minute:T", title=None),
            y=alt.Y("error_share:Q", axis=alt.Axis(format="%"), title="share of error lines"),
            tooltip=[
                alt.Tooltip("minute:T", format="%Y-%m-%d %H:%M"),
                alt.Tooltip("error_share:Q", format=".2%"),
                alt.Tooltip("n_lines:Q", format=","),
            ],
        )
    )
    layers = [line]
    if rises:
        marks = pd.DataFrame(
            [{"at": pd.to_datetime(r["at"]), "label": f"#{r['rank']}"} for r in rises]
        )
        layers.append(alt.Chart(marks).mark_rule(color=ui.TEXT, strokeDash=[4, 3]).encode(x="at:T"))
        layers.append(
            alt.Chart(marks)
            .mark_text(color=ui.TEXT, align="left", dx=4, dy=-4)
            .encode(x="at:T", y=alt.value(0), text="label")
        )
    ui.chart(alt.layer(*layers), height=220)


def _rise(r: dict) -> None:
    with st.container(border=True):
        st.markdown(
            f'<div class="la-cause">Rise #{r["rank"]}</div>'
            f'<div class="la-title">{html.escape(r["at"][:16])}: error share '
            f"{r['share_before']:.2%} → {r['share_after']:.2%}</div>",
            unsafe_allow_html=True,
        )
        st.caption("The hour after this minute against the hour before it.")
        diff = r.get("diff")
        summary = diff["summary"] if diff else None
        if summary is None and st.button(
            "Explain this rise", key=f"rise_{r['rank']}", icon=":material/psychology:"
        ):
            out = _explain_rise(r["rank"])
            summary = out.get("summary") if out else None
        if summary:
            st.markdown(f"**What changed.** {summary}")
            if diff:
                st.caption(f"{diff['n_error_changes']} error message pattern(s) changed.")
        else:
            st.caption("Not explained yet.")


def _explain_rise(rank: int) -> dict | None:
    return ui.action(
        "diff",
        lambda: client.post("/diff", {"suggested": rank, "top": max(rank, 3)}, slow=True),
        "The local model is comparing the two hours...",
    )


def _reliability(report: dict) -> None:
    runs = report.get("runs") or []
    cache = report.get("cache") or {}
    left, right = st.columns([3, 2])
    with left:
        st.markdown("**Detection, newest run of each model** (against the HDFS labels)")
        if runs:
            st.dataframe(
                pd.DataFrame(
                    [
                        {
                            "model": _run_name(r),
                            "precision": r["precision"],
                            "recall": r["recall"],
                            "F1": r["f1"],
                            "test blocks": r["n_test"],
                        }
                        for r in runs
                    ]
                ),
                hide_index=True,
                width="stretch",
                column_config={
                    k: st.column_config.NumberColumn(format="%.3f")
                    for k in ("precision", "recall", "F1")
                },
            )
        else:
            st.caption("No detection run yet.")
    with right:
        st.markdown("**Explanations**")
        by_source = cache.get("explanations_by_source") or {}
        total = sum(by_source.values())
        c = st.columns(3)
        c[0].metric("Answers", total)
        c[1].metric("Reused", ui.pct(cache.get("hit_rate"), 0) if total else "-")
        c[2].metric("Fallbacks", by_source.get("fallback", 0))


def _run_all(report: dict) -> None:
    run = report.get("run")
    todo_causes = [i for i in report.get("incidents") or [] if not i.get("explanation")]
    todo_rises = [r for r in report.get("rises") or [] if not r.get("diff")]
    total = len(todo_causes) + len(todo_rises)
    if total == 0:
        st.toast("Everything is already explained.", icon=":material/check:")
        return
    bar = st.progress(0.0, text=f"Explaining {total} item(s) with the local model...")
    done = 0
    for inc in todo_causes:
        _explain_block(inc["example_block"], run["run_id"] if run else None)
        done += 1
        bar.progress(done / total, text=f"{done} of {total} explained")
    for r in todo_rises:
        _explain_rise(r["rank"])
        done += 1
        bar.progress(done / total, text=f"{done} of {total} explained")
    bar.empty()


# --- page ------------------------------------------------------------------------------


def render() -> None:
    try:
        report = client.get("/report")
    except client.ApiError as exc:
        _header(None)
        ui.show_error(exc)
        return
    _header(report)

    counts = (report.get("dataset") or {}).get("counts") or {}
    if not counts.get("raw_logs") or report.get("run") is None:
        st.info(
            "Nothing analysed yet. Load the logs, build the tables, train the detectors "
            "and index the runbooks, then reload this page:",
            icon=":material/info:",
        )
        st.code(SETUP, language="powershell")
        return

    if st.button("Run the agent", type="primary", icon=":material/play_arrow:"):
        _run_all(report)
        st.rerun()
    st.caption("Explains every cause and error rise below that has no answer yet.")

    _metrics(report)

    incidents = report.get("incidents") or []
    st.header("What went wrong")
    st.caption(
        f"Flagged blocks from {_run_name(report['run'])}, grouped by the error messages they "
        "contain: blocks that fail the same way share one cause and one explanation."
    )
    if not incidents:
        st.success("No block was flagged as anomalous.", icon=":material/check_circle:")
    for n, inc in enumerate(incidents, start=1):
        _incident(n, inc, report["run"])

    rises = report.get("rises") or []
    st.header("When errors rose")
    st.caption("Share of error lines per minute; dashed lines mark the steepest rises.")
    _rises_chart(rises)
    for r in rises:
        _rise(r)

    st.header("How reliable this is")
    _reliability(report)

    with st.expander("Use the agent from your IDE"):
        st.markdown(
            "The same agent is an MCP server. Add it to VS Code (`.vscode/mcp.json`), "
            "Cursor or Claude Code, then ask the assistant to *explain the log file I have "
            "open*. It calls `explain_log_file` with the file's path; the file is read and "
            "masked on this machine and only the answer goes back to the IDE."
        )
        st.code(IDE_CONFIG, language="json")
