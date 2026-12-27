"""Plays the agent's work on an example log like a video: the log fills up, incidents are
found, the checks run one after another, and the report appears. Everything shown is what the
program computed for that log; the report is the recorded one of a model when there is one."""

from __future__ import annotations

from typing import Any

import streamlit as st

from emberwatch.dashboard import client, log_view, ui

FILL = 10  # seconds for the log to come in
FIND = 6  # to look at the incidents
CHECK = 3  # per check
SCENES = ("The log comes in", "Incidents are found", "The agent runs its checks", "The report")


def _recorded(log_id: str, incident: int) -> dict[str, Any] | None:
    try:
        return client.get(f"/logs/{log_id}/recorded/{incident}")
    except client.ApiError:
        return None


def _load(log_id: str, incident: int) -> dict[str, Any] | None:
    log = ui.fetch(f"/logs/{log_id}")
    if log is None:
        return None
    answer = _recorded(log_id, incident) or ui.action(
        lambda: client.post(f"/logs/{log_id}/investigate", {"incident": incident}, slow=True),
        "The agent works on the incident...",
    )
    found = ui.fetch(f"/logs/{log_id}/incidents", limit=6)
    lines = ui.fetch(f"/logs/{log_id}/lines", limit=500, one_in=max(1, log["n_lines"] // 100))
    if not answer or not found or lines is None:
        return None
    return {"log": log, "answer": answer, "found": found, "lines": lines, "incident": incident}


def _starts(n_checks: int) -> list[int]:
    """The second each scene starts at, and the one after which nothing changes."""
    return [0, FILL, FILL + FIND, FILL + FIND + CHECK * n_checks]


def show(log_id: str, incident: int) -> None:
    key = f"play_{log_id}"
    if key not in st.session_state:
        with st.container(key=f"card_mint_{key}"):
            st.subheader("From raw lines to the explained cause")
            st.markdown(
                "A guided run of about half a minute. You can pause it or skip ahead."
                if _recorded(log_id, incident)
                else "The agent first works on this log live, which can take a minute or more. "
                "Then the run plays, and you can pause it or skip ahead."
            )
            start = st.button(
                "Play", type="primary", icon=":material/play_arrow:", key=f"{key}_start"
            )
        if start:
            data = _load(log_id, incident)
            if data:
                st.session_state[key] = {"data": data, "at": 0, "running": True}
                st.rerun()
        return
    _controls(key)
    # The timer runs only while the demo does, so a finished one no longer redraws the page.
    st.fragment(_scene, run_every=1 if st.session_state[key]["running"] else None)(log_id, key)


def _controls(key: str) -> None:
    state = st.session_state[key]
    starts = _starts(len(state["data"]["answer"]["checks"]))
    pause, again, following, _ = st.columns([1, 1, 1, 4])
    done = state["at"] >= starts[-1]
    if pause.button("Pause" if state["running"] else "Continue", key=f"{key}_pause",
                    disabled=done, width="stretch"):  # fmt: skip
        state["running"] = not state["running"]
        st.rerun()
    if again.button("Restart", key=f"{key}_again", width="stretch"):
        state.update(at=0, running=True)
        st.rerun()
    if following.button("Next", key=f"{key}_next", disabled=done, width="stretch"):
        state["at"] = next(s for s in starts if s > state["at"])
        st.rerun()


def _scene(log_id: str, key: str) -> None:
    state = st.session_state[key]
    data, at = state["data"], state["at"]
    log, answer = data["log"], data["answer"]
    starts = _starts(len(answer["checks"]))
    scene = max(n for n, start in enumerate(starts) if at >= start)
    st.progress(min(1.0, at / starts[-1]), text=f"{scene + 1} of 4: {SCENES[scene]}")

    share = min(1.0, (at + 1) / FILL) if scene == 0 else 1.0
    n_checks = len(answer["checks"])
    run = {2: min(n_checks, (at - starts[2]) // CHECK + 1), 3: n_checks}.get(scene, 0)
    n_incidents = sum(log["incidents_by_severity"].values())
    ui.metrics(
        key,
        [
            ("Lines read", ui.num(round(share * log["n_lines"])), "sky"),
            ("Message patterns", ui.num(log["n_patterns"]) if scene else "-", "orchid"),
            ("Incidents", ui.num(n_incidents) if scene else "-", "sun"),
            ("Checks run", run, "mint"),
        ],
    )
    log_view.timeline(log_id, until=share, height=150)

    if scene == 0:
        shown = data["lines"][at * 10 : at * 10 + 10]
        st.code("\n".join(f"{ln['ts']}  {ln['level'] or '-':<5}  {ln['text'][:140]}"
                          for ln in shown), language=None)  # fmt: skip
    elif scene == 1:
        for i in data["found"]["incidents"][:5]:
            ui.incident(i, "investigated next" if i["incident"] == data["incident"] else "")
    elif scene == 2:
        st.caption("Three checks belong to every run: the facts of the incident, past incidents "
                   "and the runbooks. Up to five more are chosen for this one.")  # fmt: skip
        for c in answer["checks"][:run]:
            st.markdown(f"**{c['check']}**: {ui.plain(c['why'])}")
        st.code(answer["checks"][run - 1]["text"][:900], language=None, wrap_lines=True)
    else:
        log_view.report(answer, key)

    if state["running"]:
        if at >= starts[-1]:
            state["running"] = False
            st.rerun()
        state["at"] = at + 1
