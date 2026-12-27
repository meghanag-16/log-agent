"""Live logs: a Kubernetes cluster, your own log, a recorded run, and how to connect a system."""

from __future__ import annotations

from datetime import datetime

import streamlit as st

from emberwatch.dashboard import client, log_view, player, ui

IDE_CONFIG = """{
  "servers": {
    "emberwatch": {
      "command": "uv",
      "args": ["run", "--directory", "<path to this project>", "--env-file", ".env",
               "emberwatch", "mcp"],
      "env": {"LOG_FILES_ROOT": "${workspaceFolder}"}
    }
  }
}"""
CONNECT = (
    ("sun", "A Kubernetes cluster", "Local, or a managed one of AWS, Google Cloud or Azure: "
     "whatever `kubectl` is connected to. Only reading rights are needed.",
     "kubectl config current-context\nuv run emberwatch watch --kubernetes my-namespace"),
    ("sky", "A log file", "On this machine or on a mounted drive. Rotated files are followed.",
     "uv run emberwatch watch --file server.log"),
    ("mint", "A program or container", "Anything that writes to the terminal.",
     "uv run emberwatch watch -- docker logs -f my-container"),
    ("orchid", "A cloud log service", "Export the log as a file and upload it here, or follow "
     "the output of the command line tool of the provider, such as `aws logs tail`.",
     "uv run emberwatch watch -- aws logs tail my-log-group --follow"),
)  # fmt: skip


def render() -> None:
    st.title("Live logs")
    ui.lead(
        "Follow logs while they are written. New incidents appear within seconds and can be "
        "sent to Slack or Discord."
    )
    cluster, own, recorded, connect = st.tabs(
        ["Kubernetes", "Your own log", "Recorded run", "Connect a new system"]
    )
    with cluster:
        _kubernetes()
    with own:
        _own_log()
    with recorded:
        st.markdown(
            "The demo shop, recorded on a real cluster: nginx, two services, PostgreSQL, the "
            "events of Kubernetes and the system log. First its database is stopped, later a "
            "faulty version of the payments service is released. This tab needs no cluster."
        )
        player.show("shop-recording", incident=1)
    with connect:
        _connect()


# --- Kubernetes ---------------------------------------------------------------------------


def _start(kind: str, target: str, key: str) -> None:
    started = ui.action(
        lambda: client.post("/live", {"kind": kind, "target": target}), "Connecting..."
    )
    if started:
        st.session_state[key] = started["id"]
        st.rerun()


def _kubernetes() -> None:
    left, right = st.columns([3, 1], vertical_alignment="bottom")
    namespace = left.text_input("Namespace", value="shop", key="namespace")
    log_id = st.session_state.get("cluster_log")
    if log_id is None:
        if right.button("Start", type="primary", icon=":material/play_arrow:", width="stretch"):
            _start("kubernetes", namespace, "cluster_log")
        st.caption(
            "The demo shop is the namespace shop. The command `uv run emberwatch up` starts it."
        )
        return
    if right.button("Stop", icon=":material/stop:", width="stretch"):
        ui.action(lambda: client.request("DELETE", f"/live/{log_id}"), "Stopping...")
        del st.session_state["cluster_log"]
        st.rerun()
    if namespace == "shop":
        with st.container(key="card_sun_faults"):
            _faults()
    _follow(log_id, "cluster")


def _faults() -> None:
    faults = ui.fetch("/demo/faults") or []
    st.subheader("Break something")
    st.caption("Follow the shop for two minutes first, so that there is a normal time to compare "
               "with. Errors stop within a minute or so after a repair.")  # fmt: skip
    for column, f in zip(st.columns(len(faults) + 1), [*faults, None], strict=True):
        if f is None:
            if column.button("Repair", type="primary", icon=":material/build:", width="stretch"):
                done = ui.action(lambda: client.post("/demo/repair"), "Repairing...")
                if done:
                    st.toast("Repaired. A fault within 10 minutes joins the last incident.")
        elif column.button(f["label"], help=f"{f['expect']}\n\n`{f['command']}`", width="stretch"):
            path = f"/demo/faults/{f['name']}"
            if ui.action(lambda path=path: client.post(path), "Changing the shop..."):
                st.toast(f"{f['title']}: {f['expect']}")


def _quiet(incident: dict, last_minute: str | None) -> bool:
    """Whether at least one whole minute without errors followed the incident."""
    end = incident["end"]
    if not end or not last_minute:
        return False
    return datetime.fromisoformat(last_minute) > datetime.fromisoformat(end)


@st.fragment(run_every=3)
def _status(log_id: str) -> None:
    log = ui.fetch(f"/logs/{log_id}")
    if log is None:
        return
    live = log["live"]
    worst = (ui.fetch(f"/logs/{log_id}/incidents", limit=3) or {"incidents": []})["incidents"]
    # Whenever errors came in, the whole page is drawn again, so that the list of incidents
    # below says the same as the numbers here.
    seen = f"seen_{log_id}"
    now = (log["n_errors"], log["incidents_by_severity"], [i["template"] for i in worst])
    if st.session_state.setdefault(seen, now) != now:
        st.session_state[seen] = now
        st.rerun()
    running = "Following, last line at " + (live["last_line_at"] or "-")
    st.caption(running if live["running"] else "Stopped")
    for note in live["notes"][-3:]:
        st.warning(note, icon=":material/warning:")
    log_view.metrics(log, f"live_{log_id}")
    log_view.timeline(log_id, steps=30)
    for i in worst:
        quiet = _quiet(i, log["last_ts"])
        ui.incident(i, note=f"No new errors since {i['end'][:16]}" if quiet else "", calm=quiet)
    if live["alerts_sent"]:
        st.caption(f"{live['alerts_sent']} alert(s) sent to the webhook")
    st.markdown("**Newest lines**")
    newest = ui.fetch(f"/logs/{log_id}/lines", newest=True, limit=12) or []
    ui.lines_table(newest[::-1], height=280)


def _follow(log_id: str, key: str) -> None:
    _status(log_id)
    st.header("Look into it")
    st.caption("The incidents update by themselves, within a few seconds of a new error.")
    log_view.explore(log_id, key)


# --- own log --------------------------------------------------------------------------------


def _own_log() -> None:
    how = st.radio(
        "How", ["Upload a file", "Paste lines", "Follow a file"], horizontal=True,
        label_visibility="collapsed", key="own_how",
    )  # fmt: skip
    if how == "Follow a file":
        st.caption("A file on the machine of the API, inside its folder (LOG_FILES_ROOT).")
        path = st.text_input("Path of the file", key="own_path")
        if st.button("Start", key="own_start", disabled=not path):
            _start("file", path, "own_live")
        if log_id := st.session_state.get("own_live"):
            _follow(log_id, "own_live")
        return
    name, data = "pasted.log", b""
    if how == "Upload a file":
        file = st.file_uploader("A log of any format, also .gz", key="own_file")
        if file is not None:
            name, data = file.name, file.getvalue()
    else:
        data = st.text_area("Log lines", height=160, key="own_text").encode()
    if st.button("Analyse", type="primary", disabled=not data, key="own_analyse"):
        done = ui.action(lambda: client.upload(name, data), "Reading the log...")
        if done:
            st.session_state["own_log"] = done["id"]
    if log_id := st.session_state.get("own_log"):
        log_view.show(log_id, "own")


# --- connect --------------------------------------------------------------------------------


def _connect() -> None:
    ui.lead(
        "Nothing has to be installed on the other system and nothing is changed there: Emberwatch "
        "only reads lines. Its format is recognised by itself; a line in an unknown format is "
        "read as plain text."
    )
    for row in (CONNECT[:2], CONNECT[2:]):
        for column, (color, name, text, command) in zip(st.columns(2), row, strict=True):
            with column, st.container(key=f"card_{color}_{name.split()[-1]}", height="stretch"):
                st.subheader(name)
                st.markdown(text)
                st.code(command, language=None, wrap_lines=True)
    st.subheader("Alerts")
    st.markdown(
        "Put the address of an incoming webhook of Slack or Discord into "
        "`~/.emberwatch/config.env`. New incidents of high severity and above are sent."
    )
    st.code("ALERT_WEBHOOK_URL=https://...\nALERT_MIN_SEVERITY=high", language=None)
    st.subheader("Your editor")
    st.markdown(
        "The checks are also an MCP server, for VS Code (`.vscode/mcp.json`), "
        "Cursor or Claude Code."
    )
    st.code(IDE_CONFIG, language=None)
