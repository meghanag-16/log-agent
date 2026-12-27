"""BGL demo: a recorded log with real failures, to play or to explore, and how well its
incidents are found."""

from __future__ import annotations

import streamlit as st

from emberwatch.dashboard import log_view, player, ui

SAMPLE, FULL = "bgl-sample", "BGL"


def render() -> None:
    st.title("BGL demo")
    ui.lead(
        "BGL is the log of BlueGene/L, a supercomputer. Its operators marked the lines that were "
        "real alerts, so the answers of the agent can be compared with theirs."
    )
    numbers = st.container()  # above the switch, but they depend on it
    whole = st.toggle(
        "Use all 4,747,963 lines, for the demo too (needs the loaded database)", key="bgl_whole"
    )
    if whole:
        used = ui.fact("4,747,963", "lines in use: the whole log, seven months", "sky")
    else:
        used = ui.fact("29,901", "lines in use: an extract of eleven days", "sky")
    with numbers:
        ui.cards(
            [
                used,
                ui.fact("348,460", "lines of the whole log marked as alerts", "orchid"),
                ui.fact("131,072", "processors in the machine", "coral"),
            ]
        )
    log_id = FULL if whole else SAMPLE
    play, explore, accuracy = st.tabs(["Play the demo", "Explore the log", "How accurate it is"])
    with play:
        player.show(log_id, incident=1)
    with explore:
        log_view.show(log_id, "bgl")
    with accuracy:
        st.markdown(
            "Each minute of the whole log is one question: was there an alert? The incident "
            "rules know no labels, so the same rules work on any log."
        )
        ui.results("BGL")
        st.caption(
            "Precision: how many of the reported minutes had an alert. Recall: how many of the "
            "minutes with an alert were reported. F1 joins both. The incident rules report 98% "
            "of the minutes with an alert, and about one in three minutes they report has none."
        )
