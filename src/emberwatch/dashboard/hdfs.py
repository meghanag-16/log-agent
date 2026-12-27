"""HDFS: a sample of the log, one line on its way through the pipeline, and how faulty blocks
are found in the whole dataset."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from emberwatch.dashboard import ui

LOG = "hdfs-sample"
HOW = (
    ("orchid", "Patterns", "The whole dataset has only 47 message patterns."),
    ("sky", "Counts per block", "For each block, the lines of every pattern are counted. That row "
     "of 47 numbers describes its life: allocated, received, copied, deleted."),
    ("sun", "Comparison", "A model compares the rows. A healthy block looks like thousands of "
     "others, a faulty one stands out, for example through a missing copy."),
    ("mint", "Test on newer blocks", "The model learns from the oldest 80% of the blocks and is "
     "tested on the newest 20%, as it would be in use."),
)  # fmt: skip


def render() -> None:
    st.title("HDFS")
    ui.lead(
        "HDFS_v1 is the log of a real Hadoop storage cluster. Each data block is labelled as "
        "normal or anomalous, which makes it possible to check whether the right ones are found."
    )
    ui.cards(
        [
            ui.fact("11,175,629", "lines in the whole log", "sky"),
            ui.fact("575,061", "data blocks, each with a label", "sun"),
            ui.fact("47", "message patterns in the whole log", "orchid"),
        ]
    )
    log = ui.fetch(f"/logs/{LOG}")
    if log is None:
        return
    st.header("A sample of the log")
    st.caption(f"{log['n_lines']:,} lines of the dataset. Addresses and block ids are masked.")
    lines = ui.fetch(f"/logs/{LOG}/lines", limit=200) or []
    ui.lines_table(lines, height=280)

    st.header("What happens to one line")
    number = st.number_input(
        "Line number", min_value=1, max_value=log["n_lines"], value=5, key="hdfs_line"
    )
    step = ui.fetch(f"/logs/{LOG}/steps/{number}")
    if step:
        for n, (name, text) in enumerate(
            (
                ("The line as it was written", step["raw"]),
                ("Split into its parts", f"time {step['ts']}   level {step['level']}   "
                 f"component {step['component']}   layer {step['layer']}"),
                ("Sensitive values masked", step["masked"]),
                (f"Its message pattern, shared by {step['n_like_it']:,} lines of the sample",
                 step["pattern"]),
            ),
            start=1,
        ):  # fmt: skip
            st.markdown(f"**{n}. {name}**")
            st.code(text, language=None, wrap_lines=True)

    st.header("From lines to faulty blocks")
    ui.cards(
        [ui.card(name, text, color, mark=str(n)) for n, (color, name, text) in enumerate(HOW, 1)],
        least=14,
    )
    st.subheader("How well it finds them")
    ui.results("HDFS_v1")
    st.caption(
        "Isolation Forest does not see the labels, the random forest does. The random forest is "
        "nearly perfect here because HDFS faults look alike. It works only where labelled "
        "examples exist, so new logs use the incident rules that are tested on BGL."
    )
    with st.expander(f"The {log['n_patterns']} message patterns that occur in the sample"):
        st.dataframe(
            pd.DataFrame(ui.fetch(f"/logs/{LOG}/patterns") or []),
            hide_index=True, width="stretch",
        )  # fmt: skip
