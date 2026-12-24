"""The dashboard's colours: black, prussian blue, orange, alabaster grey and white,
nothing else, in a dark layout.

Every colour on the page comes from PALETTE: the Streamlit theme (passed to Streamlit by
the launcher), the few CSS rules below, and the charts. Streamlit's own status colours
(red, orange, green, ...) are mapped onto the same five shades, so an error is told
apart by its icon and wording, never by a colour outside the palette.
"""

from __future__ import annotations

from typing import Any

PALETTE = {
    "black": "#000000",  # page background
    "prussian_blue": "#14213d",  # panels, inputs, table headers, grid lines
    "orange": "#fca311",  # accent: buttons, links, the main chart series
    "alabaster_grey": "#e5e5e5",  # secondary text, axis labels, borders
    "white": "#ffffff",  # body text, headline numbers, second chart series
}

BG = PALETTE["black"]
PANEL = PALETTE["prussian_blue"]
ACCENT = PALETTE["orange"]
MUTED = PALETTE["alabaster_grey"]
TEXT = PALETTE["white"]


def theme_options() -> dict[str, Any]:
    """Streamlit config options (the [theme] section), set by the launcher."""
    opts: dict[str, Any] = {
        "theme.base": "dark",
        "theme.primaryColor": ACCENT,
        "theme.backgroundColor": BG,
        "theme.secondaryBackgroundColor": PANEL,
        "theme.textColor": TEXT,
        "theme.linkColor": ACCENT,
        "theme.borderColor": PANEL,
        "theme.dataframeBorderColor": PANEL,
        "theme.dataframeHeaderBackgroundColor": PANEL,
        "theme.dataframeHeaderTextColor": TEXT,
        "theme.codeBackgroundColor": PANEL,
        "theme.codeTextColor": TEXT,
        "theme.sidebar.backgroundColor": BG,
        "theme.sidebar.secondaryBackgroundColor": PANEL,
        "theme.sidebar.textColor": TEXT,
        "theme.showWidgetBorder": True,
    }
    # Calm states (success, info) on the panel colour; states that need attention
    # (warning, error) on the bright accent with dark text, so they stand out.
    for name in ("green", "blue", "violet", "gray"):
        opts[f"theme.{name}Color"] = ACCENT
        opts[f"theme.{name}BackgroundColor"] = PANEL
        opts[f"theme.{name}TextColor"] = TEXT
    for name in ("red", "orange", "yellow"):
        opts[f"theme.{name}Color"] = TEXT
        opts[f"theme.{name}BackgroundColor"] = ACCENT
        opts[f"theme.{name}TextColor"] = BG
    return opts


CSS = f"""
<style>
.block-container {{ padding-top: 2rem; max-width: 1200px; }}
h1, h2, h3 {{ color: {TEXT}; }}
h1 {{ border-bottom: 3px solid {ACCENT}; padding-bottom: 0.3rem; }}
[data-testid="stMetric"] {{
    background: {PANEL}; border-left: 3px solid {ACCENT}; border-radius: 0.5rem;
    padding: 0.75rem 1rem;
}}
[data-testid="stMetricLabel"] p {{ color: {MUTED}; }}
[data-testid="stMetricValue"] {{ color: {TEXT}; }}
[data-testid="stCaptionContainer"], .stCaption {{ color: {MUTED}; }}
.la-pill {{
    display: inline-block; border: 1px solid {ACCENT}; color: {ACCENT};
    border-radius: 999px; padding: 0 0.6rem; margin: 0 0.3rem 0.3rem 0; font-size: 0.85rem;
}}
.la-cause {{
    color: {ACCENT}; font-size: 0.8rem; font-weight: 600; letter-spacing: 0.08em;
    text-transform: uppercase;
}}
.la-title {{ color: {TEXT}; font-size: 1.15rem; font-weight: 600; margin-bottom: 0.2rem; }}
</style>
"""


def altair_config() -> dict[str, Any]:
    """Shared Altair settings: dark background, quiet axes and grid, palette text."""
    return {
        "background": BG,
        "view": {"stroke": "transparent"},
        "axis": {
            "labelColor": MUTED,
            "titleColor": MUTED,
            "gridColor": PANEL,
            "gridOpacity": 1,
            "domainColor": MUTED,
            "tickColor": MUTED,
            "labelFontSize": 12,
            "titleFontSize": 12,
        },
        "legend": {"labelColor": TEXT, "titleColor": MUTED, "orient": "top"},
        "title": {"color": TEXT},
        "text": {"color": TEXT},
    }
