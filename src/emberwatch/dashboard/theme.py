"""The look of the dashboard: a dark petrol background, glossy cards and five accent colours.

Every colour on the page comes from PALETTE: the Streamlit theme (passed to Streamlit by the
launcher), the CSS below and the charts. An accent has one meaning, see SEVERITY and the
`color` arguments in the pages, and never stands alone: a label or an icon says the same.
"""

from __future__ import annotations

from typing import Any

PALETTE = {
    "ink": "#07131a",  # page background
    "well": "#040c11",  # code and log lines
    "panel": "#0e212b",  # cards, inputs, charts
    "raised": "#17323f",  # the lit part of a card, table headers
    "line": "#28495a",  # borders and grid lines
    "muted": "#a9c0ca",  # secondary text, axis labels
    "text": "#f2f8fa",
    "mint": "#2fe0b8",  # main accent: buttons, links, the agent, all is well
    "coral": "#ff7b66",  # errors and critical incidents
    "sun": "#ffc857",  # incidents, high severity, warnings
    "sky": "#62b4ff",  # log lines and data
    "orchid": "#cf8cf2",  # message patterns, medium severity
}

BG = PALETTE["ink"]
WELL = PALETTE["well"]
PANEL = PALETTE["panel"]
RAISED = PALETTE["raised"]
LINE = PALETTE["line"]
MUTED = PALETTE["muted"]
TEXT = PALETTE["text"]
ACCENT = PALETTE["mint"]
ERROR = PALETTE["coral"]
ACCENTS = ("mint", "coral", "sun", "sky", "orchid")
SEVERITY = {"critical": "coral", "high": "sun", "medium": "orchid", "low": "sky"}


def theme_options() -> dict[str, Any]:
    """Streamlit config options (the [theme] section), set by the launcher."""
    opts: dict[str, Any] = {
        "theme.base": "dark",
        "theme.primaryColor": ACCENT,
        "theme.backgroundColor": BG,
        "theme.secondaryBackgroundColor": PANEL,
        "theme.textColor": TEXT,
        "theme.linkColor": ACCENT,
        "theme.borderColor": LINE,
        "theme.dataframeBorderColor": LINE,
        "theme.dataframeHeaderBackgroundColor": RAISED,
        "theme.dataframeHeaderTextColor": TEXT,
        "theme.codeBackgroundColor": WELL,
        "theme.codeTextColor": TEXT,
        "theme.sidebar.backgroundColor": BG,
        "theme.sidebar.secondaryBackgroundColor": PANEL,
        "theme.sidebar.textColor": TEXT,
        "theme.showWidgetBorder": True,
        "theme.baseRadius": "0.7rem",
    }
    names = {"green": "mint", "blue": "sky", "violet": "orchid", "gray": "muted",
             "red": "coral", "orange": "sun", "yellow": "sun"}  # fmt: skip
    for name, ours in names.items():
        opts[f"theme.{name}Color"] = PALETTE[ours]
        opts[f"theme.{name}BackgroundColor"] = RAISED
        opts[f"theme.{name}TextColor"] = TEXT if name == "gray" else PALETTE[ours]
    return opts


def fade(color: str, alpha: float) -> str:
    """A palette colour, partly transparent, for CSS."""
    r, g, b = (int(color[i : i + 2], 16) for i in (1, 3, 5))
    return f"rgba({r}, {g}, {b}, {alpha})"


# A glossy surface: light falls on it from the top left, and its upper edge catches it.
_SHEEN = (
    f"linear-gradient(118deg, {fade(TEXT, 0.10)} 0%, {fade(TEXT, 0.035)} 34%, transparent 34.4%), "
)
_SURFACE = f"{_SHEEN}linear-gradient(180deg, {RAISED}, {PANEL} 70%)"
_EDGE = (
    f"border: 1px solid {fade(TEXT, 0.09)}; border-radius: 1.1rem; "
    f"box-shadow: inset 0 1px 0 {fade(TEXT, 0.20)}, 0 1.1rem 2.2rem -1.2rem {WELL};"
)


def _tinted(color: str) -> str:
    """The glossy surface with a glow of one accent in its upper right corner."""
    return (
        f"{_SHEEN}radial-gradient(32rem 12rem at 100% 0, {fade(color, 0.34)}, transparent 80%), "
        f"linear-gradient(180deg, {RAISED}, {PANEL} 70%)"
    )


_ACCENT_CSS = "\n".join(
    f"""
.la-{name} {{ --accent: {PALETTE[name]}; --tint: {fade(PALETTE[name], 0.16)};
    --rim: {fade(PALETTE[name], 0.42)}; }}
.la-card.la-{name}, [class*="st-key-card_{name}"],
[class*="st-key-stat_{name}"] [data-testid="stMetric"] {{ background: {_tinted(PALETTE[name])}; }}
"""
    for name in ACCENTS
)

CSS = f"""
<style>
/* page */
[data-testid="stApp"] {{
    background:
        radial-gradient(60rem 32rem at 88% -6rem, {fade(ACCENT, 0.13)}, transparent 70%),
        radial-gradient(52rem 30rem at -4% 12rem, {fade(PALETTE["sky"], 0.10)}, transparent 70%),
        {BG};
}}
[data-testid="stHeader"] {{
    background: {fade(BG, 0.78)}; backdrop-filter: blur(14px);
    border-bottom: 1px solid {fade(TEXT, 0.08)};
}}
[data-testid="stTopNavLink"] {{ border-radius: 999px; padding: 0.3rem 0.85rem; }}
[data-testid="stTopNavLink"][aria-current="page"] {{
    background: linear-gradient(180deg, {RAISED}, {PANEL});
    box-shadow: inset 0 1px 0 {fade(TEXT, 0.22)}, 0 0 0 1px {fade(TEXT, 0.10)};
}}
.block-container {{ padding-top: 5.5rem; padding-bottom: 2rem; max-width: 1200px; }}
h1, h2, h3 {{ color: {TEXT}; text-wrap: balance; }}
h1 {{ font-size: 2.6rem !important; letter-spacing: -0.025em; line-height: 1.1 !important; }}
h2 {{ font-size: 1.65rem !important; letter-spacing: -0.015em; padding-top: 1.6rem !important; }}
h3 {{ font-size: 1.2rem !important; }}
[data-testid="stCaptionContainer"], [data-testid="stCaptionContainer"] p {{
    color: {MUTED}; opacity: 1;
}}
.la-lead {{ color: {MUTED}; font-size: 1.12rem; line-height: 1.6; max-width: 46rem;
    margin-bottom: 1.4rem; }}
.la-foot {{
    border-top: 1px solid {fade(TEXT, 0.10)}; margin-top: 3rem; padding-top: 1.1rem;
    color: {MUTED}; font-size: 0.88rem;
}}
.la-foot b {{ color: {TEXT}; }}
{_ACCENT_CSS}

/* cards */
.la-grid {{
    display: grid; gap: 1rem; margin-bottom: 1rem;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, var(--least, 16rem)), 1fr));
}}
.la-card {{
    {_EDGE} background: {_SURFACE}; padding: 1.2rem 1.3rem; color: {MUTED};
    font-size: 0.96rem; line-height: 1.5; overflow-wrap: anywhere;
}}
.la-title {{ color: {TEXT}; font-size: 1.1rem; font-weight: 650; margin-bottom: 0.25rem; }}
.la-value {{ color: {TEXT}; font-size: 1.7rem; font-weight: 700; line-height: 1.2; }}
.la-icon {{
    display: inline-flex; align-items: center; justify-content: center;
    width: 2.6rem; height: 2.6rem; border-radius: 0.8rem; margin-bottom: 0.8rem;
    color: var(--accent); background: linear-gradient(180deg, var(--rim), var(--tint));
    box-shadow: inset 0 1px 0 {fade(TEXT, 0.30)}, 0 0 0 1px var(--rim);
    font-size: 1.2rem; font-weight: 700;
}}
.la-symbol {{ font-family: "Material Symbols Rounded"; font-size: 1.45rem; font-weight: 400;
    line-height: 1; text-transform: none; white-space: nowrap; direction: ltr;
    font-feature-settings: "liga"; overflow: hidden; }}
[class*="st-key-card_"] {{ {_EDGE} padding: 1.3rem 1.4rem; }}
[data-testid="stMetric"] {{ {_EDGE} background: {_SURFACE}; padding: 0.9rem 1.15rem; }}
[data-testid="stMetricLabel"] p {{ color: {MUTED}; font-size: 0.92rem; }}
[data-testid="stMetricValue"] {{ color: {TEXT}; font-weight: 700; }}
[data-testid="stVegaLiteChart"] {{ {_EDGE} overflow: hidden; }}
[data-testid="stExpander"] details {{ {_EDGE} background: {fade(PANEL, 0.7)}; }}
[data-testid="stCode"] {{ border: 1px solid {fade(TEXT, 0.08)}; border-radius: 0.8rem; }}

/* badges and incidents */
.la-badge {{
    display: inline-block; padding: 0.12rem 0.65rem; border-radius: 999px; font-size: 0.82rem;
    font-weight: 650; color: var(--accent); background: var(--tint);
    box-shadow: inset 0 1px 0 {fade(TEXT, 0.18)}, 0 0 0 1px var(--rim);
}}
.la-about {{ color: {MUTED}; margin-bottom: 1.3rem; }}
.la-chips {{ margin-bottom: 1rem; display: flex; flex-wrap: wrap; gap: 0.55rem; }}
.la-chip {{
    padding: 0.4rem 0.95rem; border-radius: 999px; color: {TEXT}; font-size: 0.95rem;
    background: linear-gradient(180deg, {RAISED}, {PANEL});
    box-shadow: inset 0 1px 0 {fade(TEXT, 0.20)}, 0 0 0 1px {fade(TEXT, 0.09)};
}}
.la-incident {{ padding: 0.85rem 1.1rem; margin-bottom: 0.6rem; }}
.la-row {{ display: flex; flex-wrap: wrap; align-items: center; gap: 0.35rem 0.8rem; }}
.la-mono {{
    font-family: "Source Code Pro", ui-monospace, monospace; font-size: 0.88rem;
    color: {TEXT}; margin-top: 0.45rem;
}}
.la-key {{ color: {TEXT}; font-weight: 650; }}

/* the photo on the home page */
.la-photo {{
    {_EDGE} display: block; width: 100%; aspect-ratio: 5 / 4; object-fit: cover;
    margin-bottom: 1rem; filter: brightness(0.85);
}}

/* controls */
[data-testid^="stBaseButton-"]:not([data-testid*="eader"]):not([data-testid*="ools"]) {{
    border-radius: 999px;
}}
[data-testid="stPopoverButton"] {{ border-radius: 999px; }}
[data-testid="stBaseButton-secondary"], [data-testid="stBaseButton-pills"] {{
    background: linear-gradient(180deg, {RAISED}, {PANEL}); border-color: {LINE};
    box-shadow: inset 0 1px 0 {fade(TEXT, 0.18)};
}}
[data-testid="stBaseButton-primary"], .st-key-go_main [data-testid="stPageLink-NavLink"] {{
    background: linear-gradient(180deg, {fade(TEXT, 0.45)}, {fade(TEXT, 0)} 55%), {ACCENT};
    border: 1px solid {fade(ACCENT, 0.7)};
    box-shadow: inset 0 1px 0 {fade(TEXT, 0.6)}, 0 0.7rem 1.6rem -0.8rem {fade(ACCENT, 0.8)};
}}
[data-testid="stBaseButton-primary"], [data-testid="stBaseButton-primary"] p,
.st-key-go_main [data-testid="stPageLink-NavLink"] * {{ color: {BG}; font-weight: 650; }}
[data-testid="stBaseButton-primary"]:disabled {{ background: {RAISED}; border-color: {LINE};
    box-shadow: none; }}
[data-testid="stBaseButton-primary"]:disabled p,
[data-testid="stBaseButton-primary"]:disabled span {{ color: {MUTED}; }}
[data-testid="stBaseButton-primary"]:not(:disabled):hover,
.st-key-go_main [data-testid="stPageLink-NavLink"]:hover {{ filter: brightness(1.08); }}
[data-testid="stPageLink-NavLink"] {{
    border-radius: 999px; padding: 0.55rem 1.2rem; width: fit-content;
    background: linear-gradient(180deg, {RAISED}, {PANEL});
    box-shadow: inset 0 1px 0 {fade(TEXT, 0.20)}, 0 0 0 1px {LINE};
}}
[data-testid="stTabs"] [role="tablist"] {{
    gap: 0.25rem; padding: 0.3rem; border-radius: 999px; width: fit-content; max-width: 100%;
    background: {fade(WELL, 0.7)}; box-shadow: 0 0 0 1px {fade(TEXT, 0.08)};
}}
[data-testid="stTab"] {{ border-radius: 999px; padding: 0.4rem 1.05rem; color: {MUTED}; }}
[data-testid="stTab"][aria-selected="true"] {{
    color: {TEXT}; background: linear-gradient(180deg, {LINE}, {RAISED});
    box-shadow: inset 0 1px 0 {fade(TEXT, 0.25)};
}}
[data-testid="stTab"] .react-aria-SelectionIndicator {{ display: none; }}
[data-testid="stTabs"] [role="tablist"]::after {{ display: none; }}
[data-testid="stTab"][aria-selected="true"] p {{ font-weight: 650; }}
@media (max-width: 640px) {{
    .block-container {{ padding-left: 1rem; padding-right: 1rem; }}
    h1 {{ font-size: 2.1rem !important; }}
    [data-testid="stTabs"] [role="tablist"] {{ border-radius: 1rem; }}
}}
</style>
"""

LOGO = f"""<svg xmlns="http://www.w3.org/2000/svg" width="150" height="32" viewBox="0 0 150 32">
<defs><linearGradient id="g" x1="0" y1="0" x2="0" y2="1">
<stop offset="0" stop-color="{TEXT}"/><stop offset="0.6" stop-color="{ACCENT}"/>
</linearGradient></defs>
<rect x="1" y="3" width="26" height="26" rx="8" fill="url(#g)"/>
<path d="M8 11h12M8 16h7M8 21h12" stroke="{BG}" stroke-width="2.6" stroke-linecap="round"/>
<circle cx="20" cy="16" r="2.4" fill="{BG}"/>
<text x="37" y="22" font-family="Segoe UI, Helvetica Neue, Arial, sans-serif" font-size="18"
font-weight="700" fill="{TEXT}">Emberwatch</text></svg>"""


def altair_config() -> dict[str, Any]:
    """Shared Altair settings: the colour of a card, quiet axes and grid."""
    return {
        "background": PANEL,
        "view": {"stroke": "transparent"},
        "axis": {
            "labelColor": MUTED,
            "titleColor": MUTED,
            "gridColor": LINE,
            "gridOpacity": 0.6,
            "domainColor": LINE,
            "tickColor": LINE,
            "labelFontSize": 12,
            "titleFontSize": 12,
        },
        "legend": {"labelColor": TEXT, "titleColor": MUTED, "orient": "top"},
        "title": {"color": TEXT},
        "text": {"color": TEXT},
    }
