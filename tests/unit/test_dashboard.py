"""The four pages of the dashboard on the real API with the example logs: no database, no model,
no cluster. Only the palette colours are used."""

import dataclasses
import re
import time
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from streamlit.testing.v1 import AppTest

from emberwatch.api import answers
from emberwatch.api.app import create_app
from emberwatch.config import load_settings
from emberwatch.dashboard import client, home, launcher, theme, ui

ROOT = Path(__file__).resolve().parents[2]
DASHBOARD = Path(theme.__file__).parent
LOG = "2026-12-19 10:00:00 INFO started\n" + "2026-12-19 10:05:00 ERROR disk full\n" * 12


@pytest.fixture
def api(tmp_path, monkeypatch):
    monkeypatch.chdir(ROOT)
    monkeypatch.setenv("EMBERWATCH_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("OLLAMA_DISABLED", "1")
    monkeypatch.setenv("OLLAMA_HOST", "http://127.0.0.1:9")
    for key in ("GROQ_API_KEY", "GEMINI_API_KEY", "OPENROUTER_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(answers, "PATH", tmp_path / "answers.json")
    s = dataclasses.replace(
        load_settings(),
        database_url="postgresql://x:y@127.0.0.1:1/none",
        readonly_database_url=None,
    )
    calls = []

    with TestClient(create_app(s)) as server:

        def send(method, url, timeout=None, **kwargs):
            calls.append((method, url.removeprefix(client.API_URL)))
            return server.request(method, url.removeprefix(client.API_URL), **kwargs)

        monkeypatch.setattr(httpx, "request", send)
        yield calls


def _page(name):
    def script(name):
        import importlib

        importlib.import_module(f"emberwatch.dashboard.{name}").render()

    return AppTest.from_function(script, args=(name,), default_timeout=60).run()


def _click(at, label):
    [button] = [b for b in at.button if b.label == label]
    button.click().run()
    assert not at.exception, at.exception


def _only_errors(at):
    return [t for t in at.toggle if t.label.startswith("Only error lines")]


def _shown(at):
    return " ".join(str(e.value) for kind in (at.markdown, at.caption, at.code) for e in kind)


def test_home_tells_what_it_is_and_asks_nothing(api):
    at = AppTest.from_file(str(DASHBOARD / "app.py"), default_timeout=60).run()
    assert not at.exception and "what broke" in at.title[0].value
    assert "What you get" in [h.value for h in at.header]
    text = re.sub(r"base64,[^\"]+", "", _shown(at))  # without the photo
    assert "F1" not in text and api == []


def test_photo_on_the_home_page_is_there_with_its_credit(api):
    at = AppTest.from_file(str(DASHBOARD / "app.py"), default_timeout=60).run()
    assert home.PHOTO.read_bytes().startswith(b"\xff\xd8")  # a JPEG
    assert 'src="data:image/jpeg;base64,' in _shown(at)
    assert home.PHOTO_CREDIT in [c.value for c in at.caption]


def test_hdfs_page_follows_the_chosen_line(api):
    at = _page("hdfs")
    assert not at.exception and "PacketResponder" in _shown(at)
    at.number_input(key="hdfs_line").set_value(1).run()
    raw = (ROOT / "demo/HDFS_sample.log").read_text().splitlines()[0]
    assert raw in [c.value for c in at.code]
    scores = at.dataframe[1].value
    assert "Random forest" in str(scores) and scores["F1"].max() == pytest.approx(0.998, abs=0.001)


def test_bgl_demo_plays_to_the_report_and_every_incident_can_be_opened(api):
    at = _page("bgl")
    assert not at.exception
    _click(at, "Play")  # no recorded answer here, so the agent works on it (by rules)
    assert ("POST", "/logs/bgl-sample/investigate") in api
    seen = [at.get("progress")[0].proto.text]
    for _ in range(3):
        _click(at, "Next")
        seen.append(at.get("progress")[0].proto.text)
    assert [s[:6] for s in seen] == ["1 of 4", "2 of 4", "3 of 4", "4 of 4"]
    assert "Likely cause" in _shown(at) and "rules, because no model" in _shown(at)
    # The explorer below has the machines of the incident, and says that they are real names.
    assert "Machines affected" in _shown(at) and "R" in _shown(at)


def test_live_page_takes_pasted_lines_and_explains_how_to_connect(api):
    at = _page("live")
    assert not at.exception and "watch --kubernetes" in _shown(at)
    at.radio(key="own_how").set_value("Paste lines").run()
    at.text_area(key="own_text").set_value(LOG).run()
    _click(at, "Analyse")
    assert [m.value for m in at.metric if m.label == "Error lines"] == ["12"]
    _click(at, "Investigate with the agent")
    assert "disk full" in _shown(at) and "Likely cause" in _shown(at)


def test_a_message_and_a_line_of_an_incident_are_shown_once(api):
    at = _page("live")
    at.radio(key="own_how").set_value("Paste lines").run()
    long = "disk full " + "while the report was written " * 5
    at.text_area(key="own_text").set_value(LOG.replace("disk full", long)).run()
    _click(at, "Analyse")
    assert [c.value for c in at.code if "disk full" in c.value] == [long.strip()]
    at.text_area(key="own_text").set_value(LOG).run()
    _click(at, "Analyse")
    assert not [c for c in at.code if "disk full" in c.value]  # its row shows all of it
    # The recorded run and the connection tips are tabs of the same page, without tables.
    incidents, around, changes = (t.value for t in at.dataframe)
    assert len(incidents) == 1 and list(around["Line"]) == list(range(1, 14))
    assert "Before" in changes and not _only_errors(at)


def test_all_error_lines_can_be_listed_when_the_lines_around_leave_some_out(api):
    at = _page("live")
    at.radio(key="own_how").set_value("Paste lines").run()
    at.text_area(key="own_text").set_value(LOG + "2026-12-19 10:05:30 ERROR disk full\n" * 60).run()
    _click(at, "Analyse")
    [only] = _only_errors(at)
    assert [len(t.value) for t in at.dataframe if "Level" in t.value] == [46]
    only.set_value(True).run()
    assert [len(t.value) for t in at.dataframe if "Level" in t.value] == [72]


def test_an_incident_has_one_table_in_view_and_the_others_folded(api):
    at = _page("live")
    at.radio(key="own_how").set_value("Paste lines").run()
    other = "2026-12-19 10:05:30 ERROR connection to the store refused\n" * 3
    at.text_area(key="own_text").set_value(LOG + other).run()
    _click(at, "Analyse")
    folded = [t for e in at.expander for t in e.dataframe]
    assert len(at.dataframe) == 3 and len(folded) == 2
    assert "2 different error messages" in _shown(at)


def test_the_switch_for_all_lines_counts_for_the_demo_too(api):
    at = _page("bgl")
    at.toggle(key="bgl_whole").set_value(True).run()
    api.clear()
    [b for b in at.button if b.label == "Play"][0].click().run()
    # There is no database here, so the page says so and does not play the extract instead.
    assert ("GET", "/logs/BGL") in api and not any("bgl-sample" in path for _, path in api)
    assert at.error and not at.get("progress")


def test_the_numbers_of_the_bgl_page_follow_the_switch(api):
    at = _page("bgl")
    assert "29,901" in _shown(at) and "half a minute" not in _shown(at)  # no recorded answer
    at.toggle(key="bgl_whole").set_value(True).run()
    assert "29,901" not in _shown(at) and "the whole log, seven months" in _shown(at)


def _live(monkeypatch, api, tmp_path, text):
    log = tmp_path / "live.log"
    log.write_text("")
    monkeypatch.setenv("LOG_FILES_ROOT", str(tmp_path))
    at = _page("live")
    at.radio(key="own_how").set_value("Follow a file").run()
    at.text_input(key="own_path").set_value("live.log").run()
    at.button(key="own_start").click().run()
    _add(log, text)
    _wait_for(at, text)
    return at, log


def _add(log, text):
    with log.open("a") as f:
        f.write(text)


def _list(at):
    return next(t.value for t in at.dataframe if "Main message" in t.value)


def _wait_for(at, text):
    """Runs the page, as its timer does, until the last line of the text was read. The page asks
    for its numbers first, so lines that come in while it is drawn count from the next time on."""
    last = text.splitlines()[-1].split(" ", 3)[3]
    for _ in range(100):
        at.run()
        if any(last in str(t.value) for t in at.dataframe if "Message (masked)" in t.value):
            at.run()
            return
        time.sleep(0.1)
    raise AssertionError(f"{last} was not read")


def test_the_list_of_a_live_log_says_the_same_as_the_numbers_above_it(api, monkeypatch, tmp_path):
    at, log = _live(monkeypatch, api, tmp_path, LOG)
    more = "2026-12-19 10:05:40 ERROR disk full\n" * 8 + "2026-12-19 10:05:41 INFO after it\n"
    _add(log, more)
    _wait_for(at, more)
    assert [m.value for m in at.metric if m.label == "Error lines"] == ["20"]
    assert list(_list(at)["Error lines"]) == [20]
    assert not [b for b in at.button if "Refresh" in b.label]


def test_a_cluster_that_cannot_be_reached_is_an_error_on_the_page(api, monkeypatch):
    monkeypatch.setattr("shutil.which", lambda name: None)
    at = _page("live")
    _click(at, "Start")
    assert "kubectl is not installed" in at.error[0].value


@pytest.mark.parametrize("name", ["hdfs", "bgl"])
def test_a_page_without_the_api_says_how_to_start_it(monkeypatch, name):
    monkeypatch.setattr(client, "API_URL", "http://127.0.0.1:9")
    at = _page(name)
    assert not at.exception and "emberwatch api" in at.error[0].value


def test_only_palette_colours_are_used():
    allowed = {c.lower() for c in theme.PALETTE.values()}
    for path in DASHBOARD.rglob("*.py"):
        found = {c.lower() for c in re.findall(r"#[0-9a-fA-F]{6}\b", path.read_text("utf-8"))}
        assert found <= allowed, f"{path.name} uses {found - allowed}"
    for key, value in theme.theme_options().items():
        if key.endswith("Color"):
            assert value.lower() in allowed, key


def test_text_of_a_log_cannot_become_markup():
    assert ui.plain("![x](http://a) <b>") == r"!\[x\](http\://a) \<b\>"
    assert "<img" not in ui.card("a", "<img src=x>", "sky")


def test_message_of_an_incident_is_shown_as_text(api):
    def script():
        from emberwatch.dashboard import ui

        ui.incident({"severity": "high", "start": None, "n_errors": 3, "layers": ["system"],
                     "template": "<script>x</script>\n\n# no heading"})  # fmt: skip

    [card] = AppTest.from_function(script).run().markdown
    assert "&lt;script&gt;x&lt;/script&gt; # no heading" in card.value


def test_charts_have_a_padding_for_each_side():
    # A single number is valid for Vega-Lite, but the chart of Streamlit stops with an error.
    assert set(ui.PADDING) == {"left", "right", "top", "bottom"}


def test_the_token_of_the_api_is_sent_only_when_there_is_one(monkeypatch):
    sent = []

    def answer(method, url, **kwargs):
        sent.append(kwargs.get("headers"))
        return httpx.Response(200, json={})

    monkeypatch.setattr(httpx, "request", answer)
    monkeypatch.delenv("API_TOKEN", raising=False)
    client.get("/results")
    monkeypatch.setenv("API_TOKEN", "abc")
    client.get("/results")
    assert sent == [None, {"Authorization": "Bearer abc"}]


def test_launcher_passes_the_theme_and_stays_on_this_machine():
    args = launcher.streamlit_args(["--server.port", "8502"])
    assert args[:3] == ["streamlit", "run", str(launcher.APP)]
    assert "--theme.base=dark" in args and args[-2:] == ["--server.port", "8502"]
    assert "--server.address=127.0.0.1" in args


def test_an_incident_is_over_after_a_whole_minute_without_errors():
    from emberwatch.dashboard.live import _quiet

    incident = {"end": "2026-12-26 15:21:00"}  # its last minute was 15:20
    assert not _quiet(incident, "2026-12-26 15:20:00")
    assert not _quiet(incident, "2026-12-26 15:21:00")  # this minute is still running
    assert _quiet(incident, "2026-12-26 15:22:00")
    assert not _quiet({"end": None}, None)
