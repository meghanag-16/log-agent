"""Webhook alerts: what is sent, to whom, how often, and what happens when it fails."""

import httpx
import pytest

from emberwatch.alerts import AlertError, IncidentWatch, Webhook, load_webhook, payload
from emberwatch.detection.incidents import find_incidents
from emberwatch.pipeline.analysis import Analyzer

SLACK = "https://hooks.slack.com/services/T0/B0/secret"
ERROR = "2026-12-19 10:{:02d}:{:02d} ERROR user 7 at 10.0.0.7: <!channel> disk full"


def _found(lines):
    analyzer = Analyzer()
    analyzer.feed(lines)
    analyzer.flush()
    a = analyzer.result()
    return find_incidents(a.windows, 1), {p.template_id: p for p in a.patterns}


def test_a_growing_incident_is_sent_once_and_again_when_it_gets_worse(monkeypatch):
    sent = []
    monkeypatch.setattr(
        httpx, "post", lambda url, json, timeout: sent.append(json) or httpx.Response(200)
    )
    watch = IncidentWatch("shop.log", Webhook("http://127.0.0.1/hook", "medium"))
    lines = [f"2026-12-19 09:{m:02d}:00 INFO order {m}" for m in range(60)]
    lines += [ERROR.format(5, s) for s in range(3)]
    [first] = watch.update(*_found(lines))
    assert watch.update(*_found([*lines, ERROR.format(6, 0)])) == []  # it only got longer
    fatal = "2026-12-19 10:07:00 FATAL disk full, stopping"
    [worse] = watch.update(*_found([*lines, *[fatal] * 20]))
    assert (first.severity, worse.severity) == ("medium", "critical")
    assert watch.n_sent == len(sent) == 2
    assert sent[0]["incident"]["severity"] == "medium" and "10.0.0.7" not in str(sent)
    # Hours later the same error is a new incident.
    later = [ln.replace(" 10:05", " 15:05") for ln in lines[-3:]]
    assert len(watch.update(*_found([*lines, *[fatal] * 20, *later]))) == 1


def test_low_severity_is_not_sent_and_a_dead_webhook_does_not_stop_the_watch(monkeypatch):
    failures = []

    def post(url, json, timeout):
        raise httpx.ConnectError(f"cannot connect to {url}")

    monkeypatch.setattr(httpx, "post", post)
    found = _found([ERROR.format(5, s) for s in range(3)])
    severity = found[0][0].severity
    assert severity in ("medium", "low")
    quiet = IncidentWatch("a.log", Webhook(SLACK, "critical"), failures.append)
    assert len(quiet.update(*found)) == 1 and failures == []
    watch = IncidentWatch("a.log", Webhook(SLACK, severity), failures.append)
    assert len(watch.update(*found)) == 1 and watch.n_sent == 0
    assert "cannot be reached" in failures[0] and "secret" not in failures[0]
    monkeypatch.setattr(httpx, "post", lambda *a, **k: httpx.Response(404, text="no_service"))
    with pytest.raises(AlertError, match="HTTP 404: no_service"):
        Webhook(SLACK).send("x")


def test_log_text_cannot_ping_a_channel():
    text = "<!channel> @everyone " + "x" * 5000
    slack = payload(SLACK, text)
    assert slack["text"].startswith("&lt;!channel&gt;")
    discord = payload("https://discord.com/api/webhooks/1/x", text)
    assert discord["allowed_mentions"] == {"parse": []} and len(discord["content"]) <= 2000
    # A host that only looks like Slack gets the general form.
    assert "incident" in payload("https://hooks.slack.com.example.org/x", text)


def test_settings_that_cannot_work_are_refused(monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", " ")
    assert load_webhook() is None
    monkeypatch.setenv("ALERT_WEBHOOK_URL", SLACK)
    assert load_webhook() == Webhook(SLACK, "high")
    monkeypatch.setenv("ALERT_MIN_SEVERITY", "urgent")
    with pytest.raises(ValueError, match="ALERT_MIN_SEVERITY"):
        load_webhook()
    monkeypatch.setenv("ALERT_MIN_SEVERITY", "")
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "hooks.slack.com/x")
    with pytest.raises(ValueError, match="must start with"):
        load_webhook()


def test_an_alert_that_failed_is_sent_when_the_webhook_is_back(monkeypatch):
    sent, told, up = [], [], []

    def post(url, json, timeout):
        if not up:
            raise httpx.ConnectError("down")
        sent.append(json)
        return httpx.Response(200)

    monkeypatch.setattr(httpx, "post", post)
    watch = IncidentWatch("a.log", Webhook("http://127.0.0.1/hook", "low"), told.append)
    found = _found([ERROR.format(5, s) for s in range(3)])
    watch.update(*found)
    watch.update(*found)
    assert len(told) == 1 and "tried again" in told[0]  # not once per try
    up.append(True)
    assert watch.update(*found) == [] and len(sent) == watch.n_sent == 1
    watch.update(*found)
    assert len(sent) == 1
