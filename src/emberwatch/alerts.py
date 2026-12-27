"""Webhook alerts for new incidents of a live log.

ALERT_WEBHOOK_URL (in ~/.emberwatch/config.env or the environment) is an incoming webhook of
Slack or Discord, or any address that takes a JSON POST. ALERT_MIN_SEVERITY (default high)
is the lowest severity that is sent. Messages hold masked text only.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import httpx

from emberwatch import tracing
from emberwatch.detection.incidents import SEVERITIES, Incident
from emberwatch.pipeline.analysis import Pattern

log = logging.getLogger(__name__)
TIMEOUT = 10.0
MAX_WAITING = 50  # alerts kept while the webhook does not answer
MAX_CHARS = 1900  # Discord refuses messages of more than 2,000 characters


class AlertError(RuntimeError):
    """The webhook could not be reached or refused the message."""


@dataclass(frozen=True)
class Webhook:
    url: str
    min_severity: str = "high"

    def wants(self, severity: str) -> bool:
        return SEVERITIES.index(severity) <= SEVERITIES.index(self.min_severity)

    def send(self, text: str, facts: dict[str, Any] | None = None) -> None:
        try:
            r = httpx.post(self.url, json=payload(self.url, text, facts), timeout=TIMEOUT)
        except (httpx.HTTPError, httpx.InvalidURL) as exc:
            # The address holds the secret of the webhook, so it is not in the message.
            raise AlertError(f"the alert webhook cannot be reached: {type(exc).__name__}") from exc
        if r.status_code >= 400:
            raise AlertError(f"the alert webhook answered HTTP {r.status_code}: {r.text[:200]}")


def load_webhook() -> Webhook | None:
    url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        return None
    severity = os.getenv("ALERT_MIN_SEVERITY", "high").strip().lower() or "high"
    if severity not in SEVERITIES:
        raise ValueError(f"ALERT_MIN_SEVERITY must be one of {', '.join(SEVERITIES)}")
    if urlsplit(url).scheme not in ("http", "https"):
        raise ValueError("ALERT_WEBHOOK_URL must start with https:// or http://")
    return Webhook(url, severity)


def payload(url: str, text: str, facts: dict[str, Any] | None = None) -> dict[str, Any]:
    """The JSON the receiver expects. Log text must not be able to ping a whole channel:
    Slack reads <!channel> as such, Discord @everyone."""
    host = urlsplit(url).hostname or ""
    text = text[:MAX_CHARS]
    if host == "discord.com" or host.endswith((".discord.com", "discordapp.com")):
        return {"content": text, "allowed_mentions": {"parse": []}}
    if host.endswith("slack.com"):
        return {"text": text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")}
    return {"text": text, "incident": facts or {}}


def describe(i: Incident, patterns: dict[int, Pattern], log_name: str) -> str:
    when = f"since {i.start:%Y-%m-%d %H:%M}" if i.start else f"from line {i.first_line}"
    lines = [f"[{i.severity}] {log_name}: {i.n_errors:,} error lines {when}"]
    if i.patterns:
        main = patterns[i.patterns[0]]
        lines += [main.template[:500], f"problem id: {main.fingerprint}"]
    else:
        lines.append("line volume or mix of patterns unlike the rest of the log")
    return "\n".join(lines)


class IncidentWatch:
    """Which incidents of a growing log are new. The number of an incident changes when
    others are found and its start can move, so incidents are told apart by their time (or
    lines): one that overlaps an incident reported before is the same. It is reported again
    only when it became more severe."""

    def __init__(
        self,
        log_name: str,
        webhook: Webhook | None = None,
        on_failure: Callable[[str], None] = log.warning,
    ) -> None:
        self.log_name = log_name
        self._webhook = webhook
        self._on_failure = on_failure
        self._told: list[tuple[Any, Any, int]] = []  # start, end, severity rank
        self._unsent: list[tuple[str, dict[str, Any]]] = []
        self._failure = ""  # told once, not with every try
        self.n_sent = 0

    def update(self, incidents: list[Incident], patterns: dict[int, Pattern]) -> list[Incident]:
        """The incidents that are new or worse than when they were last reported; those the
        webhook wants are sent."""
        news = []
        for i in incidents:
            span = (i.start, i.end) if i.start else (i.first_line, i.last_line + 1)
            rank = SEVERITIES.index(i.severity)
            same = [t for t in self._told if t[0] < span[1] and span[0] < t[1]]
            best = min((t[2] for t in same), default=len(SEVERITIES))
            self._told = [t for t in self._told if t not in same]
            self._told.append(
                (min([span[0], *(t[0] for t in same)]), max([span[1], *(t[1] for t in same)]),
                 min(best, rank))
            )  # fmt: skip
            if rank < best:
                news.append(i)
        for i in news:
            tracing.event(
                "new incident", {"log": self.log_name, "severity": i.severity},
                describe(i, patterns, self.log_name),
            )  # fmt: skip
            if self._webhook and self._webhook.wants(i.severity):
                facts = {
                    "log": self.log_name, "severity": i.severity, "n_errors": i.n_errors,
                    "start": str(i.start) if i.start else None, "first_line": i.first_line,
                }  # fmt: skip
                self._unsent.append((describe(i, patterns, self.log_name), facts))
        self.send_waiting()
        return news

    def send_waiting(self) -> None:
        """Alerts in order. One that fails stays and is tried again with the next lines; the
        log goes on being watched."""
        while self._unsent:
            try:
                self._webhook.send(*self._unsent[0])
            except AlertError as exc:
                del self._unsent[:-MAX_WAITING]
                if str(exc) != self._failure:
                    self._failure = str(exc)
                    self._on_failure(f"{exc}; the alert is kept and tried again")
                return
            self._unsent.pop(0)
            self._failure = ""
            self.n_sent += 1
