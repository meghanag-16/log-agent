"""Request and token budgets per provider, kept on disk so that every run
shares them.

Each provider has limits per minute and per day (requests and tokens). Before a call
the router asks can_call(); after it, record() stores what was used. A 429 answer puts
the provider on cooldown until its retry-after time. Limits come from settings (the
free-tier numbers of each provider, which the user can lower or raise); headers that
report the real remaining quota tighten them further when a provider sends them.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from emberwatch.state import locked, state_dir, write_json

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Limits:
    rpm: int | None = None
    rpd: int | None = None
    tpm: int | None = None
    tpd: int | None = None
    day_tz: str = "UTC"  # when the daily quota resets (Gemini: America/Los_Angeles)
    reserve: float = 0.2  # share of the daily requests kept for the most important questions


class Budget:
    def __init__(self, path: Path | None = None, now=time.time) -> None:
        self.path = path or state_dir() / "usage.json"
        self.now = now
        self.state: dict = self._load()

    # -- storage -------------------------------------------------------------------

    def _load(self) -> dict:
        try:
            state = json.loads(self.path.read_text(encoding="utf-8"))
            return state if isinstance(state, dict) else {}
        except FileNotFoundError:
            return {}
        except ValueError:
            log.warning("%s is damaged; today's use of the cloud models is counted anew", self.path)
            return {}

    def _change(self, provider: str, limits: Limits, change: Callable[[dict], None]) -> None:
        """Counts on top of what other programs counted meanwhile. A file that cannot be
        written must not cost an answer that a model already gave."""
        try:
            with locked(self.path):
                self.state = self._load()
                change(self._entry(provider, limits))
                write_json(self.path, self.state)
        except OSError as exc:
            log.warning("the use of %s could not be saved: %s", provider, exc)
            change(self._entry(provider, limits))

    def _day(self, limits: Limits) -> str:
        return datetime.fromtimestamp(self.now(), ZoneInfo(limits.day_tz)).strftime("%Y-%m-%d")

    def _entry(self, provider: str, limits: Limits) -> dict:
        e = self.state.setdefault(provider, {})
        day = self._day(limits)
        if e.get("day") != day:
            e.update(day=day, requests=0, tokens=0)
        cutoff = self.now() - 60
        e["minute"] = [x for x in e.get("minute", []) if x[0] > cutoff]
        return e

    # -- checks --------------------------------------------------------------------

    def can_call(
        self, provider: str, limits: Limits, est_tokens: int, priority: str = "fix"
    ) -> tuple[bool, str]:
        """Whether a call fits every limit now; the reason when it does not."""
        with suppress(OSError):  # else the counts known so far
            self.state = self._load()
        e = self._entry(provider, limits)
        until = e.get("cooldown_until", 0)
        if until > self.now():
            return False, f"rate limited for {int(until - self.now())} more s"
        minute_req = len(e["minute"])
        minute_tok = sum(x[1] for x in e["minute"])
        if limits.rpm is not None and minute_req + 1 > limits.rpm:
            return False, f"{minute_req}/{limits.rpm} requests this minute"
        if limits.tpm is not None and minute_tok + est_tokens > limits.tpm:
            return False, f"{minute_tok + est_tokens}/{limits.tpm} tokens this minute"
        if limits.rpd is not None:
            cap = limits.rpd
            if priority != "fix":  # lower-priority work may not use the reserve
                cap = int(limits.rpd * (1 - limits.reserve))
            if e["requests"] + 1 > cap:
                return False, f"{e['requests']}/{cap} requests today"
        if limits.tpd is not None and e["tokens"] + est_tokens > limits.tpd:
            return False, f"{e['tokens'] + est_tokens}/{limits.tpd} tokens today"
        remaining = e.get("header_remaining_requests")
        if remaining is not None and remaining <= 0 and e.get("header_reset", 0) > self.now():
            return False, "provider reports no requests left"
        return True, ""

    # -- updates -------------------------------------------------------------------

    def record(self, provider: str, limits: Limits, tokens: int) -> None:
        def add(e: dict) -> None:
            e["requests"] += 1
            e["tokens"] += tokens
            e["minute"].append([self.now(), tokens])

        self._change(provider, limits, add)

    def cooldown(self, provider: str, limits: Limits, seconds: float) -> None:
        until = self.now() + max(1.0, seconds)
        self._change(provider, limits, lambda e: e.update(cooldown_until=until))

    def from_headers(self, provider: str, limits: Limits, headers: dict[str, str]) -> None:
        """Groq-style x-ratelimit-remaining-requests / x-ratelimit-reset-requests."""
        h = {k.lower(): v for k, v in headers.items()}
        remaining = h.get("x-ratelimit-remaining-requests")
        if remaining is None:
            return
        try:
            left = int(float(remaining))
        except (ValueError, OverflowError):
            return
        reset = self.now() + _duration(h.get("x-ratelimit-reset-requests", "60s"))
        self._change(
            provider, limits, lambda e: e.update(header_remaining_requests=left, header_reset=reset)
        )

    def report(self, limits_by_provider: dict[str, Limits]) -> list[dict]:
        out = []
        for name, limits in limits_by_provider.items():
            e = self._entry(name, limits)
            day_end = datetime.strptime(e["day"], "%Y-%m-%d").replace(
                tzinfo=ZoneInfo(limits.day_tz)
            ) + timedelta(days=1)
            out.append(
                {
                    "provider": name,
                    "requests_today": e["requests"],
                    "requests_per_day": limits.rpd,
                    "tokens_today": e["tokens"],
                    "tokens_per_day": limits.tpd,
                    "requests_this_minute": len(e["minute"]),
                    "requests_per_minute": limits.rpm,
                    "resets_at": day_end.astimezone(UTC).isoformat(timespec="minutes"),
                    "cooldown_s": max(0, int(e.get("cooldown_until", 0) - self.now())),
                }
            )
        return out


def _duration(text: str) -> float:
    """Groq reset values such as '2m59.56s', '7.66s' or '120ms' in seconds."""
    total, num = 0.0, ""
    i = 0
    while i < len(text):
        ch = text[i]
        if ch.isdigit() or ch == ".":
            num += ch
        elif text.startswith("ms", i):
            total += float(num or 0) / 1000
            num = ""
            i += 1
        elif ch in "hms":
            total += float(num or 0) * {"h": 3600, "m": 60, "s": 1}[ch]
            num = ""
        i += 1
    if num:
        total += float(num)
    return total
