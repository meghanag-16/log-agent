"""Turns the timestamp fields of a parsed line into a datetime.

Each format writes time differently (epoch seconds, two-digit years, no year at
all). Formats without a year are given NO_YEAR, a leap year so that Feb 29 parses; after()
moves them on when a log crosses New Year. Times are kept as written, without a zone;
only a time that names its zone is converted to UTC.
"""

from __future__ import annotations

from datetime import UTC, datetime

from emberwatch.logs.formats import Record

NO_YEAR = 2000

# format name -> (fields joined with a space, strptime pattern); "epoch" = Unix seconds
_PATTERNS: dict[str, tuple[tuple[str, ...], str]] = {
    "HDFS": (("Date", "Time"), "%y%m%d %H%M%S"),
    "Hadoop": (("Date", "Time"), "%Y-%m-%d %H:%M:%S,%f"),
    "Zookeeper": (("Date", "Time"), "%Y-%m-%d %H:%M:%S,%f"),
    "Spark": (("Date", "Time"), "%y/%m/%d %H:%M:%S"),
    "BGL": (("Time",), "%Y-%m-%d-%H.%M.%S.%f"),
    "HPC": (("Time",), "epoch"),
    "Thunderbird": (("Timestamp",), "epoch"),
    "Windows": (("Date", "Time"), "%Y-%m-%d %H:%M:%S"),
    "OpenStack": (("Date", "Time"), "%Y-%m-%d %H:%M:%S.%f"),
    "Apache": (("Time",), "%a %b %d %H:%M:%S %Y"),
    "HealthApp": (("Time",), "%Y%m%d-%H:%M:%S:%f"),
    "Android": (("Date", "Time"), "%m-%d %H:%M:%S.%f"),
    "Linux": (("Month", "Date", "Time"), "%b %d %H:%M:%S"),
    "Mac": (("Month", "Date", "Time"), "%b %d %H:%M:%S"),
    "OpenSSH": (("Date", "Day", "Time"), "%b %d %H:%M:%S"),
    "Proxifier": (("Time",), "%m.%d %H:%M:%S"),
    "python-asctime": (("Date", "Time"), "%Y-%m-%d %H:%M:%S,%f"),
    "spring-boot": (("Date", "Time"), "%Y-%m-%d %H:%M:%S.%f"),
    "log4j": (("Date", "Time"), "%Y-%m-%d %H:%M:%S,%f"),
    "datetime-level": (("Date", "Time"), "%Y-%m-%d %H:%M:%S,%f"),
    "nginx-error": (("Date", "Time"), "%Y/%m/%d %H:%M:%S"),
    "access": (("Time",), "%d/%b/%Y:%H:%M:%S %z"),
}


def parse_timestamp(rec: Record) -> datetime | None:
    """The line's time, or None when the format has no time or the value does not parse."""
    spec = _PATTERNS.get(rec.format)
    if spec is None:
        return _any_time(rec.timestamp)
    keys, pattern = spec
    if any(not rec.fields.get(k) for k in keys):
        return None
    text = " ".join(rec.fields[k] for k in keys)
    if pattern == "epoch":
        try:
            seconds = int(text)
            if seconds < 86_400:  # 1 Jan 1970: the machine's clock was not set
                return None
            return datetime.fromtimestamp(seconds, UTC).replace(tzinfo=None)
        except (ValueError, OverflowError, OSError):
            return None
    # The same layout often comes with another time style (no milliseconds, a dot
    # instead of a comma), so a value the format's own pattern rejects gets a second try.
    return _strptime(text, pattern) or _any_time(text)


def after(ts: datetime | None, last: datetime | None) -> datetime | None:
    """ts, moved to the right year for logs that write none: such a log that goes from
    December to January is in the next year, not eleven months back."""
    if ts is None or last is None or ts.year != NO_YEAR or last.year < NO_YEAR:
        return ts
    year = last.year + (1 if last.month == 12 and ts.month == 1 else 0)
    try:
        return ts.replace(year=year)
    except ValueError:  # 29 February in a year without one
        return ts.replace(year=year, month=3, day=1)


def _naive(dt: datetime) -> datetime:
    return dt.astimezone(UTC).replace(tzinfo=None) if dt.tzinfo else dt


def _strptime(text: str, pattern: str) -> datetime | None:
    try:
        if "%Y" not in pattern and "%y" not in pattern:
            return datetime.strptime(f"{NO_YEAR} {text}", f"%Y {pattern}")
        return _naive(datetime.strptime(text, pattern))
    except (ValueError, OverflowError):
        return None


def _any_time(text: str | None) -> datetime | None:
    """A time in one of the common styles: ISO 8601, Unix seconds or milliseconds (JSON
    logs), slashes instead of dashes, access-log style, syslog style."""
    if not text:
        return None
    text = text.strip()
    if text.replace(".", "", 1).isdecimal() and len(text) <= 30:
        seconds = float(text)
        while seconds > 1e11:  # milli-, micro- or nanoseconds
            seconds /= 1000
        if seconds < 86_400:
            return None
        return datetime.fromtimestamp(seconds, UTC).replace(tzinfo=None)
    try:
        return _naive(datetime.fromisoformat(text.replace(",", ".").replace("/", "-")))
    except (ValueError, OverflowError):
        pass
    return _strptime(text, "%d/%b/%Y:%H:%M:%S %z") or _strptime(text, "%b %d %H:%M:%S")
