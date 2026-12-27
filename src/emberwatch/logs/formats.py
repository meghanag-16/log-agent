"""Log line formats: a registry, automatic detection, and one parsed record per line.

Each format is a header pattern in the style of the Loghub benchmark: fields written as
<Name> and the message as <Content>, with regex syntax allowed between them. The
sixteen system formats are the ones published with the Loghub benchmark settings
(github.com/logpai/logparser, Drain benchmark); the application formats cover common
Python, Java, Node and web server layouts. A file is matched against every format and the
one that parses most of its first lines wins; lines that fit no format are still read,
with the whole line as the message.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from contextlib import suppress
from dataclasses import dataclass, field
from http import HTTPStatus

# name -> header pattern. Field names follow Loghub; only Level, Component, Content and
# the time fields are used beyond display.
LOGHUB_FORMATS: dict[str, str] = {
    "HDFS": r"<Date> <Time> <Pid> <Level> <Component>: <Content>",
    "Hadoop": r"<Date> <Time> <Level> \[<Process>\] <Component>: <Content>",
    "Spark": r"<Date> <Time> <Level> <Component>: <Content>",
    "Zookeeper": r"<Date> <Time> - <Level>  \[<Node>:<Component>@<Id>\] - <Content>",
    "BGL": r"<Label> <Timestamp> <Date> <Node> <Time> <NodeRepeat> <Type> <Component> "
    r"<Level> <Content>",
    "HPC": r"<LogId> <Node> <Component> <State> <Time> <Flag> <Content>",
    "Thunderbird": r"<Label> <Timestamp> <Date> <User> <Month> <Day> <Time> <Location> "
    r"<Component>(\[<PID>\])?: <Content>",
    "Windows": r"<Date> <Time>, <Level>                  <Component>    <Content>",
    "Linux": r"<Month> <Date> <Time> <Host> <Component>(\[<PID>\])?: <Content>",
    "Android": r"<Date> <Time>  <Pid>  <Tid> <Level> <Component>: <Content>",
    "HealthApp": r"<Time>\|<Component>\|<Pid>\|<Content>",
    "Apache": r"\[<Time>\] \[<Level>\] <Content>",
    "Proxifier": r"\[<Time>\] <Program> - <Content>",
    "OpenSSH": r"<Date> <Day> <Time> <Component> sshd\[<Pid>\]: <Content>",
    "OpenStack": r"<Logrecord> <Date> <Time> <Pid> <Level> <Component> \[<ADDR>\] <Content>",
    "Mac": r"<Month>  <Date> <Time> <User> <Component>\[<PID>\]( \(<Address>\))?: <Content>",
}
# Loghub names the Linux host field "Level"; it is renamed Host here so that it is not
# read as a severity.

APP_FORMATS: dict[str, str] = {
    # logging.basicConfig(format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    "python-asctime": r"<Date> <Time> - <Component> - <Level> - <Content>",
    # logging default: "%(levelname)s:%(name)s:%(message)s"
    "python-default": r"<Level>:<Component>:<Content>",
    # 2026-12-19 10:00:00.123 ERROR 1234 --- [main] c.e.Foo : message (Spring Boot)
    "spring-boot": r"<Date> <Time> +<Level> <Pid> --- \[<Thread>\] <Component> +: <Content>",
    # 2026-12-19 10:00:00,123 ERROR [main] com.example.Foo - message (log4j, logback)
    "log4j": r"<Date> <Time> <Level> +\[<Thread>\] <Component> - <Content>",
    # 2026-12-19 10:00:00 ERROR message  /  2026-12-19 10:00:00,123 [ERROR] message
    "datetime-level": r"<Date> <Time> \[?<Level>\]?:? <Content>",
    # nginx error log: 2026/12/19 10:00:00 [error] 12#7: *1 connect() failed (111: ...)
    "nginx-error": r"<Date> <Time> \[<Level>\] <Pid>#<Tid>: <Content>",
    # Apache and nginx access logs: 10.0.0.1 - - [19/Dec/2026:10:00:00 +0000] "GET / ..." 200 5
    "access": r"<Host> <Ident> <User> \[<Time>\] <Content>",
    # PostgreSQL: 2026-12-19 10:00:00.123 UTC [69] ERROR:  relation "orders" does not exist
    "postgres": r"<Date> <Time> <Zone> \[<Pid>\] <Level>: <Content>",
    # journalctl -o short-iso: 2026-12-19T10:00:00+0000 node-1 kubelet[791]: message
    "journal": r"<Timestamp> <Host> <Component>(\[<PID>\])?: <Content>",
    # 2026-12-19T10:00:00.123Z ERROR message  /  [2026-12-19 10:00:00] ERROR: message
    "iso-level": r"\[?<Timestamp>\]? \[?<Level>\]?:? <Content>",
}

# Many containers in one stream, as `kubectl logs --prefix --timestamps` writes it. Behind the
# prefix each container writes its own format.
KUBERNETES = "kubernetes"
_POD_TIME = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)) (.*)$")
# The header of klog, which the parts of Kubernetes use: E1219 10:00:00.123456  791 file.go:12]
_LOGFMT = re.compile(r'time="[^"]*" level=(\w+) (.*)$')  # containerd and Docker
_KLOG = re.compile(r"([IWEF])\d{4} \d\d:\d\d:\d\d\.\d+ +\d+ [^\s\]]+:\d+\] (.*)$")
_POD = re.compile(r"\[pod/(?P<Pod>[^/\]\s]+)/(?P<Container>[^/\]\s]+)\] ?(?P<Rest>.*)$")

FORMATS: dict[str, str] = {**LOGHUB_FORMATS, **APP_FORMATS}

LEVELS = {
    "TRACE": "DEBUG", "DEBUG": "DEBUG", "FINE": "DEBUG", "V": "DEBUG", "D": "DEBUG",
    "INFO": "INFO", "I": "INFO", "NOTICE": "INFO", "INFORMATION": "INFO",
    "WARN": "WARN", "WARNING": "WARN", "W": "WARN",
    "ERROR": "ERROR", "ERR": "ERROR", "E": "ERROR", "SEVERE": "ERROR",
    "FATAL": "FATAL", "F": "FATAL", "CRITICAL": "FATAL", "CRIT": "FATAL", "PANIC": "FATAL",
    "ALERT": "FATAL", "EMERG": "FATAL", "EMERGENCY": "FATAL", "FAILURE": "ERROR",
    "DPANIC": "ERROR", "VERBOSE": "DEBUG",
    "LOG": "INFO", "STATEMENT": "INFO", "DETAIL": "INFO", "HINT": "INFO", "CONTEXT": "INFO",
}  # fmt: skip
SEVERITY = {"DEBUG": 0, "INFO": 1, "WARN": 2, "ERROR": 3, "FATAL": 4}
_LEVEL_NAMES = "TRACE|DEBUG|INFO|NOTICE|WARN(?:ING)?|ERROR|SEVERE|FATAL|CRITICAL|PANIC"
# A level in a line without a known header: marked as one in any case ("[error]",
# "level=warn", "error: ..." at the start), or a capitalised level word before the message
# starts. "No ERROR found" has a word of the message in front of it, so it has no level.
_LEVEL_MARKED = re.compile(
    rf"(?i)\[\s*({_LEVEL_NAMES})\s*\]|\b(?:level|severity|lvl)[\"']?\s*[=:]\s*[\"']?"
    rf"({_LEVEL_NAMES}|err|crit)\b|^\s*({_LEVEL_NAMES}):"
)
_LEVEL_WORD = re.compile(rf"(?<![\w.-])({_LEVEL_NAMES})(?![\w.-])")
_MESSAGE_WORD = re.compile(r"(?:^|\s)[A-Za-z][a-z']+(?=\s)")
_TIMESTAMP = re.compile(
    r"\d{4}[-/]\d{2}[-/]\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|\s?[+-]\d{2}:?\d{2})?"
    r"|\d{2}/[A-Z][a-z]{2}/\d{4}:\d{2}:\d{2}:\d{2}(?: [+-]\d{4})?"
    r"|\b[A-Z][a-z]{2} [ \d]\d \d{2}:\d{2}:\d{2}\b"
)
_HTTP_STATUS = re.compile(r'^("(?:[^"\\]|\\.)*") (\d{3}) (\d+|-)')
# An answer with a 5xx status in a program's own log. Uvicorn, the server of this project's
# API, writes these lines as INFO.
_SERVER_ERROR = re.compile(r'"[A-Z]+ [^"]* HTTP/[\d.]+" 5\d\d\b')
_JSON_LEVEL = ("level", "levelname", "severity", "lvl", "log.level")
_JSON_MESSAGE = ("message", "msg", "log", "text", "event", "jsonPayload.message")
# What went wrong, next to a message that only says what was tried.
_JSON_ERROR = ("error", "err", "error.message", "err.message")
# pino and bunyan, the usual loggers of Node.js, write the level as a number.
_NUMBER_LEVELS = {"10": "DEBUG", "20": "DEBUG", "30": "INFO", "40": "WARN", "50": "ERROR",
                  "60": "FATAL"}  # fmt: skip
_JSON_TIME = ("timestamp", "time", "ts", "@timestamp", "asctime", "datetime")
_JSON_COMPONENT = ("logger", "name", "logger_name", "component", "module", "source")


LOOSE_MAX_CHARS = 2_000  # a longer line that fits no header is read as plain text
# The whole run of spaces between two fields. Letting a field take a part of the run would
# make a line with a few thousand spaces take hours.
_GAP = r"(?<!\s)\s++"


def _content(before: str) -> str:
    """The message field. A header may end the line: 34,470 BGL lines have no message."""
    return r"(?:\s+(?P<Content>.*))?" if before.endswith(" ") else "(?P<Content>.*)"


def compile_loose(fmt: str) -> re.Pattern[str]:
    """A looser regex, used only for lines the strict regex rejects, such as a Zookeeper
    thread name with spaces in it. A field that ends at a literal ("]", ":", " - ", ...)
    may contain spaces; a field followed only by spaces and the next field may not. The Loghub
    benchmark lets every field match anything lazily, which backtracks for many seconds
    per line on a long line that fits no header (a stack frame under a Mac log line)."""
    parts = re.split(r"(<[^<>]+>)", fmt)
    out = []
    for i, part in enumerate(parts):
        if part.startswith("<") and part.endswith(">") and len(part) > 2:
            name = part[1:-1]
            after = parts[i + 1] if i + 1 < len(parts) else ""
            if name == "Content":
                out.append(_content(parts[i - 1]))
            elif not after.strip():  # only spaces before the next field
                out.append(f"(?P<{name}>\\S*?)")
            else:
                out.append(f"(?P<{name}>.*?)")
        else:
            if parts[i + 1 : i + 2] == ["<Content>"]:
                part = part.rstrip(" ")  # added back by _content()
            out.append(re.sub(r" +\+?", lambda _: _GAP, part))
    return re.compile("^" + "".join(out) + "$")


def compile_format(fmt: str) -> re.Pattern[str]:
    """A Loghub-style header pattern as a regex with one named group per field.

    A field ends at the next space, or, when the pattern closes a bracket or a bar right
    after it, at that character; so a field never swallows the next one, which keeps
    matching fast and lets detection tell close formats apart.
    """
    parts = re.split(r"(<[^<>]+>)", fmt)
    out = []
    for i, part in enumerate(parts):
        if part.startswith("<") and part.endswith(">") and len(part) > 2:
            name = part[1:-1]
            after = parts[i + 1] if i + 1 < len(parts) else ""
            if name == "Content":
                out.append(_content(parts[i - 1]))
            elif after.startswith(r"\]"):
                out.append(f"(?P<{name}>[^\\]]+?)")
            elif after.startswith(r"\|"):
                out.append(f"(?P<{name}>[^|]*?)")
            elif after[:1] in (",", ":", "@", "(") or after.startswith(r"\["):
                out.append(f"(?P<{name}>\\S+?)")
            else:
                out.append(f"(?P<{name}>\\S+)")
        else:
            if parts[i + 1 : i + 2] == ["<Content>"]:
                part = part.rstrip(" ")  # added back by _content()
            out.append(re.sub(" +", r"\\s+", part))
    return re.compile("^" + "".join(out) + "$")


_MONTHS = {"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}
_DAYS = {"mon", "tue", "wed", "thu", "fri", "sat", "sun"}


def _plausible(name: str, value: str) -> bool:
    """Whether a field value looks like what its name says (used to pick a format)."""
    v = value.strip("[]").lower()
    if name == "Level":
        return normalize_level(value) is not None
    if name == "Month":
        return v[:3] in _MONTHS
    if name == "Day":
        return v[:3] in _DAYS or v.isdecimal()
    if name in ("Pid", "PID", "Tid", "Id", "LogId", "Flag"):
        return v.isdecimal()
    if name == "Date":  # Loghub puts the month name in Date for some formats
        return any(c.isdecimal() for c in v) or v[:3] in _MONTHS
    if name in ("Time", "Timestamp"):
        return any(c.isdecimal() for c in v)
    if name == "Host":  # "<time> ERROR worker: message" has a level there
        return normalize_level(value) is None
    return True


CHECKED = {"Level", "Month", "Day", "Pid", "PID", "Tid", "Id", "LogId", "Flag", "Date", "Time",
           "Timestamp"}  # fmt: skip


def _specificity(name: str) -> tuple[int, int]:
    """Tie-break between formats that parse a file equally well: more checked fields
    first, then more literal text in the pattern."""
    rx = COMPILED[name]
    checked = sum(1 for g in rx.groupindex if g in CHECKED)
    literal = len(re.sub(r"<[^<>]+>|\\.|[\s()?\[\]|]", "", FORMATS[name]))
    return checked, literal


def _no_header(name: str, m: re.Match[str]) -> bool:
    """Whether an application header matched words of the message: "server started" where
    the level belongs, or "panic: runtime error: ..." read as date, time and level."""
    if name in LOGHUB_FORMATS:
        return False
    fields = m.groupdict()
    return any(
        not _plausible(k, fields[k])
        for k in ("Level", "Date", "Time", "Timestamp", "Host")
        if k in fields
    )


def _score(name: str, line: str) -> float:
    m = COMPILED[name].match(line)
    if not m or _no_header(name, m):
        return 0.0
    checked = [(k, v) for k, v in m.groupdict().items() if v is not None and k != "Content"]
    if not checked:
        return 1.0
    return sum(_plausible(k, v) for k, v in checked) / len(checked)


COMPILED: dict[str, re.Pattern[str]] = {name: compile_format(f) for name, f in FORMATS.items()}
LOOSE: dict[str, re.Pattern[str]] = {name: compile_loose(f) for name, f in FORMATS.items()}


@dataclass
class Record:
    line_no: int
    raw: str
    content: str
    level: str | None = None  # DEBUG, INFO, WARN, ERROR, FATAL or None
    timestamp: str | None = None
    component: str | None = None
    fields: dict[str, str] = field(default_factory=dict)
    format: str = "plain"

    @property
    def severity(self) -> int:
        return SEVERITY.get(self.level or "", -1)


def normalize_level(value: str | None) -> str | None:
    if not value:
        return None
    return LEVELS.get(value.strip("[]: ").upper())


def _from_match(name: str, m: re.Match[str], line_no: int, raw: str) -> Record:
    groups = {k: (v or "").strip() for k, v in m.groupdict().items() if v is not None}
    stamp = " ".join(
        groups[k] for k in ("Timestamp", "Month", "Day", "Date", "Time") if groups.get(k)
    )
    level = normalize_level(groups.get("Level"))
    content = groups.get("Content", "")
    if name == "access":
        content, level = _access(content)
    elif level is None and name not in LOGHUB_FORMATS:  # a level word in the message
        level = _level_in(content)
    if name == "postgres":  # its FATAL ends one connection; what ends the server is PANIC
        level = {"FATAL": "ERROR", "PANIC": "FATAL"}.get(groups["Level"], level)
    if name == "journal" and (inner := _KLOG.match(content) or _LOGFMT.match(content)):
        level, content = normalize_level(inner[1]), inner[2]
    return Record(
        line_no=line_no,
        raw=raw,
        content=content,
        level=level,
        timestamp=stamp or None,
        component=groups.get("Component") or groups.get("Program"),
        fields=groups,
        format=name,
    )


def _access(content: str) -> tuple[str, str]:
    """An access-log line as request, status and size (referrer and browser cut off), and
    its level: a 5xx answer is a server error, anything else is normal traffic. The status
    gets its name, because patterns hide numbers: "200 OK" and "502 Bad Gateway" are two
    patterns, 200 and 502 would be one."""
    m = _HTTP_STATUS.match(content)
    if not m:
        return content, "INFO"
    request, status, size = m.groups()
    with suppress(ValueError):  # a status without a name, such as 499 of nginx
        status += f" {HTTPStatus(int(status)).phrase}"
    return f"{request} {status} {size}", "ERROR" if status.startswith("5") else "INFO"


def _level_in(text: str) -> str | None:
    head = text[:100]
    m = _LEVEL_MARKED.search(head)
    if m:
        return normalize_level(next(g for g in m.groups() if g))
    m = _LEVEL_WORD.search(head)
    if m is None or _MESSAGE_WORD.search(_TIMESTAMP.sub(" ", head[: m.start()])):
        return None
    return normalize_level(m.group(1))


def parse_json(line_no: int, raw: str) -> Record | None:
    if not raw.startswith("{"):
        return None
    try:
        obj = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    if not isinstance(obj, dict):
        return None

    def pick(keys: tuple[str, ...]) -> str | None:
        """The first of the keys that holds a value; "a.b" is also looked up as b inside a."""
        for k in keys:
            value: object = obj.get(k)
            if value is None and "." in k:
                outer, inner = k.split(".", 1)
                value = obj[outer].get(inner) if isinstance(obj.get(outer), dict) else None
            if value not in (None, "") and not isinstance(value, dict | list | bool):
                return str(value)
        return None

    content, error = pick(_JSON_MESSAGE), pick(_JSON_ERROR)
    if content is None and error is None:
        return None
    if content is None:
        content = error
    elif error and error.lower() not in ("0", "none", "false") and error not in content:
        content = f"{content}: {error}"
    level = pick(_JSON_LEVEL)
    extra = {k: str(v) for k, v in obj.items() if isinstance(v, str | int | float)}
    for key in ("exc_info", "exception", "stack", "stack_trace", "error.stack_trace"):
        if isinstance(obj.get(key), str):  # a trace stored inside the JSON record
            content = f"{content}\n{obj[key]}"
    return Record(
        line_no=line_no,
        raw=raw,
        content=content,
        level=_NUMBER_LEVELS.get(level or "") or normalize_level(level),
        timestamp=pick(_JSON_TIME),
        component=pick(_JSON_COMPONENT),
        fields=extra,
        format="json",
    )


def parse_plain(line_no: int, raw: str) -> Record:
    if klog := _KLOG.match(raw):  # its time has no year, so the line keeps the last one
        return Record(line_no, raw, klog[2], normalize_level(klog[1]))
    stamp = _TIMESTAMP.search(raw[:60])
    return Record(
        line_no=line_no,
        raw=raw,
        content=raw,
        level="ERROR" if _SERVER_ERROR.search(raw) else _level_in(raw),
        timestamp=stamp.group(0) if stamp else None,
    )


def parse_pod(line_no: int, raw: str) -> Record | None:
    m = _POD.match(raw)
    if m is None:
        return None
    rest, stamp = m["Rest"], None
    fits = _app_formats(rest)
    if not fits and (timed := _POD_TIME.match(rest)):
        stamp, rest = timed.groups()
        fits = _app_formats(rest)
    rec = parse_line(line_no, rest, "json" if not fits else max(fits, key=_specificity))
    rec.fields = rec.fields | {
        "Pod": m["Pod"], "Container": m["Container"], "Format": rec.format
    }  # fmt: skip
    rec.raw, rec.format, rec.component = raw, KUBERNETES, m["Container"]
    # The time Kubernetes gives is in UTC and the same clock for every container.
    rec.timestamp = stamp or rec.timestamp
    return rec


def _app_formats(text: str) -> list[str]:
    return [name for name in APP_FORMATS if _score(name, text) == 1.0]


def detect_format(lines: Iterable[str], sample: int = 200) -> tuple[str, float]:
    """The format that parses the largest share of the first non-empty lines, and that
    share. Ties go to the format with more fields (the more specific one). Below 60%
    the file is read as plain lines."""
    # Indented lines are continuations (stack frames, wrapped messages), not headers.
    picked = [ln for ln in lines if ln.strip() and not ln[:1].isspace()][:sample]
    if not picked:
        return "plain", 0.0
    if sum(parse_json(0, ln) is not None for ln in picked) / len(picked) >= 0.6:
        return "json", 1.0
    if sum(_POD.match(ln) is not None for ln in picked) / len(picked) >= 0.6:
        return KUBERNETES, 1.0
    best, best_share, best_key = "plain", 0.0, (0, 0)
    for name in COMPILED:
        share = sum(_score(name, ln) for ln in picked) / len(picked)
        key = _specificity(name)
        if share > best_share + 1e-9 or (
            abs(share - best_share) <= 1e-9 and share > 0 and key > best_key
        ):
            best, best_share, best_key = name, share, key
    if best_share < 0.6:
        return "plain", best_share
    return best, best_share


def parse_line(line_no: int, raw: str, fmt: str) -> Record:
    """Parse one line with the detected format; a line that does not fit (for example
    a stack-trace line under a log header) is kept as plain text."""
    if fmt == KUBERNETES:
        return parse_pod(line_no, raw) or parse_plain(line_no, raw)
    if fmt == "json":
        return parse_json(line_no, raw) or parse_plain(line_no, raw)
    for table in (COMPILED, LOOSE):
        rx = table.get(fmt)
        if rx is None or (table is LOOSE and len(raw) > LOOSE_MAX_CHARS):
            continue
        m = rx.match(raw)
        if m and not _no_header(fmt, m):
            return _from_match(fmt, m, line_no, raw)
    rec = parse_plain(line_no, raw)
    if fmt in LOGHUB_FORMATS or (fmt != "plain" and not _TIMESTAMP.match(raw.lstrip("["))):
        rec.timestamp = None  # a continuation line: a time inside its text is not its own
    if fmt in LOGHUB_FORMATS:
        rec.level = None
    return rec
