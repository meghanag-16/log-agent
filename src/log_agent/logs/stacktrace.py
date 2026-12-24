"""Find stack traces in log text and turn them into frames (file, line, function).

Supported: Python tracebacks, Java/Kotlin/Scala (JVM) traces with "Caused by", JavaScript
and Node.js traces, Go panics and .NET exceptions. Frames are returned innermost first
(where the error was raised), whatever order the language prints them in. A frame is
marked as library code when its path is under site-packages, node_modules, the JDK or
similar, so the explainer can point at the first frame in the user's own code.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from typing import Any

PY_START = re.compile(r"^\s*Traceback \(most recent call last\):\s*$")
PY_FRAME = re.compile(r'^\s*File "(?P<file>[^"]+)", line (?P<line>\d+)(?:, in (?P<func>.+))?$')
PY_EXC = re.compile(r"^(?P<type>[A-Za-z_][\w.]*(?:Error|Exception|Exit|Interrupt|Warning|"
                    r"Iteration|Fault|Failure|[A-Z]\w*))(?::\s*(?P<msg>.*))?$")  # fmt: skip

JVM_EXC = re.compile(
    r"^(?:Exception in thread \"[^\"]*\" |Caused by: )?"
    r"(?P<type>(?:[a-zA-Z_$][\w$]*\.)+[A-Z][\w$]*(?:Exception|Error|Throwable)\w*)"
    r"(?::\s*(?P<msg>.*))?$"
)
JVM_FRAME = re.compile(
    r"^\s*at (?P<func>[\w$.<>/]+)\((?P<file>[^:()]+?)(?::(?P<line>\d+))?\)(?:\s*~?\[.*\])?$"
)

JS_EXC = re.compile(r"^(?:Uncaught )?(?P<type>[A-Z]\w*(?:Error|Exception))(?::\s*(?P<msg>.*))?$")
JS_FRAME = re.compile(
    r"^\s*at (?:(?P<func>.+?) \()?(?P<file>(?:node:)?(?:[a-zA-Z]:)?[^():]+)"
    r":(?P<line>\d+):(?P<col>\d+)\)?$"
)

GO_PANIC = re.compile(r"^panic: (?P<msg>.*)$")
GO_FUNC = re.compile(r"^(?P<func>[\w./*()-]+\.[\w*()-]+)\(.*\)$")
GO_LOC = re.compile(r"^\s+(?P<file>\S+\.go):(?P<line>\d+)(?: \+0x[0-9a-f]+)?$")

NET_EXC = re.compile(
    r"^(?:Unhandled exception\. )?(?P<type>(?:[A-Z]\w*\.)+[A-Z]\w*Exception)(?::\s*(?P<msg>.*))?$"
)
NET_FRAME = re.compile(r"^\s*at (?P<func>\S.*?)(?: in (?P<file>.+?):line (?P<line>\d+))?$")

MAX_CHARS = 2_000  # of a line; no frame is longer, and some patterns are slow on huge lines

LIBRARY_HINTS = (
    "site-packages", "dist-packages", "node_modules", "/lib/python", "\\lib\\python",
    "<frozen", "node:internal", "internal/", "/usr/lib", "/usr/local/lib", "runtime/",
    "/go/pkg/mod/", "\\go\\pkg\\mod\\", "<anonymous>", "<string>",
)  # fmt: skip
JVM_LIBRARY = ("java.", "javax.", "jdk.", "sun.", "kotlin.", "scala.", "org.springframework.",
               "org.apache.", "com.sun.", "io.netty.", "org.junit.")  # fmt: skip
NET_LIBRARY = ("System.", "Microsoft.")


@dataclass
class Frame:
    file: str
    line: int | None
    function: str | None = None
    code: str | None = None  # the source line, when the trace prints it (Python)
    library: bool = False


@dataclass
class Trace:
    language: str
    exc_type: str
    message: str
    frames: list[Frame] = field(default_factory=list)  # innermost first
    first_line: int = 0  # line numbers in the log (1-based)
    last_line: int = 0
    causes: list[str] = field(default_factory=list)  # outer exceptions, JVM "Caused by"

    def culprit(self) -> Frame | None:
        """The innermost frame in the user's own code, else the innermost frame."""
        for f in self.frames:
            if not f.library:
                return f
        return self.frames[0] if self.frames else None

    def as_dict(self) -> dict[str, Any]:
        out = asdict(self)
        c = self.culprit()
        out["culprit"] = asdict(c) if c else None
        return out


def _is_library(path: str, function: str | None = None, language: str = "") -> bool:
    p = path.replace("\\", "/")
    if any(h.replace("\\", "/") in p for h in LIBRARY_HINTS):
        return True
    if language == "jvm" and function and function.startswith(JVM_LIBRARY):
        return True
    return language == "dotnet" and bool(function) and function.startswith(NET_LIBRARY)


def _python(lines: list[str], i: int, base: int) -> tuple[Trace | None, int]:
    frames: list[Frame] = []
    j = i + 1
    while j < len(lines):
        m = PY_FRAME.match(lines[j])
        if m:
            code = None
            nxt = lines[j + 1] if j + 1 < len(lines) else ""
            if nxt.startswith("    ") and not PY_FRAME.match(nxt):
                code = nxt.strip()
                j += 1
                # Python 3.11+ marks the failing part with ^ under the code line.
                while j + 1 < len(lines) and set(lines[j + 1].strip()) <= set("^~ "):
                    if not lines[j + 1].strip():
                        break
                    j += 1
            frames.append(Frame(m["file"], int(m["line"]), m["func"], code, _is_library(m["file"])))
            j += 1
            continue
        if lines[j].startswith((" ", "\t")) and frames:
            j += 1  # other indented detail lines
            continue
        break
    if j < len(lines):
        m = PY_EXC.match(lines[j].strip())
        if m:
            frames.reverse()  # Python prints the innermost frame last
            trace = Trace("python", m["type"], (m["msg"] or "").strip(), frames,
                          base + i, base + j)  # fmt: skip
            return trace, j + 1
    if frames:
        frames.reverse()
        return Trace("python", "Traceback", "", frames, base + i, base + j - 1), j
    return None, i + 1


def _frames_after(
    lines: list[str], j: int, rx: re.Pattern[str], language: str
) -> tuple[list[Frame], int]:
    frames: list[Frame] = []
    while j < len(lines):
        s = lines[j]
        m = rx.match(s)
        if m:
            file = m["file"] or "?"
            line = int(m["line"]) if m["line"] else None
            frames.append(
                Frame(file, line, m["func"], None, _is_library(file, m["func"], language))
            )
            j += 1
            continue
        if language == "jvm" and re.match(r"^\s*\.\.\. \d+ (more|common frames omitted)", s):
            j += 1
            continue
        break
    return frames, j


def _jvm(lines: list[str], i: int, base: int) -> tuple[Trace | None, int]:
    m = JVM_EXC.match(lines[i].strip())
    frames, j = _frames_after(lines, i + 1, JVM_FRAME, "jvm")
    if not frames:
        return None, i + 1
    trace = Trace("jvm", m["type"], (m["msg"] or "").strip(), frames, base + i, base + j - 1)
    # "Caused by:" blocks: the last one is the root cause, so it becomes the trace.
    while j < len(lines):
        c = JVM_EXC.match(lines[j].strip())
        if not (c and lines[j].strip().startswith("Caused by:")):
            break
        more, k = _frames_after(lines, j + 1, JVM_FRAME, "jvm")
        trace.causes.append(f"{trace.exc_type}: {trace.message}".rstrip(": "))
        trace.exc_type, trace.message = c["type"], (c["msg"] or "").strip()
        trace.frames = more or trace.frames
        trace.last_line = base + k - 1
        j = k
    return trace, j


def _js(lines: list[str], i: int, base: int) -> tuple[Trace | None, int]:
    m = JS_EXC.match(lines[i].strip())
    frames, j = _frames_after(lines, i + 1, JS_FRAME, "js")
    if not frames:
        return None, i + 1
    return Trace("javascript", m["type"], (m["msg"] or "").strip(), frames, base + i,
                 base + j - 1), j  # fmt: skip


def _go(lines: list[str], i: int, base: int) -> tuple[Trace | None, int]:
    msg = GO_PANIC.match(lines[i].strip())["msg"]
    frames: list[Frame] = []
    j = i + 1
    while j < len(lines) and (not lines[j].strip() or lines[j].startswith("goroutine ")
                              or lines[j].startswith("[")):  # fmt: skip
        j += 1
    while j + 1 < len(lines):
        f, loc = GO_FUNC.match(lines[j].strip()), GO_LOC.match(lines[j + 1])
        if not (f and loc):
            break
        file = loc["file"]
        frames.append(Frame(file, int(loc["line"]), f["func"], None,
                            _is_library(file) or f["func"].startswith("runtime.")))  # fmt: skip
        j += 2
    if not frames:
        return None, i + 1
    return Trace("go", "panic", msg, frames, base + i, base + j - 1), j


def _dotnet(lines: list[str], i: int, base: int) -> tuple[Trace | None, int]:
    m = NET_EXC.match(lines[i].strip())
    frames, j = _frames_after(lines, i + 1, NET_FRAME, "dotnet")
    frames = [f for f in frames if f.file != "?" or f.function]
    if not frames:
        return None, i + 1
    return Trace("dotnet", m["type"], (m["msg"] or "").strip(), frames, base + i,
                 base + j - 1), j  # fmt: skip


def _dotnet_frame_next(lines: list[str], i: int) -> bool:
    if i + 1 >= len(lines):
        return False
    nxt = lines[i + 1].strip()
    return nxt.startswith("at ") and (":line " in nxt or nxt.startswith("at System."))


def find_traces(lines: list[str], first_line_no: int = 1) -> list[Trace]:
    """Every stack trace in a list of raw lines. first_line_no is the log line number of
    lines[0], so traces report where they are in the file."""
    lines = [ln[:MAX_CHARS] for ln in lines]
    traces: list[Trace] = []
    i = 0
    while i < len(lines):
        s = lines[i].strip()
        trace, nxt = None, i + 1
        if PY_START.match(lines[i]):
            trace, nxt = _python(lines, i, first_line_no)
        elif GO_PANIC.match(s):
            trace, nxt = _go(lines, i, first_line_no)
        elif NET_EXC.match(s) and _dotnet_frame_next(lines, i):
            trace, nxt = _dotnet(lines, i, first_line_no)
        elif JVM_EXC.match(s) and i + 1 < len(lines) and JVM_FRAME.match(lines[i + 1]):
            trace, nxt = _jvm(lines, i, first_line_no)
        elif JS_EXC.match(s) and i + 1 < len(lines) and JS_FRAME.match(lines[i + 1]):
            trace, nxt = _js(lines, i, first_line_no)
        if trace is not None:
            traces.append(trace)
        i = max(nxt, i + 1)
    return traces
