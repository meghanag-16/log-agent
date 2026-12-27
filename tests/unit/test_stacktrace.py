"""Stack traces from real crashes (Python, Node, Java, Go) and a .NET sample."""

from pathlib import Path

import pytest

from emberwatch.logs.stacktrace import find_traces

TRACES = Path(__file__).parents[1] / "fixtures" / "traces"


def _one(name):
    traces = find_traces((TRACES / f"{name}.txt").read_text().splitlines())
    assert len(traces) == 1
    return traces[0]


def test_python():
    t = _one("py")
    assert (t.language, t.exc_type, t.message) == ("python", "KeyError", "'port'")
    c = t.culprit()
    assert c.file.endswith("app.py") and c.line == 6 and c.function == "main"
    assert c.code == 'print(cfg["port"] + load("cfg.json"))'
    assert [f.line for f in t.frames] == [6, 7]  # innermost first


def test_node_skips_internal_frames():
    t = _one("js")
    assert t.exc_type == "TypeError" and "reading 'name'" in t.message
    assert t.culprit().line == 1 and t.culprit().function == "getUser"
    assert any(f.library for f in t.frames) and not t.frames[0].library


def test_java_uses_the_root_cause():
    t = _one("java")
    assert t.exc_type == "java.lang.NumberFormatException"
    assert t.causes == ["java.lang.IllegalStateException: bad config"]
    c = t.culprit()
    assert (c.file, c.line, c.function) == ("App.java", 2, "App.parse")
    assert t.frames[0].library  # java.base frames come first and are library code


def test_go_panic():
    t = _one("go")
    assert t.language == "go" and "index out of range" in t.message
    assert t.culprit().file.endswith("main.go") and t.culprit().line == 3


def test_dotnet():
    lines = [
        "Unhandled exception. System.NullReferenceException: Object reference not set.",
        "   at Shop.Cart.Total() in C:\\src\\Shop\\Cart.cs:line 42",
        "   at Shop.Program.Main(String[] args) in C:\\src\\Shop\\Program.cs:line 10",
    ]
    (t,) = find_traces(lines, first_line_no=100)
    assert t.exc_type == "System.NullReferenceException"
    assert t.culprit().line == 42 and t.culprit().file.endswith("Cart.cs")
    assert (t.first_line, t.last_line) == (100, 102)


def test_two_traces_and_plain_lines():
    py = (TRACES / "py.txt").read_text().splitlines()
    lines = ["starting", *py, "restarting", *py]
    traces = find_traces(lines)
    assert len(traces) == 2 and traces[1].first_line == len(py) + 3


PY311 = """Traceback (most recent call last):
  File "/srv/app.py", line 9, in <module>
    total(cart)
    ~~~~~^^^^^^
  File "/srv/site-packages/lib.py", line 3, in total
    return a / b
           ~~^~~
ZeroDivisionError: division by zero""".splitlines()
GO_NIL = """panic: runtime error: invalid memory address or nil pointer dereference
[signal SIGSEGV: segmentation violation code=0x1 addr=0x0 pc=0x47e2a1]

goroutine 1 [running]:
runtime.gopanic(0x1)
\t/usr/local/go/src/runtime/panic.go:770 +0x132
main.(*Cart).Total(0x0)
\t/srv/cart.go:12 +0x1""".splitlines()
JVM_MORE = """Exception in thread "main" java.lang.IllegalStateException: outer
\tat com.shop.App.main(App.java:9)
Caused by: java.io.IOException
\tat java.base/java.io.Reader.read(Unknown Source)
\tat com.shop.App.load(App.java:20)
\t... 1 more""".splitlines()


@pytest.mark.parametrize(
    ("lines", "exception", "at", "n_frames"),
    [
        (PY311, "ZeroDivisionError", "/srv/app.py:9", 2),  # marker lines, library frame on top
        (GO_NIL, "panic", "/srv/cart.go:12", 2),  # signal line, method, runtime frame on top
        (JVM_MORE, "java.io.IOException", "App.java:20", 2),  # no message, "... 1 more"
        (["System.IO.IOException: gone", "   at System.IO.File.Open()", "   at Shop.Run()"],
         "System.IO.IOException", "?:None", 2),  # .NET release build: no files or lines
    ],
)  # fmt: skip
def test_harder_traces_with_log_lines_right_around_them(lines, exception, at, n_frames):
    after = "2026-12-19 10:00:00 INFO request done"
    (t,) = find_traces(["starting", *lines, after, after])
    c = t.culprit()
    assert (t.exc_type, f"{c.file}:{c.line}", len(t.frames)) == (exception, at, n_frames)
    assert (t.first_line, t.last_line) == (2, 1 + len(lines))  # the lines after are not in it


@pytest.mark.parametrize("name", ["py", "java", "js", "go"])
def test_trace_cut_off_anywhere_never_swallows_other_lines(name):
    """A crash can end the file, or be cut by the next log line, at any point."""
    trace = (TRACES / f"{name}.txt").read_text().splitlines()
    log = "2026-12-19 10:00:00 INFO request done"
    for n in range(1, len(trace) + 1):
        for lines in (trace[:n], [*trace[:n], log, log]):
            found = find_traces(lines)
            assert len(found) <= 1
            assert all(1 <= t.first_line < t.last_line <= n for t in found), (n, found)


def test_words_that_only_look_like_a_trace():
    assert find_traces(["ValueError: bad value", "retrying"]) == []
    assert find_traces(["Traceback (most recent call last):"]) == []
    assert find_traces(["panic: no goroutine follows", "INFO ok"]) == []
