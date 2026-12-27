"""The shared pipeline on logs of any format: patterns, windows, stack traces, files."""

import gzip
import json
import time
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pytest

from emberwatch.detection.incidents import find_incidents
from emberwatch.logs.formats import FORMATS
from emberwatch.pipeline.analysis import (
    MAX_EXAMPLES,
    MAX_LINE,
    MAX_TRACE,
    Analyzer,
    analyse,
    analyse_file,
    check_unpacked_size,
    read_lines,
)
from emberwatch.pipeline.lines import LogPipeline, settings_for
from emberwatch.pipeline.windows import LINES_PER_WINDOW

TRACES = Path(__file__).parents[1] / "fixtures" / "traces"
APP = "2026-12-19 10:0{m}:0{s},000 - shop.db - {level} - {text}"


def _app(m, s, level, text):
    return APP.format(m=m, s=s, level=level, text=text)


LOG = [
    _app(0, 1, "INFO", "request 11 done in 5 ms"),
    _app(0, 2, "INFO", "request 12 done in 9 ms"),
    _app(2, 1, "ERROR", "connection refused to 10.0.0.7 password=hunter2secret"),
    _app(2, 2, "ERROR", "connection refused to 10.0.0.8 password=other-secret"),
    "",
    _app(2, 9, "INFO", "request 13 done in 7 ms"),
]


def test_patterns_errors_and_windows():
    a = analyse(LOG)
    assert (a.format, a.n_lines, a.n_errors) == ("python-asctime", 6, 2)
    assert a.first_ts == datetime(2026, 12, 19, 10, 0, 1)
    error, normal = a.patterns  # errors first
    assert (error.count, error.error_lines, error.level) == (2, [3, 4], "ERROR")
    assert (normal.count, normal.is_error) == (3, False)
    first, second = a.windows
    assert (first.start, first.n_lines, first.n_new_patterns) == (datetime(2026, 12, 19, 10), 2, 1)
    assert (second.n_lines, second.n_errors, second.n_new_patterns) == (3, 2, 1)
    assert "10.0.0" not in str(a.as_dict()) and "secret" not in error.example.lower().replace(
        "<secret>", ""
    )


def test_window_length_and_logs_without_times():
    assert [w.n_lines for w in analyse(LOG, window_minutes=5).windows] == [5]
    first, second = analyse(LOG).windows
    assert (list(first.counts.values()), list(second.counts.values())) == ([2], [2, 1])
    a = analyse(["job started"] * (LINES_PER_WINDOW + 1))
    assert [(w.start, w.first_line, w.n_lines) for w in a.windows] == [
        (None, 1, LINES_PER_WINDOW),
        (None, LINES_PER_WINDOW + 1, 1),
    ]
    with pytest.raises(ValueError, match="at least 1 minute"):
        analyse(LOG, window_minutes=0)


@pytest.mark.parametrize("size", [1, 2, 7, 100])
def test_stack_trace_is_one_error_however_the_lines_arrive(size):
    """A trace that is split over several reads must still be found whole."""
    trace = (TRACES / "java.txt").read_text().splitlines()
    lines = [LOG[0], _app(1, 0, "INFO", "starting"), *trace, LOG[5]]
    analyzer = Analyzer()
    for i in range(0, len(lines), size):
        analyzer.feed(lines[i : i + size])
    analyzer.flush()
    a = analyzer.result()
    (error,) = a.errors
    assert a.n_errors == 1 and error.first_line == 3
    assert error.trace["exception"] == "java.lang.NumberFormatException"
    assert error.trace["at"] == "App.java:2"
    assert error.first_ts == datetime(2026, 12, 19, 10, 1)  # the time of the line before
    assert sum(p.count for p in a.patterns) == 4  # no pattern per stack frame


def test_trace_whose_every_line_has_a_header_or_sits_in_json():
    head = "12-19 10:00:00.000  1702  2395 E AndroidRuntime: "
    lines = [head + "java.lang.IllegalStateException: no window",
             head + "\tat com.shop.Cart.total(Cart.java:42)"]  # fmt: skip
    (p,) = analyse(lines).patterns
    assert (p.trace["at"], p.level, p.count) == ("Cart.java:42", "ERROR", 1)
    (p,) = analyse([ln.replace(" E ", " F ") for ln in lines]).patterns
    assert p.level == "FATAL"  # the level of the log line is kept when it is worse
    stack = "TypeError: x is not a function\n    at run (/srv/app.js:7:3)"
    record = json.dumps({"level": "info", "msg": "job crashed", "stack": stack})
    (p,) = analyse([record]).patterns
    (plain,) = analyse([json.dumps({"msg": "two\\nlines"})]).patterns
    assert not plain.is_error  # more than one line of text is not a trace
    assert p.template == "job crashed" and p.is_error and p.trace["at"] == "/srv/app.js:7"


def test_fingerprint_ignores_values():
    one = analyse(LOG[:3]).errors[0]
    both = analyse(LOG).errors[0]
    assert one.fingerprint == both.fingerprint
    other = analyse([_app(2, 1, "ERROR", "disk is full")]).errors[0]
    assert other.fingerprint != one.fingerprint


def test_format_is_found_after_a_banner():
    analyzer = Analyzer()
    analyzer.feed(["Welcome to shop 1.2"])
    analyzer.feed([_app(0, i, "INFO", "ready") for i in range(5)])
    analyzer.flush()
    assert analyzer.result().format == "python-asctime"


def test_live_lines_without_a_time_get_their_arrival_time():
    now = datetime(2026, 12, 24, 9, 30, 15)
    analyzer = Analyzer(now=lambda: now)
    analyzer.feed(["job started", "job failed"])
    analyzer.flush()
    a = analyzer.result()
    assert a.windows[0].start == datetime(2026, 12, 24, 9, 30) and a.first_ts == now


def test_files_from_powershell_last_lines_and_empty_files(tmp_path):
    path = tmp_path / "app.log"
    path.write_bytes("\r\n".join(LOG).encode("utf-16"))  # what `program > app.log` writes
    a = analyse_file(path)
    assert (a.format, a.n_errors) == ("python-asctime", 2)
    tail = analyse_file(path, last=3)
    assert tail.n_lines == 3 and tail.errors[0].error_lines == [4]  # line number of the file
    path.write_bytes(b"")
    empty = analyse_file(path)
    assert (empty.n_lines, empty.patterns, empty.windows) == (0, [], [])


def test_message_without_text():
    line = "- 1120866514 2005.07.08 R35 2005-07-08-16.48.34.031730 R35 RAS KERNEL FATAL"
    (ev,) = LogPipeline(settings_for("BGL", [])).events([(1, line)])
    assert (ev.masked, ev.template, ev.params, ev.is_error) == ("<EMPTY>", "<EMPTY>", [], True)


def test_go_panic_in_a_live_log():
    """Fed line by line: the panic must be neither read as a dated line ("runtime error:"
    looks like a time and a level) nor let go before its first frame arrives."""
    panic = [
        "panic: runtime error: invalid memory address or nil pointer dereference",
        "[signal SIGSEGV: segmentation violation code=0x1 addr=0x0 pc=0x47e2a1]",
        "",
        "goroutine 1 [running]:",
        "main.total(0x0)",
        "\t/srv/cart.go:12 +0x1",
    ]
    analyzer = Analyzer()
    for line in ["2026-12-19 10:00:01 INFO request done"] * 3 + panic:
        analyzer.feed([line])
    analyzer.flush()
    (error,) = analyzer.result().errors
    assert analyzer.n_errors == 1 and error.trace["at"] == "/srv/cart.go:12"
    assert "nil pointer dereference" in error.template


def test_live_errors_come_out_before_the_stream_ends():
    seen = []
    analyzer = Analyzer(on_event=lambda ev: seen.append(ev.line_no))
    analyzer.feed([_app(0, 1, "INFO", "ready")] * 20)
    assert 10 < len(seen) < 20  # only the last lines wait, for a trace that may go on
    endless = ["java.lang.StackOverflowError"] + ["\tat com.shop.A.f(A.java:1)"] * MAX_TRACE
    analyzer.feed(endless)
    assert len(analyzer._waiting) < 10  # an endless trace is not kept in memory for ever
    analyzer.flush()
    assert analyzer.n_errors == 1


def test_most_severe_patterns_first_and_what_is_kept_of_each():
    lines = [_app(0, 1, "INFO", "retry failed for job a")]
    lines += [_app(0, 2, "ERROR", f"disk {i} is full") for i in range(MAX_EXAMPLES + 3)]
    lines += [_app(0, 3, "ERROR", "queue closed")] * 2 + [_app(0, 4, "FATAL", "giving up now ok")]
    lines += [_app(0, 5, "ERROR", "retry failed for job b")]
    a = analyse(lines)
    assert [p.template.split()[0] for p in a.patterns] == ["giving", "disk", "queue", "retry"]
    assert a.levels == {"INFO": 1, "ERROR": 11, "FATAL": 1}
    disk, retry = a.patterns[1], a.patterns[3]
    assert disk.error_lines == [2, 3, 4, 5, 6] and disk.n_errors == MAX_EXAMPLES + 3
    # the first line of this pattern was normal: the example is the first line that failed
    assert (retry.count, retry.n_errors, retry.level) == (2, 1, "ERROR")
    assert retry.example.endswith("job b") and (retry.first_line, retry.last_line) == (1, 13)


HUGE = {
    "letters": "a" * 100_000, "spaces": "x" + " " * 50_000 + "y", "dots": "a." * 40_000,
    "words": "error." * 15_000, "json": '{"a":' * 20_000, "quotes": '"' * 50_000,
}  # fmt: skip


@pytest.mark.parametrize("text", HUGE.values(), ids=HUGE)
def test_one_huge_line_does_not_stop_the_log(text):
    started = time.perf_counter()
    a = analyse([text, *LOG, _app(2, 9, "INFO", text)])
    assert a.n_errors >= 2 and time.perf_counter() - started < 5


def test_line_full_of_spaces_fits_no_header_fast():
    started = time.perf_counter()
    for fmt in FORMATS:
        pipeline = LogPipeline(replace(settings_for(None, []), format=fmt))
        assert list(pipeline.events([(1, "x" + " " * 1_500 + "y")]))
    assert time.perf_counter() - started < 2


@pytest.mark.parametrize(
    "line",
    [
        "\u00b2 1.5", '{"time": 1e400, "msg": "x"}', '{"time": "\u00b2", "msg": "x"}',
        '{"time": -5, "level": 50, "msg": null}', "9999-99-99 99:99:99 ERROR x",
        "0001-01-01T00:00:00+14:00 ERROR x", "\x00", "\u2028", "[29/Feb/2025:10:00:00 +0000] x",
    ],
)  # fmt: skip
def test_odd_values_are_read_as_text_not_a_crash(line):
    for lines in ([line], [_app(0, 1, "INFO", "ok"), line], ['{"msg": "ok"}', line]):
        assert analyse(lines).n_lines == len(lines)
    for fmt in FORMATS:
        list(LogPipeline(replace(settings_for(None, []), format=fmt)).events([(1, line)]))


def test_a_baseline_makes_known_errors_ordinary_and_shows_what_is_new():
    """Alone, both errors of the short log are new. After an ordinary day, only the second."""
    usual = [_app(m, s, "ERROR", f"retry {s} of the mail server failed")
             for m in range(9) for s in range(0, 9, 3)]  # fmt: skip
    usual += [_app(8, 9, "INFO", f"request {i} done") for i in range(270)]
    log = [
        _app(1, 1, "ERROR", "retry 7 of the mail server failed"),
        _app(1, 2, "ERROR", "disk sda is full"),
    ]
    alone, known = analyse(log), analyse(log, baseline=usual)
    [i] = find_incidents(alone.windows, 1, alone.before)
    [j] = find_incidents(known.windows, 1, known.before)
    names = {p.template_id: p.template for p in known.patterns}
    assert len(i.new) == 2 and [names[t] for t in j.new] == ["disk sda is full"]
    # The baseline is not part of the log: lines, numbers and times are those of the log.
    assert (known.n_lines, known.n_errors, known.first_ts) == (2, 2, alone.first_ts)
    assert [p.first_line for p in sorted(known.patterns, key=lambda p: p.first_line)] == [1, 2]
    assert (known.before.n_lines, known.before.n_windows) == (297, 9)
    burst = [_app(1, 1, "ERROR", "retry 7 of the mail server failed")] * 30
    again = analyse(burst, baseline=usual)
    [k] = find_incidents(again.windows, 1, again.before)
    assert k.spike and not k.new  # known, but far more often than usual


def test_an_error_before_the_first_time_is_not_lost():
    banner = ["FATAL cannot read the settings", _app(0, 1, "INFO", "started")]
    a = analyse(banner)
    [w] = a.windows
    assert (w.start, w.n_lines, w.n_errors) == (datetime(2026, 12, 19, 10), 2, 1)
    assert len(find_incidents(a.windows)) == 1


def test_a_damaged_or_huge_compressed_log_is_refused_with_its_name(tmp_path):
    whole = gzip.compress("\n".join(LOG * 200).encode())
    broken = bytearray(whole)
    broken[len(whole) // 2] ^= 0xFF
    for data in (whole[:-20], bytes(broken), b"not gzip"):
        (tmp_path / "app.gz").write_bytes(data)
        with pytest.raises(ValueError, match="app.gz is not a complete .gz file"):
            analyse_file(tmp_path / "app.gz")
    (tmp_path / "app.gz").write_bytes(gzip.compress(b"x" * 3_000_000))
    check_unpacked_size(tmp_path / "app.gz", 3_000_000)
    with pytest.raises(ValueError, match="unpacks to more than 2 MB"):
        check_unpacked_size(tmp_path / "app.gz", 2 * 2**20)


def test_a_very_long_line_is_cut_and_the_next_one_is_read(tmp_path):
    path = tmp_path / "app.log"
    path.write_text("ERROR " + "x" * (3 * MAX_LINE) + "\nERROR disk full\n")
    first, second = read_lines(path)
    assert (len(first), second) == (MAX_LINE, "ERROR disk full")
    path.write_text("a" * MAX_LINE + "\nb")  # exactly as long as the limit
    assert [len(ln) for ln in read_lines(path)] == [MAX_LINE, 1]


def test_a_live_log_without_a_year_is_of_this_year():
    def last_time(now, line):
        analyzer = Analyzer(now=lambda: now)
        analyzer.feed([line])
        analyzer.flush()
        return analyzer.result().last_ts

    line = "{} host sshd[7]: Failed password for root"
    assert last_time(datetime(2026, 6, 3), line.format("Jun  3 10:00:00")).year == 2026
    new_year = datetime(2027, 1, 1, 0, 1)
    assert last_time(new_year, line.format("Dec 31 23:59:59")).year == 2026
    assert last_time(new_year, line.format("Jan  1 00:00:30")).year == 2027
    # A line without any time has the time of its arrival.
    assert last_time(new_year, "disk failed") == new_year
