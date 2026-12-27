"""Format detection and parsing: system logs, application logs, web servers, plain text."""

import json
import time
from datetime import datetime
from pathlib import Path

import pytest

from emberwatch.logs.formats import FORMATS, LOGHUB_FORMATS, detect_format, parse_line
from emberwatch.logs.timestamps import after, parse_timestamp

FIXTURES = Path(__file__).parents[1] / "fixtures" / "loghub"
# One line of each other system format; HDFS and BGL have longer samples in the fixtures.
SAMPLES = {
    "Android": "03-17 16:13:38.811  1702  2395 D WindowManager: printFreezingDisplayLogs",
    "Apache": "[Sun Dec 04 04:47:44 2005] [notice] workerEnv.init() ok /etc/httpd/workers2",
    "HPC": "134681 node-246 unix.hw state_change.unavailable 1077804742 1 Component State Change",
    "Hadoop": "2015-10-18 18:01:47,978 INFO [main] org.apache.hadoop.MRAppMaster: Created master",
    "HealthApp": "20171223-22:15:29:606|Step_LSC|30002312|onStandStepChanged 3579",
    "Linux": "Jun 14 15:16:01 combo sshd(pam_unix)[19939]: authentication failure; logname= uid=0",
    "Mac": "Jul  1 09:29:02 calvisitor-10 sandboxd[129] ([31211]): deny network-outbound",
    "OpenSSH": "Dec 10 06:55:48 LabSZ sshd[24200]: Connection closed by 173.234.31.186 [preauth]",
    "OpenStack": "nova-compute.log 2017-05-16 00:00:04.500 2931 INFO nova.compute [req-3ea - -] Up",
    "Proxifier": "[10.30 16:49:06] chrome.exe - proxy.example.org:5070 open through proxy HTTPS",
    "Spark": "17/06/09 20:10:40 INFO executor.Backend: Registered signal handlers for [TERM]",
    "Thunderbird": "- 1131566461 2005.11.09 dn228 Nov 9 12:01:01 dn228/dn228 crond[2915]: closed",
    "Windows": "2016-09-28 04:30:31, Info                  CBS    Service started.",
    "Zookeeper": "2015-07-29 19:13:24,370 - INFO  [/10.10.34.11:3888:Listener@493] - Received x",
}
LINUX = SAMPLES["Linux"]


def _lines(name):
    if name in SAMPLES:
        return [SAMPLES[name]]
    return (FIXTURES / f"{name}.log").read_text(encoding="utf-8").splitlines()


@pytest.mark.parametrize("name", sorted(LOGHUB_FORMATS))
def test_every_system_format_is_detected(name):
    lines = _lines(name)
    fmt, share = detect_format(lines)
    assert fmt == name and share >= 0.9
    rec = parse_line(1, lines[0], fmt)
    assert rec.format == name and rec.content and rec.content != lines[0]
    assert parse_timestamp(rec) is not None


def test_levels_are_normalised_and_linux_host_is_not_a_level():
    assert parse_line(1, _lines("HDFS")[0], "HDFS").level == "INFO"
    rec = parse_line(1, LINUX, "Linux")
    assert rec.level is None and rec.fields["Host"]
    android = "03-17 16:13:38.811  1702  2395 E WindowManager: failed"
    assert parse_line(1, android, "Android").level == "ERROR"


def test_application_formats():
    py = [f"2026-12-19 10:00:0{i},123 - svc.db - INFO - request {i}" for i in range(5)]
    py.append("2026-12-19 10:00:06,001 - svc.db - ERROR - connection refused")
    fmt, _ = detect_format(py)
    assert fmt == "python-asctime"
    rec = parse_line(6, py[-1], fmt)
    assert (rec.level, rec.component, rec.content) == ("ERROR", "svc.db", "connection refused")
    js = ['{"level":"error","msg":"boom","time":"2026-12-19T10:00:00Z","logger":"api"}'] * 3
    fmt, _ = detect_format(js)
    rec = parse_line(1, js[0], fmt)
    assert (fmt, rec.level, rec.content, rec.component) == ("json", "ERROR", "boom", "api")


def test_unknown_lines_are_plain_and_continuations_are_ignored():
    lines = ["something happened", "another thing here", "  indented continuation"]
    assert detect_format(lines)[0] == "plain"
    log = [f"2026-12-19 10:00:0{i},1 - a - INFO - x" for i in range(3)] + ["  at frame"] * 10
    assert detect_format(log)[0] == "python-asctime"


def test_loose_fallback_keeps_spaced_fields_and_fails_fast():
    zk = (
        "2015-07-29 17:41:44,747 - INFO  [QuorumPeer[myid=1]/0:0:0:0:0:0:0:0:2181"
        ":FastLeaderElection@774] - Notification time out: 3200"
    )
    assert parse_line(1, zk, "Zookeeper").content == "Notification time out: 3200"
    px = "[10.30 16:49:06] Google Chrome.exe - proxy.example.org:5070 open through proxy"
    rec = parse_line(1, px, "Proxifier")
    assert rec.fields["Program"] == "Google Chrome.exe" and rec.content.startswith("proxy.")
    # A long line that fits no header (a stack frame under a Mac log line) used to take
    # up to 19 s in the fallback regex; every format must now reject it at once.
    frame = "\t7   ???   0x0000526b74401028 0x0 + 90621465333800 [a] (b) | c@d: e - f " * 8
    started = time.perf_counter()
    for name in FORMATS:
        parse_line(1, frame, name)
    assert time.perf_counter() - started < 1.0
    assert parse_line(1, frame, "Mac").content == frame  # kept whole as plain text


@pytest.mark.parametrize(
    ("line", "level"),
    [
        ("ERROR could not open file", "ERROR"),
        ("[2026-12-19 10:00:00] worker-1 [warning] queue is long", "WARN"),
        ("time=2026-12-19T10:00:00Z level=error msg=boom", "ERROR"),
        ("error: linker command failed", "ERROR"),
        ("No ERROR found in the last run", None),  # a word of the message
        ("Checking for a FATAL condition", None),
        ("see /var/log/ERROR.txt", None),
    ],
)
def test_level_of_a_plain_line(line, level):
    assert parse_line(1, line, "plain").level == level


def test_web_server_logs():
    access = (
        '10.0.0.1 - - [19/Dec/2026:10:00:00 +0530] "GET /a?x=1 HTTP/1.1" {} 512 "-" "Mozilla/5.0"'
    )
    assert detect_format([access.format(200)])[0] == "access"
    ok, bad = (parse_line(1, access.format(s), "access") for s in (404, 502))
    assert (ok.level, bad.level) == ("INFO", "ERROR")
    assert bad.content == '"GET /a?x=1 HTTP/1.1" 502 Bad Gateway 512'
    assert parse_timestamp(bad) == datetime(2026, 12, 19, 4, 30)  # in UTC
    nginx = "2026/12/19 10:00:00 [error] 12#7: *1 connect() failed (111: Connection refused)"
    assert detect_format([nginx])[0] == "nginx-error"
    assert parse_line(1, nginx, "nginx-error").level == "ERROR"
    uvicorn = 'INFO:     127.0.0.1:33748 - "GET /logs/BGL HTTP/1.1" {} Service Unavailable'
    assert [parse_line(1, uvicorn.format(s), "plain").level for s in (200, 503)] == [
        "INFO", "ERROR",
    ]  # fmt: skip


@pytest.mark.parametrize(
    "line",
    [
        "2026-12-19 10:00:00 ERROR no milliseconds",
        "2026-12-19 10:00:00,000 - app - ERROR - logging module",
        "2026-12-19 10:00:00 - app - ERROR - logging module without milliseconds",
        "[2026-12-19 10:00:00] server started without a level",
        '{"ts": 1797674400000, "msg": "milliseconds"}',
        '{"time": "2026-12-19T15:30:00+05:30", "msg": "zone"}',
    ],
)
def test_common_time_styles(line):
    rec = parse_line(1, line, detect_format([line])[0])
    assert parse_timestamp(rec) == datetime(2026, 12, 19, 10)


def test_log_without_a_year_can_cross_new_year():
    dec, jan = (
        parse_timestamp(parse_line(1, LINUX.replace("Jun 14", d), "Linux"))
        for d in ("Dec 31", "Jan 1")
    )
    assert after(jan, dec).year == dec.year + 1 and after(dec, dec).year == dec.year
    assert after(dec, jan).year == dec.year  # a line slightly out of order is no new year
    assert after(datetime(2000, 2, 29), datetime(2001, 2, 28)) == datetime(2001, 3, 1)


def test_header_without_a_message_keeps_its_fields():
    line = "- 1120866514 2005.07.08 R35 2005-07-08-16.48.34.031730 R35 RAS KERNEL FATAL"
    rec = parse_line(1, line, "BGL")
    assert (rec.level, rec.fields["Label"], rec.content) == ("FATAL", "-", "")
    assert parse_timestamp(rec) == datetime(2005, 7, 8, 16, 48, 34, 31730)


def test_word_of_the_message_is_not_taken_for_a_level():
    line = "[2026-12-19 10:00:00] server started on port 80"
    assert detect_format([line])[0] == "plain"
    rec = parse_line(2, line, "datetime-level")  # one such line among lines with a level
    assert "server started" in rec.content and parse_timestamp(rec) == datetime(2026, 12, 19, 10)


@pytest.mark.parametrize(
    ("stamp", "expected"),
    [
        (1797674400, datetime(2026, 12, 19, 10)),
        (1797674400.5, datetime(2026, 12, 19, 10, 0, 0, 500000)),
        (1797674400000000, datetime(2026, 12, 19, 10)),  # microseconds
        (1797674400000000000, datetime(2026, 12, 19, 10)),  # nanoseconds
        (86399, None),  # the machine's clock was never set
        (86400, datetime(1970, 1, 2)),
    ],
)
def test_unix_times_in_any_unit(stamp, expected):
    line = json.dumps({"ts": stamp, "msg": "x"})
    assert parse_timestamp(parse_line(1, line, "json")) == expected


def test_json_logs_of_node_with_numbers_as_levels_and_nested_errors():
    """pino and bunyan write 50 for an error, and the reason in a field of its own."""
    line = ('{"level": 50, "time": 1766138400000, "msg": "payment failed", '
            '"err": {"message": "card service timed out"}}')  # fmt: skip
    rec = parse_line(1, line, detect_format([line] * 3)[0])
    assert (rec.level, rec.content) == ("ERROR", "payment failed: card service timed out")
    levels = {10: "DEBUG", 30: "INFO", 40: "WARN", 60: "FATAL"}
    for number, name in levels.items():
        assert parse_line(1, line.replace("50", str(number), 1), "json").level == name


def test_a_time_of_hundreds_of_digits_ends():
    rec = parse_line(1, json.dumps({"time": "9" * 400, "msg": "x"}), "json")
    assert parse_timestamp(rec) is None
