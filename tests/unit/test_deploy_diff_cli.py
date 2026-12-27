import argparse
from datetime import datetime

import pytest

from emberwatch.deploy_diff.cli import build_parser, format_change, parse_time
from emberwatch.deploy_diff.windows import TemplateChange


def test_run_needs_a_time_or_a_suggestion():
    p = build_parser()
    with pytest.raises(SystemExit):
        p.parse_args(["run"])
    with pytest.raises(SystemExit):
        p.parse_args(["run", "--at", "2008-11-10 21:00", "--suggested", "1"])


def test_parse_time_accepts_iso_forms():
    assert parse_time("2008-11-10T21:05:30") == datetime(2008, 11, 10, 21, 5, 30)
    with pytest.raises(argparse.ArgumentTypeError):
        parse_time("10/11/2008 21:00")


def test_format_change():
    c = TemplateChange(7, "Exception in receiveBlock <*>", True, "new", 0, 12, 0.0, 0.01,
                       None, False)  # fmt: skip
    line = format_change(c)
    assert line.startswith("+ new      error t7")
    assert line.endswith("(never seen before)")
