import argparse
from datetime import datetime

import pytest

from log_agent.deploy_diff.cli import build_parser, format_change, parse_time
from log_agent.deploy_diff.windows import TemplateChange


def test_run_needs_a_time_or_a_suggestion():
    p = build_parser()
    with pytest.raises(SystemExit):
        p.parse_args(["run"])
    with pytest.raises(SystemExit):
        p.parse_args(["run", "--at", "2008-11-10 21:00", "--suggested", "1"])


def test_run_defaults():
    args = build_parser().parse_args(["run", "--at", "2008-11-10 21:00"])
    assert args.at == datetime(2008, 11, 10, 21, 0)
    assert (args.before, args.after, args.spike_ratio, args.min_count) == (60, 60, 3.0, 10)
    assert args.all_templates is False and args.no_save is False
    assert args.no_explain is False


def test_run_can_skip_the_model():
    args = build_parser().parse_args(["run", "--suggested", "1", "--no-explain"])
    assert args.no_explain is True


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
