import itertools
import random
import time

from emberwatch.masking.regex_masker import mask_text
from emberwatch.parsing.template_parser import TemplateParser, extract_params, variable_positions
from emberwatch.pipeline.lines import settings_for


def _parse_all(parser, raw_lines):
    return [parser.parse(mask_text(line)) for line in raw_lines]


def test_same_shape_lines_share_a_template():
    p = TemplateParser()
    a, b, c = _parse_all(
        p,
        [
            "PacketResponder 1 for block blk_1 terminating",
            "PacketResponder 2 for block blk_-5 terminating",
            "Receiving block blk_3 src: /10.0.0.1:5 dest: /10.0.0.2:50010",
        ],
    )
    assert a.template_id == b.template_id != c.template_id
    assert p.template(a.template_id) == "PacketResponder <*> for block <BLOCK_ID> terminating"


def test_templates_never_contain_raw_values():
    p = TemplateParser()
    r = p.parse(mask_text("Receiving block blk_3 src: /10.0.0.1:5 dest: /10.0.0.2:50010"))
    assert "10.0.0.1" not in r.template and "blk_3" not in r.template


def test_params_are_original_values():
    p = TemplateParser()
    p.parse(mask_text("PacketResponder 1 for block blk_1 terminating"))
    raw = "PacketResponder 2 for block blk_-5 terminating"
    r = p.parse(mask_text(raw))
    assert extract_params(raw, r.param_positions) == ["2", "blk_-5"]


def test_variable_positions():
    assert variable_positions("a <*> b /<IP>:5 <BLOCK_ID>") == (1, 3, 4)


def test_state_round_trip_keeps_template_ids_stable():
    p1 = TemplateParser()
    first = p1.parse(mask_text("Verification succeeded for blk_1"))
    p1.parse(mask_text("Deleting block blk_2 file /mnt/x/blk_2"))
    p2 = TemplateParser(p1.dump_state())
    again = p2.parse(mask_text("Verification succeeded for blk_99"))
    assert again.template_id == first.template_id
    assert p2.cluster_count == 2


BGL_ENDINGS = [
    "ciod: Error reading prefix on CioStream socket to <IP>:<NUM>, Link has been severed",
    "ciod: Error reading prefix on CioStream socket to <IP>:<NUM>, Connection reset by peer",
    "program interrupt: privileged instruction...0",
    "program interrupt: imprecise exception......0",
]


def test_messages_with_other_words_stay_apart_and_values_do_not():
    """Drain merges messages when half of their words agree; for a log of unknown origin
    two different words mean another message, one may be a value."""
    p = TemplateParser(split_words=True)
    assert len({p.parse(m).template_id for m in BGL_ENDINGS}) == 4
    assert p.parse(BGL_ENDINGS[2][:-1] + "1").template == "program interrupt: privileged <*>"
    users = [p.parse(f"session opened for user {u} by <NUM>") for u in ("root", "news", "cyrus")]
    assert len({u.template_id for u in users}) == 1
    assert users[-1].template == "session opened for user <*> by <NUM>"
    again = TemplateParser(p.dump_state(), split_words=True)  # the rule survives a reload
    assert again.parse(BGL_ENDINGS[1]).template == BGL_ENDINGS[1] and again.cluster_count == 5
    # HDFS and BGL keep plain Drain, which their stored patterns were made with.
    plain = TemplateParser()
    assert len({plain.parse(m).template_id for m in BGL_ENDINGS}) < 4


def test_thousands_of_different_messages_do_not_slow_reading_down():
    """Free text makes a new pattern of every line; each was compared with all before it."""
    words = ["".join(p) for p in itertools.product("bcdfgklmnp", "aeiou", "rst", "aeiou")]
    chance = random.Random(0)

    def seconds(n):
        parser = settings_for(None, []).parser()
        lines = [" ".join(chance.choices(words, k=8)) for _ in range(n)]
        started = time.perf_counter()
        _parse_all(parser, lines)
        assert parser.cluster_count > n * 0.9
        return time.perf_counter() - started

    assert seconds(4000) < 10 * seconds(1000)
