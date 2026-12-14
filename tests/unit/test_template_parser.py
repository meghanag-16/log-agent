from log_agent.masking.regex_masker import mask_text
from log_agent.parsing.template_parser import TemplateParser, extract_params, variable_positions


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
