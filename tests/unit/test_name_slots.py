import pytest

from emberwatch.masking.name_slots import mask_name_slots, template_words


@pytest.mark.parametrize(
    ("text", "template", "expected", "n"),
    [
        ("Block deleted by Priya at <IP>", "Block deleted by <*> at <IP>",
         "Block deleted by <PERSON> at <IP>", 1),
        # template words are never touched, even when they look like names
        ("Receiving block <BLOCK_ID> src: /<IP>", "Receiving block <BLOCK_ID> src: /<IP>",
         "Receiving block <BLOCK_ID> src: /<IP>", 0),
        # slot values that are not one capitalised word stay
        ("PacketResponder 1 for block <BLOCK_ID> terminating",
         "PacketResponder <*> for block <BLOCK_ID> terminating",
         "PacketResponder 1 for block <BLOCK_ID> terminating", 0),
        ("file /user/root/x size 67108864", "file <*> size <*>",
         "file /user/root/x size 67108864", 0),
        ("owner ALICE", "owner <*>", "owner ALICE", 0),
        # a line that does not line up with its template is left alone
        ("deleted by Priya Rao", "deleted by <*>", "deleted by Priya Rao", 0),
    ],
)  # fmt: skip
def test_name_shaped_slot_values_are_masked(text, template, expected, n):
    assert mask_name_slots(text, template) == (expected, n)


def test_log_words_in_slots_are_not_names():
    template = "writeBlock <BLOCK_ID> received exception <*> <*>"
    line = "writeBlock <BLOCK_ID> received exception Broken pipe"
    assert mask_name_slots(line, template) == (line, 0)  # KNOWN_LOG_WORDS
    known = template_words(["PacketResponder <*> for block <BLOCK_ID> Interrupted.", "Served"])
    assert {"PacketResponder", "Interrupted", "Served"} <= known
    assert mask_name_slots("Block Served", "Block <*>", known) == ("Block Served", 0)
