import pytest

from emberwatch.masking.regex_masker import extract_block_ids, mask_text


@pytest.mark.parametrize(
    ("text", "masked"),
    [
        ("src: /10.250.19.102:54106 dest", "src: /<IP>:54106 dest"),
        ("10.0.1.13:50010:Got exception", "<IP>:50010:Got exception"),
        ("blk_38865049064139660 and blk_-6952295868487656571", "<BLOCK_ID> and <BLOCK_ID>"),
        ("a.b@example.org id 123e4567-e89b-12d3-a456-426614174000", "<EMAIL> id <UUID>"),
        # four numbers make an address only when each is at most 255 and there is no fifth
        ("size 67108864 version 1.2.3", "size 67108864 version 1.2.3"),
        ("value 1.2.3.4.5 or 1.2.3.256", "value 1.2.3.4.5 or 1.2.3.256"),
    ],
)
def test_values_are_masked_without_changing_the_number_of_words(text, masked):
    assert mask_text(text) == masked
    assert len(masked.split()) == len(text.split())  # the parser relies on this


def test_extract_block_ids_distinct_in_order():
    line = "ask 10.0.0.1:50010 to delete  blk_2 blk_-1 blk_2"
    assert extract_block_ids(line) == ["blk_2", "blk_-1"]
