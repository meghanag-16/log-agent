from log_agent.masking.regex_masker import extract_block_ids, mask_text


def test_masks_ip_with_port_and_slash():
    assert mask_text("src: /10.250.19.102:54106 dest") == "src: /<IP>:54106 dest"


def test_masks_block_ids_including_negative():
    out = mask_text("block blk_38865049064139660 and blk_-6952295868487656571")
    assert out == "block <BLOCK_ID> and <BLOCK_ID>"


def test_masks_email_and_uuid():
    out = mask_text("user a.b@example.org id 123e4567-e89b-12d3-a456-426614174000")
    assert out == "user <EMAIL> id <UUID>"


def test_ip_at_start_followed_by_colon():
    assert mask_text("10.0.1.13:50010:Got exception") == "<IP>:50010:Got exception"


def test_does_not_mask_version_like_numbers():
    # Four dotted groups only when each group is a valid octet and not part of a longer run.
    assert mask_text("size 67108864 version 1.2.3") == "size 67108864 version 1.2.3"
    assert mask_text("value 1.2.3.4.5") == "value 1.2.3.4.5"


def test_token_count_is_unchanged():
    line = "Receiving block blk_-1 src: /10.0.0.1:5 dest: /10.0.0.2:50010 by a@b.io"
    assert len(mask_text(line).split()) == len(line.split())


def test_extract_block_ids_distinct_in_order():
    line = "ask 10.0.0.1:50010 to delete  blk_2 blk_-1 blk_2"
    assert extract_block_ids(line) == ["blk_2", "blk_-1"]
