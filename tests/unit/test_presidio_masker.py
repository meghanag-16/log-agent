import pytest

from log_agent.masking.presidio_masker import mask_for_model


@pytest.mark.parametrize(
    ("text", "hidden", "placeholder"),
    [
        ("Receiving block blk_-160899 src: /10.250.19.102:54106", "10.250.19.102", "<IP>"),
        ("Receiving block blk_-160899 src: /10.250.19.102:54106", "blk_-160899", "<BLOCK_ID>"),
        ("contact jane.doe@example.com for access", "jane.doe@example.com", "<EMAIL>"),
        ("request 123e4567-e89b-12d3-a456-426614174000 failed", "123e4567", "<UUID>"),
        ("Login failed for John Smith from the admin console", "John Smith", "<PERSON>"),
    ],
)
def test_sensitive_values_are_replaced(text, hidden, placeholder):
    out = mask_for_model(text)
    assert hidden not in out
    assert placeholder in out


def test_plain_hdfs_text_is_left_alone():
    text = "PacketResponder 1 for block terminating"
    assert mask_for_model(text) == text


def test_no_network_needed(monkeypatch):
    # Masking must work offline: any attempt to open a socket fails the test.
    import socket

    def no_network(*args, **kwargs):
        raise AssertionError("masking tried to use the network")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    assert "<EMAIL>" in mask_for_model("mail ops@example.net now")
