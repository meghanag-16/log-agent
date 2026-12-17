import pytest

from log_agent.masking.presidio_masker import mask_for_model, mask_for_model_with_count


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


def test_count_of_replaced_values():
    text, n = mask_for_model_with_count("John Smith wrote to ops@example.net from 10.0.0.1")
    assert n == 3
    assert "<PERSON>" in text and "<EMAIL>" in text and "<IP>" in text


@pytest.mark.parametrize(
    "text",
    [
        # Measured false positives of spaCy's small model on HDFS_v1 templates.
        "Unexpected error trying to delete block <BLOCK_ID>. BlockInfo not found in volumeMap.",
        "PacketResponder <BLOCK_ID> <*> Exception java.net.SocketTimeoutException: <*> millis "
        "timeout while waiting for channel to be ready for read. ch : "
        "java.nio.channels.SocketChannel[connected <*> remote=/<IP>:50010]",
        "PacketResponder <BLOCK_ID> <*> Exception java.io.IOException: Broken pipe",
    ],
)
def test_log_words_are_not_taken_for_names(text):
    assert mask_for_model_with_count(text) == (text, 0)


def test_person_filter_rules():
    from log_agent.masking.presidio_masker import is_false_person

    assert is_false_person("PERSON", "BlockInfo")
    assert is_false_person("PERSON", "java.nio.channels")
    assert is_false_person("PERSON", "Broken")
    assert not is_false_person("PERSON", "Jane Doe")
    assert not is_false_person("EMAIL_ADDRESS", "x")
