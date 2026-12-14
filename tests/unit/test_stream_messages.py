from log_agent.ingestion.stream import decode, encode


def test_encode_decode_round_trip():
    key, value = encode("HDFS.log", 42, "081109 203615 148 INFO a.b: text")
    assert key == b"HDFS.log:42"
    assert decode(value) == ("HDFS.log", 42, "081109 203615 148 INFO a.b: text")
