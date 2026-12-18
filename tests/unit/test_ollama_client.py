import io
import json

from log_agent import ollama_client


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_generate_json_sends_expected_payload(monkeypatch):
    seen = {}

    def fake_urlopen(req, timeout):
        seen["url"] = req.full_url
        seen["body"] = json.loads(req.data)
        return FakeResponse(json.dumps({"response": '{"ok": true}'}).encode())

    monkeypatch.setattr(ollama_client.urllib.request, "urlopen", fake_urlopen)
    out = ollama_client.generate_json("http://h:1", "m", "hi")
    assert out == {"ok": True}
    assert seen["url"] == "http://h:1/api/generate"
    assert seen["body"]["format"] == "json"
    assert seen["body"]["stream"] is False


def test_embed_returns_vectors(monkeypatch):
    def fake_urlopen(req, timeout):
        return FakeResponse(json.dumps({"embeddings": [[0.1, 0.2], [0.3, 0.4]]}).encode())

    monkeypatch.setattr(ollama_client.urllib.request, "urlopen", fake_urlopen)
    assert ollama_client.embed("http://h:1", "e", ["a", "b"]) == [[0.1, 0.2], [0.3, 0.4]]


def test_generate_json_passes_a_schema_as_format(monkeypatch):
    seen = {}

    def fake_urlopen(req, timeout):
        seen["body"] = json.loads(req.data)
        return FakeResponse(json.dumps({"response": '{"a": "b"}'}).encode())

    monkeypatch.setattr(ollama_client.urllib.request, "urlopen", fake_urlopen)
    schema = {"type": "object", "properties": {"a": {"type": "string"}}}
    assert ollama_client.generate_json("http://h:1", "m", "hi", schema=schema) == {"a": "b"}
    assert seen["body"]["format"] == schema


def test_generate_json_sends_model_options(monkeypatch):
    seen = {}

    def fake_urlopen(req, timeout):
        seen["body"] = json.loads(req.data)
        return FakeResponse(json.dumps({"response": "{}"}).encode())

    monkeypatch.setattr(ollama_client.urllib.request, "urlopen", fake_urlopen)
    ollama_client.generate_json("http://h:1", "m", "hi", temperature=0.3, num_ctx=8192, think=True)
    assert seen["body"]["options"] == {"temperature": 0.3, "num_ctx": 8192}
    assert seen["body"]["think"] is True
    ollama_client.generate_json("http://h:1", "m", "hi")
    assert seen["body"]["options"] == {"temperature": 0.0} and seen["body"]["think"] is False
