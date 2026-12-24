import io
import json

from log_agent import ollama_client


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_requests_and_replies(monkeypatch):
    seen, replies = {}, []

    def fake_urlopen(req, timeout):
        seen.update(url=req.full_url, body=json.loads(req.data))
        return FakeResponse(json.dumps(replies.pop()).encode())

    monkeypatch.setattr(ollama_client.urllib.request, "urlopen", fake_urlopen)
    replies.append({"response": '{"ok": true}'})
    assert ollama_client.generate_json("http://h:1", "m", "hi") == {"ok": True}
    assert seen["url"] == "http://h:1/api/generate"
    body = seen["body"]
    assert (body["format"], body["stream"], body["think"]) == ("json", False, False)
    assert body["options"] == {"temperature": 0.0}
    schema = {"type": "object"}
    replies.append({"response": "{}"})
    ollama_client.generate_json("http://h:1", "m", "hi", schema=schema, num_ctx=8192, think=True)
    assert seen["body"]["format"] == schema and seen["body"]["think"] is True
    assert seen["body"]["options"] == {"temperature": 0.0, "num_ctx": 8192}
    replies.append({"embeddings": [[0.1, 0.2]]})
    assert ollama_client.embed("http://h:1", "e", ["a"]) == [[0.1, 0.2]]
