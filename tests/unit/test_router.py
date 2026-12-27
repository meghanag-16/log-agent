"""Budgets and routing with fake providers and a fake clock: nothing goes on the network."""

import httpx
import pytest

from emberwatch.llm.budget import Budget, Limits, _duration
from emberwatch.llm.providers import Provider, ProviderError, Reply, parse_json
from emberwatch.llm.router import NoModelAvailable, Router


class Clock:
    def __init__(self, t=1_800_000_000.0):
        self.t = t

    def __call__(self):
        return self.t


def test_minute_day_and_reserve_limits(tmp_path):
    clock = Clock()
    b = Budget(tmp_path / "u.json", now=clock)
    lim = Limits(rpm=2, rpd=5, tpm=1000, tpd=None, reserve=0.4)
    assert b.can_call("g", lim, 100)[0]
    b.record("g", lim, 100)
    b.record("g", lim, 100)
    ok, why = b.can_call("g", lim, 100)
    assert not ok and "this minute" in why
    clock.t += 61
    assert b.can_call("g", lim, 100)[0]
    b.record("g", lim, 100)  # 3 today
    ok, why = b.can_call("g", lim, 100, priority="triage")  # triage cap = 5 * 0.6 = 3
    assert not ok and "today" in why
    assert b.can_call("g", lim, 100, priority="fix")[0]
    assert not b.can_call("g", lim, 2000)[0]  # over tokens per minute
    clock.t += 86_400  # next day
    assert Budget(tmp_path / "u.json", now=clock).can_call("g", lim, 100, "triage")[0]


def test_cooldown_and_headers(tmp_path):
    clock = Clock()
    b = Budget(tmp_path / "u.json", now=clock)
    lim = Limits(rpm=10, rpd=100)
    b.cooldown("g", lim, 30)
    assert "rate limited" in b.can_call("g", lim, 1)[1]
    clock.t += 31
    assert b.can_call("g", lim, 1)[0]
    b.from_headers(
        "g", lim, {"x-ratelimit-remaining-requests": "0", "x-ratelimit-reset-requests": "2m0.5s"}
    )
    assert not b.can_call("g", lim, 1)[0]
    clock.t += 121
    assert b.can_call("g", lim, 1)[0]
    assert _duration("7.66s") == pytest.approx(7.66) and _duration("120ms") == 0.12


class FakeProvider(Provider):
    def __init__(self, name, cloud, replies, limits=None):
        super().__init__(
            name,
            "openai",
            "http://x",
            f"{name}-model",
            "k",
            limits or Limits(rpm=10, rpd=10),
            cloud,
        )
        self.replies = list(replies)
        self.calls = 0

    def chat(self, system, user, options=None):
        self.calls += 1
        r = self.replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return Reply(r, 50, {})


GOOD = '{"answer": 1}'


def _router(tmp_path, **providers):
    return Router(providers, Budget(tmp_path / "u.json", now=Clock()))


def test_fix_goes_to_cloud_first_and_triage_to_local(tmp_path):
    groq, local = FakeProvider("groq", True, [GOOD]), FakeProvider("ollama", False, [GOOD])
    r = _router(tmp_path, groq=groq, ollama=local)
    assert r.run("fix", "s", "u", lambda d: d).provider == "groq"
    assert r.run("triage", "s", "u", lambda d: d).provider == "ollama"


def test_checks_are_planned_by_lite_cloud_models_only(tmp_path):
    strong, lite = _model("groq", "big", True, [GOOD]), _model("groq", "small", False, [GOOD])
    local = FakeProvider("ollama", False, [GOOD])
    r = _router(tmp_path, **{strong.name: strong, lite.name: lite}, ollama=local)
    r.run("plan", "s", "u", lambda d: d)
    assert (strong.calls, lite.calls) == (0, 1)
    with pytest.raises(NoModelAvailable):
        _router(tmp_path, ollama=local).run("plan", "s", "u", lambda d: d)
    assert local.calls == 0


def test_rate_limit_moves_on_and_cools_down(tmp_path):
    groq = FakeProvider("groq", True, [ProviderError("429", retry_after=20, rate_limited=True)])
    gem = FakeProvider("gemini", True, ["not json", GOOD])
    local = FakeProvider("ollama", False, [GOOD])
    r = _router(tmp_path, groq=groq, gemini=gem, ollama=local)
    out = r.run("fix", "s", "u", lambda d: d)
    assert out.provider == "ollama"  # gemini's answer was not JSON
    assert any("groq" in t and "429" in t for t in out.tried)
    assert "rate limited" in r.budget.can_call("groq", groq.limits, 1)[1]
    assert r.run("fix", "s", "u", lambda d: d).provider == "gemini"  # groq still cooling


def test_budget_exhausted_skips_without_calling(tmp_path):
    groq = FakeProvider("groq", True, [GOOD], Limits(rpm=10, rpd=1))
    local = FakeProvider("ollama", False, [GOOD, GOOD])
    r = _router(tmp_path, groq=groq, ollama=local)
    r.run("fix", "s", "u", lambda d: d)
    out = r.run("fix", "s", "u", lambda d: d)
    assert out.provider == "ollama" and groq.calls == 1
    assert "requests today" in out.tried[0]


def test_nothing_available(tmp_path):
    r = _router(tmp_path, ollama=FakeProvider("ollama", False, [ProviderError("down")]))
    with pytest.raises(NoModelAvailable, match="down"):
        r.run("fix", "s", "u", lambda d: d)


def test_parse_json_strips_fences():
    assert parse_json('```json\n{"a": 1}\n```') == {"a": 1}
    with pytest.raises(ValueError):
        parse_json("no json")


def test_catalog_models_expand_with_own_limits(monkeypatch):
    from emberwatch.llm.providers import load_providers

    for k in ("GROQ_MODELS", "GEMINI_MODELS", "OPENROUTER_MODELS", "GEMINI_MODEL",
              "GROQ_MODEL", "OPENROUTER_MODEL", "GEMINI_RPM", "GEMINI_RPD"):  # fmt: skip
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("GEMINI_API_KEY", "k")
    monkeypatch.setenv("OPENROUTER_API_KEY", "k")
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    monkeypatch.setenv("OLLAMA_DISABLED", "1")
    ps = load_providers()
    flash, lite = ps["gemini:gemini-3.8-flash"], ps["gemini:gemini-3.5-flash-lite"]
    assert (flash.limits.rpm, flash.limits.rpd, flash.strong) == (5, 20, True)
    assert (lite.limits.rpm, lite.limits.rpd, lite.strong) == (15, 500, False)
    assert flash.budget_key != lite.budget_key  # Gemini quotas are per model
    assert flash.limits.day_tz == "America/Los_Angeles"
    ors = [p for p in ps.values() if p.group == "openrouter"]
    assert len(ors) > 1 and {p.budget_key for p in ors} == {"openrouter"}  # one account
    assert all((p.limits.rpm, p.limits.rpd) == (20, 50) for p in ors)


def test_models_env_with_own_limits_and_preferred_model(monkeypatch):
    from emberwatch.llm.providers import load_providers

    monkeypatch.setenv("GEMINI_API_KEY", "k")
    monkeypatch.setenv("GEMINI_MODELS", "gemini-3.5-flash-lite,new-model=2/9/-/-,other")
    monkeypatch.setenv("GEMINI_MODEL", "gemini-3.8-flash")
    monkeypatch.setenv("OLLAMA_DISABLED", "1")
    for k in ("GROQ_API_KEY", "OPENROUTER_API_KEY", "GEMINI_RPM", "GEMINI_RPD"):
        monkeypatch.delenv(k, raising=False)
    ps = load_providers()
    assert list(ps) == ["gemini:gemini-3.8-flash", "gemini:gemini-3.5-flash-lite",
                        "gemini:new-model", "gemini:other"]  # fmt: skip
    assert (ps["gemini:new-model"].limits.rpm, ps["gemini:new-model"].limits.rpd) == (2, 9)
    assert (ps["gemini:other"].limits.rpm, ps["gemini:other"].limits.rpd) == (5, 20)  # cautious


def _model(group, model, strong, replies, key=None):
    p = FakeProvider(f"{group}:{model}", True, replies)
    p.group, p.strong, p.budget_key = group, strong, key or p.name
    return p


def test_fix_uses_strong_models_first_and_triage_lite_first(tmp_path):
    strong = _model("gemini", "flash", True, [GOOD])
    strong.limits = Limits(rpm=5, rpd=1)
    lite = _model("gemini", "lite", False, [GOOD, GOOD])
    r = _router(tmp_path, **{strong.name: strong, lite.name: lite})
    assert r.run("fix", "s", "u", lambda d: d).model == "gemini:flash-model"
    assert r.run("triage", "s", "u", lambda d: d).model == "gemini:lite-model"
    assert r.run("fix", "s", "u", lambda d: d).model == "gemini:lite-model"  # flash day quota used
    assert strong.calls == 1 and lite.calls == 2


def test_out_of_quota_model_moves_to_next_model_and_provider_filter(tmp_path):
    a = _model("gemini", "a", True, [GOOD])
    a.limits = Limits(rpm=10, rpd=1)
    b = _model("gemini", "b", True, [GOOD, GOOD])
    r = _router(tmp_path, **{a.name: a, b.name: b})
    assert r.run("fix", "s", "u", lambda d: d).model == "gemini:a-model"
    routed = r.run("fix", "s", "u", lambda d: d, only="gemini")
    assert routed.model == "gemini:b-model" and "requests today" in routed.tried[0]
    assert r.run("fix", "s", "u", lambda d: d, only="gemini:b").model == "gemini:b-model"


def test_prompt_larger_than_token_limit_is_skipped(tmp_path):
    small = _model("gemini", "gemma", True, [GOOD])
    small.limits = Limits(rpm=30, rpd=100, tpm=100)
    r = _router(tmp_path, **{small.name: small}, ollama=FakeProvider("ollama", False, [GOOD]))
    routed = r.run("fix", "s", "x" * 3000, lambda d: d)
    assert routed.provider == "ollama" and small.calls == 0


def _answer(status=200, **kwargs):
    return httpx.Response(status, request=httpx.Request("POST", "http://x"), **kwargs)


GOOD_ANSWER = {"choices": [{"message": {"content": '{"a": 1}'}}], "usage": {"total_tokens": 7}}
BAD_ANSWERS = {
    "429": _answer(429, headers={"Retry-After": "17"}),
    "500": _answer(500, text="oops"),
    "web page instead of JSON": _answer(200, text="<html>login</html>"),
    "no choices": _answer(200, json={"choices": []}),
    "content is no JSON": _answer(200, json={"choices": [{"message": {"content": None}}]}),
    "no connection": httpx.ConnectError("refused"),
}


@pytest.mark.parametrize("bad", BAD_ANSWERS.values(), ids=BAD_ANSWERS)
def test_every_kind_of_bad_cloud_answer_moves_on_to_the_next_model(tmp_path, monkeypatch, bad):
    """Real provider code; only the network call is replaced."""
    sent = []

    def post(url, json, timeout, headers=None):
        sent.append(url)
        reply = bad if "first" in url else _answer(json=GOOD_ANSWER)
        if isinstance(reply, Exception):
            raise reply
        return reply

    monkeypatch.setattr(httpx, "post", post)
    clock = Clock()
    budget = Budget(tmp_path / "u.json", now=clock)
    limits = Limits(rpm=10, rpd=100)
    providers = {
        n: Provider(n, "openai", f"http://{n}/v1", "m", "key", limits, True)
        for n in ("groq", "gemini")
    }
    providers["groq"].base_url = "http://first/v1/"
    out = Router(providers, budget).run("fix", "s", "u", lambda d: d)
    assert (out.data, out.provider, out.tokens) == ({"a": 1}, "gemini", 7)
    assert sent == ["http://first/v1/chat/completions", "http://gemini/v1/chat/completions"]
    assert len(out.tried) == 1 and out.tried[0].startswith("groq: ")
    limited = isinstance(bad, httpx.Response) and bad.status_code == 429
    assert budget.can_call("groq", limits, 1)[0] is not limited
    clock.t += 18  # the wait the provider asked for is over
    assert budget.can_call("groq", limits, 1)[0]


def test_ollama_answers(monkeypatch):
    p = Provider("ollama", "ollama", "http://x", "m", None, Limits(), False)
    replies = [
        _answer(json={"message": {"content": "{}"}, "prompt_eval_count": 5, "eval_count": 2}),
        _answer(404, text="model not found"),
        _answer(json={"error": "out of memory"}),
    ]
    monkeypatch.setattr(httpx, "post", lambda *a, **k: replies.pop(0))
    assert (r := p.chat("s", "u")).text == "{}" and r.tokens == 7
    for reason in ("model not found", "out of memory"):
        with pytest.raises(ProviderError, match=reason):
            p.chat("s", "u")


def test_limits_are_reached_exactly(tmp_path):
    b = Budget(tmp_path / "u.json", now=Clock())
    lim = Limits(rpm=None, rpd=None, tpm=100, tpd=150)
    assert b.can_call("g", lim, 100)[0] and not b.can_call("g", lim, 101)[0]
    b.record("g", lim, 60)
    assert b.can_call("g", lim, 40)[0] and not b.can_call("g", lim, 41)[0]
    day = Limits(rpm=None, rpd=None, tpm=None, tpd=150)
    assert b.can_call("g", day, 90)[0] and "tokens today" in b.can_call("g", day, 91)[1]


def test_the_judge_is_not_replaced_by_another_provider(tmp_path):
    gem = _model("gemini", "flash", True, [GOOD])
    groq = _model("groq", "big", True, [GOOD])
    r = _router(tmp_path, **{gem.name: gem, groq.name: groq})
    assert r.run("judge", "s", "u", lambda d: d).provider == "gemini"
    with pytest.raises(NoModelAvailable):
        _router(tmp_path, **{groq.name: groq}).run("judge", "s", "u", lambda d: d)


def test_gemini_has_room_to_think_and_says_when_it_was_not_enough(monkeypatch):
    """Its thinking counts as part of the answer: with 1,200 tokens nothing was left to say."""
    sent = []
    cut = {"choices": [{"message": {}, "finish_reason": "length"}]}

    def post(url, json, timeout, headers=None):
        sent.append(json)
        return _answer(json=cut)

    monkeypatch.setattr(httpx, "post", post)
    for group, model in (("gemini", "gemini-3.8-flash"), ("gemini", "gemma-4"), ("groq", "m")):
        p = Provider(f"{group}:{model}", "openai", "http://x", model, "k", Limits(), True,
                     group=group)  # fmt: skip
        with pytest.raises(ProviderError, match="length limit"):
            p.chat("s", "u")
    assert [b["max_tokens"] for b in sent] == [8192, 8192, 1200]
    assert [b.get("reasoning_effort") for b in sent] == ["low", None, None]


def test_two_programs_share_one_budget(tmp_path):
    """The API and a command run at the same time; neither may undo what the other counted."""
    path = tmp_path / "usage.json"
    limits = Limits(rpm=None, rpd=3, tpm=None, tpd=None)
    one, two = Budget(path), Budget(path)
    for budget in (one, two, one):
        assert budget.can_call("g", limits, 1)[0]
        budget.record("g", limits, 1)
    assert not one.can_call("g", limits, 1)[0] and not two.can_call("g", limits, 1)[0]


def test_a_misspelt_provider_is_named(tmp_path, monkeypatch):
    monkeypatch.setenv("LLM_FIX_ORDER", "grok,groq")
    groq = _model("groq", "big", True, [ProviderError("down")])
    with pytest.raises(NoModelAvailable, match="grok: not configured"):
        _router(tmp_path, **{groq.name: groq}).run("fix", "s", "u", lambda d: d)
