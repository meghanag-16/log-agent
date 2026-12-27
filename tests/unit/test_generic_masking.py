from emberwatch.logs.masking import redact, template_text


def test_secrets_are_redacted():
    cases = {
        "postgres://admin:hunter2@db:5432/app": "postgres://<CREDENTIALS>@db:5432/app",
        "api_key=gsk_abcdefghijklmnopqrstuvwxyz123456": "api_key=<API_KEY>",
        "Authorization: Bearer abc.def.ghijklmnop": "Authorization: Bearer <SECRET>",
        "password: s3cretpass": "password: <SECRET>",
        "mail bob@example.com from 10.0.0.12": "mail <EMAIL> from <IP>",
    }
    for text, want in cases.items():
        assert redact(text)[0] == want
    assert redact("token count 42 and 0 errors") == ("token count 42 and 0 errors", 0)


def test_template_text_hides_changing_values():
    out = template_text("size 67108864 from /10.0.0.1:50010 at /var/log/a.log 0x1f3a")
    assert out == "size <NUM> from /<IP> at <PATH> <HEX>"
