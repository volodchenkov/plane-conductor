"""Shared redaction of secrets in text that leaves the process (tower errors, run logs,
alerts, the run journal)."""

from __future__ import annotations

from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.redaction import (
    diagnostic_text,
    error_detail,
    redact,
    register_workspace_secrets,
)


def test_redact_takes_the_bearer_token_not_only_the_scheme() -> None:
    assert redact("Authorization: Bearer abc.def-123 rest") == "[redacted] rest"
    assert "xyz789" not in redact("token=xyz789 ok")


def test_redact_takes_json_quoted_authorization_headers() -> None:
    for text in (
        '{"Authorization": "Bearer abc.def-123", "x": 1}',
        '{"authorization":"Bearer abc.def-123"}',
        "{'api_key': 'abc.def-123'}",
        '"token": "abc.def-123"',
    ):
        out = redact(text)
        assert "abc.def-123" not in out and "[redacted]" in out, (text, out)


def test_registered_workspace_credentials_are_redacted(workspace_config: WorkspaceConfig) -> None:
    register_workspace_secrets([workspace_config])
    key = workspace_config.plane_api_key.get_secret_value()
    secret = workspace_config.webhook_secret.get_secret_value()
    assert redact(f"a {key} b {secret} c") == "a [redacted] b [redacted] c"


def test_diagnostic_text_is_one_redacted_bounded_line() -> None:
    text = diagnostic_text("line one\n  token=abc123\n" + "x" * 50, 30)
    assert "\n" not in text and "abc123" not in text
    assert len(text) == 30 and text.endswith("…")
    assert error_detail(ValueError("bad\nvalue")) == "ValueError: bad value"
    assert error_detail(KeyError()) == "KeyError"


def test_bare_credential_words_in_diagnostics_are_kept() -> None:
    for text in (
        "Token expired",
        "session token expired",
        "secret store unavailable",
        "authorization failed for user",
        "invalid api key",
    ):
        assert redact(text) == text


def test_bearer_token_alone_is_redacted() -> None:
    assert redact("sent Bearer abc.def-123 upstream") == "sent [redacted] upstream"


def test_registered_secrets_end_with_their_scope() -> None:
    """The isolation the autouse fixture applies to every test, checked in one test."""
    from plane_conductor.redaction import register_secrets
    from tests.helpers import isolated_secrets

    with isolated_secrets():
        register_secrets(["scoped-secret-123"])
        assert redact("x scoped-secret-123") == "x [redacted]"
    assert redact("x scoped-secret-123") == "x scoped-secret-123"
