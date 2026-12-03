"""Redaction of secrets from text that leaves the process: tool errors, run logs, alerts.

One set of rules for tower (errors an agent sees) and the runner (agent CLI errors that go
to the run log and Plane alerts).
"""

from __future__ import annotations

import base64
import re
from collections.abc import Iterable

from plane_conductor.conductor_config import SECRET_FIELDS, WorkspaceConfig

#: Exact secret values of every loaded workspace config (Plane API keys, webhook secrets).
_SECRET_VALUES: set[str] = set()
#: Credential shapes, never a bare word ("Token expired" stays readable):
#: ``key=value``, ``key: value``, JSON / dict style ``"key": "value"`` (the value may start
#: with ``Bearer`` or ``Basic``), and a ``Bearer <token>`` on its own. A ``Basic <base64>``
#: on its own: :data:`_BASIC_RE`.
_SECRET_RE = re.compile(
    r"(?i)(?:api[-_ ]?key|token|secret|authorization)[^\s=:\"']*[\"']?\s*[=:]\s*[\"']?"
    r"(?:(?:bearer|basic)\s+)?[^\s\"']+"
    r"|\bbearer\s+[A-Za-z0-9._~+/=-]+"
)
#: ``Basic <word>``: redacted when the word decodes as base64 to ``user:password`` (RFC 7617),
#: so "basic authentication" stays readable and a short ``Basic YTpi`` (``a:b``) does not.
_BASIC_RE = re.compile(r"(?i)\bbasic\s+([A-Za-z0-9+/]{4,}={0,2})(?![A-Za-z0-9+/=])")
#: Field names whose value is a credential whatever it looks like (nested headers, config
#: objects, ``DOCKER_AUTH_CONFIG``, ``auth``): :func:`is_credential_field`.
_CREDENTIAL_FIELD_RE = re.compile(
    r"(?i)(?:api[-_]?key|token|secret|passw(?:or)?d|authorization|cookie|credential"
    r"|(?:^|[^a-z])auth(?:[^a-z]|config|$))"
)


def _basic_credential(match: re.Match[str]) -> str:
    word = match.group(1)
    try:
        decoded = base64.b64decode(word + "=" * (-len(word) % 4), validate=True)
    except ValueError:
        return match.group(0)
    return "[redacted]" if b":" in decoded else match.group(0)


#: Longest exception text in a log line or alert.
ERROR_DETAIL_MAX = 300


def register_secrets(values: list[str]) -> None:
    """Add exact secret values to the redaction set (ignores short/empty ones)."""
    _SECRET_VALUES.update(v for v in values if v and len(v) >= 4)


def register_workspace_secrets(workspaces: Iterable[WorkspaceConfig]) -> None:
    """Register every credential field (:data:`SECRET_FIELDS`) of the given workspaces."""
    register_secrets(
        [getattr(ws, name).get_secret_value() for ws in workspaces for name in SECRET_FIELDS]
    )


def diagnostic_text(text: str, limit: int = ERROR_DETAIL_MAX) -> str:
    """Text for a log line, alert or start-failure cause: redacted, one line, at most
    ``limit`` characters (cut with ``…``)."""
    text = " ".join(redact(text).split())
    if len(text) > limit:
        text = text[: limit - 1] + "…"
    return text


def error_detail(exc: BaseException) -> str:
    """``Type: message`` of an exception for logs and alerts (:func:`diagnostic_text`)."""
    text = diagnostic_text(str(exc))
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__


def is_credential_field(name: str) -> bool:
    """A field whose value is masked whole, whatever it looks like (``X-API-KEY``,
    ``password``, ``credentials``…). The journal serializer decides which fields it keeps."""
    return bool(_CREDENTIAL_FIELD_RE.search(name))


def secrets_registered() -> bool:
    return bool(_SECRET_VALUES)


def redact(text: str) -> str:
    """Strip configured secret values and ``key=value`` credential shapes from ``text``."""
    for secret in sorted(_SECRET_VALUES, key=len, reverse=True):
        text = text.replace(secret, "[redacted]")
    return _BASIC_RE.sub(_basic_credential, _SECRET_RE.sub("[redacted]", text))
