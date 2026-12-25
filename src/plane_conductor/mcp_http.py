"""Streamable-HTTP transport shared by plane-tower and plane-conductor-mcp.

Both servers run only as stateless JSON streamable HTTP behind a bearer token:
no server-side sessions, so a restart or a network drop never invalidates a
client "session", and every request carries its own credentials.

* :class:`BearerAuthMiddleware` checks the token on **every** HTTP request
  before the MCP app sees it (a request carrying ``Mcp-Session-Id`` included).
* The tower reads the optional ``X-Plane-Workspace`` header into
  :data:`REQUEST_WORKSPACE`, the default workspace of that request only.
* The token is read once from the file named by ``MCP_TOKEN_FILE`` (laid out
  by the unit's ``ExecStartPre`` from the vault); a missing, empty or short
  token stops the process (fail closed).
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import os
from collections.abc import Callable, Coroutine
from contextvars import ContextVar
from pathlib import Path
from typing import Any

import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from starlette.types import ASGIApp, Receive, Scope, Send

from plane_conductor.conductor_config import WORKSPACE_SLUG_RE
from plane_conductor.redaction import register_secrets

#: A shorter token is refused at start (32 random bytes in base64url are 43 chars).
MIN_TOKEN_LENGTH = 32

#: Default workspace of the request being served (``X-Plane-Workspace``), tower only.
REQUEST_WORKSPACE: ContextVar[str | None] = ContextVar("plane_request_workspace", default=None)

_DEFAULT_ALLOWED_HOSTS = ("127.0.0.1:*", "localhost:*")


class TokenFileError(RuntimeError):
    """The token file is missing, unreadable, empty or too short. Never carries the value."""


def load_token(path: str | os.PathLike[str] | None) -> str:
    """Read the bearer token from ``path`` and register it for log redaction.

    Raises :class:`TokenFileError` (message without the value) when the path is not
    given, the file is unreadable, or the token is shorter than :data:`MIN_TOKEN_LENGTH`.
    """
    if not path:
        raise TokenFileError("MCP_TOKEN_FILE is not set")
    try:
        token = Path(path).read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError) as exc:
        raise TokenFileError(f"cannot read token file {path}: {type(exc).__name__}") from exc
    if len(token) < MIN_TOKEN_LENGTH:
        raise TokenFileError(f"token in {path} is empty or shorter than {MIN_TOKEN_LENGTH}")
    register_secrets([token])
    return token


async def _respond(send: Send, status: int, headers: list[tuple[bytes, bytes]]) -> None:
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": b""})


class BearerAuthMiddleware:
    """Pure-ASGI bearer check in front of the MCP app.

    HTTP: exactly one ``Authorization: Bearer <token>`` header, compared in constant
    time; anything else → 401 with an empty body and the request body unread. After
    the check: non-POST → 405. Lifespan passes through (the SDK app starts its
    session manager there); any other scope is closed.
    """

    def __init__(self, app: ASGIApp, token: str) -> None:
        self.app = app
        self._token = token.encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        kind = scope["type"]
        if kind == "lifespan":
            await self.app(scope, receive, send)
            return
        if kind != "http":
            if kind == "websocket":
                await send({"type": "websocket.close", "code": 1008})
            return
        headers: list[tuple[bytes, bytes]] = scope["headers"]
        auth = [v for k, v in headers if k.lower() == b"authorization"]
        if len(auth) != 1 or not self._authorized(auth[0]):
            await _respond(send, 401, [(b"www-authenticate", b"Bearer"), (b"content-length", b"0")])
            return
        if scope["method"] != "POST":
            await _respond(send, 405, [(b"allow", b"POST"), (b"content-length", b"0")])
            return
        reset = None
        # Exactly one header: a client and a proxy that disagree must not pick a workspace by
        # their order (a repeated header is as good as none; the tool then names the known slugs).
        raw = [v for k, v in headers if k.lower() == b"x-plane-workspace"]
        slug = raw[0].decode("latin-1").strip() if len(raw) == 1 else ""
        if WORKSPACE_SLUG_RE.fullmatch(slug):
            reset = REQUEST_WORKSPACE.set(slug)
        try:
            await self.app(scope, receive, send)
        finally:
            if reset is not None:
                REQUEST_WORKSPACE.reset(reset)

    def _authorized(self, value: bytes) -> bool:
        scheme, _, candidate = value.partition(b" ")
        if scheme.lower() != b"bearer" or not candidate:
            return False
        return hmac.compare_digest(candidate, self._token)


def _transport_security() -> TransportSecuritySettings:
    raw = os.environ.get("MCP_ALLOWED_HOSTS", "")
    hosts = [h.strip() for h in raw.split(",") if h.strip()] or list(_DEFAULT_ALLOWED_HOSTS)
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True, allowed_hosts=hosts, allowed_origins=[]
    )


def build_app(mcp: MCPServer, *, token: str, path: str) -> ASGIApp:
    """The MCP streamable-HTTP app (stateless, JSON) wrapped in the bearer middleware."""
    app = mcp.streamable_http_app(
        streamable_http_path=path,
        stateless_http=True,
        json_response=True,
        transport_security=_transport_security(),
        host="127.0.0.1",
    )
    return BearerAuthMiddleware(app, token)


async def serve(
    mcp: MCPServer,
    *,
    path: str,
    port: int,
    token: str,
    background: Callable[[], Coroutine[Any, Any, None]] | None = None,
) -> None:
    """Serve ``mcp`` on 127.0.0.1:``port`` until stopped; ``background`` runs beside it in the same loop."""
    config = uvicorn.Config(
        build_app(mcp, token=token, path=path),
        host="127.0.0.1",
        port=port,
        access_log=False,
        ws="none",
        timeout_graceful_shutdown=10,
        log_level="warning",
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(background()) if background else None
    try:
        await server.serve()
    except asyncio.CancelledError:
        # A cancelled serve() skips uvicorn's own shutdown: close the listening sockets here.
        if server.started:
            await server.shutdown()
        raise
    finally:
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


def token_from_env() -> str:
    """The bearer token from the file named by `MCP_TOKEN_FILE`, or exit non-zero.

    The message never contains the value. Call it first in a console script: a server with
    no valid token must stop before it touches anything else (Plane, the registry).
    """
    try:
        return load_token(os.environ.get("MCP_TOKEN_FILE"))
    except TokenFileError as exc:
        raise SystemExit(f"plane-conductor MCP: {exc}") from None


def run_http(
    mcp: MCPServer,
    *,
    default_path: str,
    default_port: int,
    token: str | None = None,
    background: Callable[[], Coroutine[Any, Any, None]] | None = None,
) -> None:
    """Console-script body: serve forever with the token (read via :func:`token_from_env` when
    not given) and the env config.

    `MCP_HTTP_PORT` / `MCP_HTTP_PATH` override the per-server defaults.
    """
    token = token or token_from_env()
    raw_port = os.environ.get("MCP_HTTP_PORT", str(default_port))
    if not raw_port.isdecimal() or not 0 < int(raw_port) < 65536:
        raise SystemExit(f"plane-conductor MCP: MCP_HTTP_PORT={raw_port!r} is not a TCP port")
    port = int(raw_port)
    path = os.environ.get("MCP_HTTP_PATH", default_path)
    asyncio.run(serve(mcp, path=path, port=port, token=token, background=background))


__all__ = [
    "MIN_TOKEN_LENGTH",
    "REQUEST_WORKSPACE",
    "BearerAuthMiddleware",
    "TokenFileError",
    "build_app",
    "load_token",
    "run_http",
    "serve",
    "token_from_env",
]
