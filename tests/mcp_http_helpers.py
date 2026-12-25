"""Request builders shared by the streamable-HTTP MCP tests."""

from __future__ import annotations

from typing import Any


def mcp_rpc(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    """A JSON-RPC request body."""
    body: dict[str, Any] = {"jsonrpc": "2.0", "id": 1, "method": method}
    if params is not None:
        body["params"] = params
    return body


TEST_TOKEN = "t" * 43


def mcp_headers(token: str | None = TEST_TOKEN, **extra: str) -> dict[str, str]:
    """Headers of a streamable-HTTP MCP request; ``token=None`` sends no Authorization; the default is ``TEST_TOKEN``."""
    headers = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    headers.update(extra)
    return headers
