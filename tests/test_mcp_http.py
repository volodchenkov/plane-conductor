"""Tests for the streamable-HTTP transport (bearer auth, workspace header, fixtures)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import socket
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest
from mcp.server.mcpserver import MCPServer
from starlette.testclient import TestClient

from plane_conductor import mcp_http, mcp_server, mcp_tower
from plane_conductor.mcp_http import MIN_TOKEN_LENGTH, REQUEST_WORKSPACE, TokenFileError
from tests.mcp_http_helpers import TEST_TOKEN, mcp_headers
from tests.mcp_http_helpers import mcp_rpc as _rpc

PATH = "/mcp/test"


FIXTURES = Path(__file__).parent / "fixtures"


def _make_server(calls: list[str] | None = None) -> MCPServer:
    """A test server whose only tool appends to ``calls`` (the tool-was-called record)."""
    srv = MCPServer("test")
    seen = calls if calls is not None else []

    @srv.tool()
    async def whoami(delay: float = 0.0) -> str:
        """Record the call and return the request's default workspace."""
        seen.append("whoami")
        if delay:
            await asyncio.sleep(delay)
        return REQUEST_WORKSPACE.get() or "none"

    return srv


@pytest.fixture
def calls() -> list[str]:
    return []


@pytest.fixture
def client(calls: list[str]) -> Iterator[TestClient]:
    app = mcp_http.build_app(_make_server(calls), token=TEST_TOKEN, path=PATH)
    with TestClient(app, base_url="http://127.0.0.1:8771") as c:
        yield c


def _call_tool(client: TestClient, headers: dict[str, str], delay: float = 0.0) -> str:
    r = client.post(
        PATH,
        headers=headers,
        json=_rpc("tools/call", {"name": "whoami", "arguments": {"delay": delay}}),
    )
    assert r.status_code == 200, r.text
    return str(r.json()["result"]["content"][0]["text"])


# --- auth -------------------------------------------------------------------


def test_bearer_scheme_is_case_insensitive(client: TestClient) -> None:
    headers = mcp_headers(None) | {"Authorization": f"bearer {TEST_TOKEN}"}
    assert client.post(PATH, headers=headers, json=_rpc("tools/list")).status_code == 200


@pytest.mark.parametrize("port", ["abc", "0", "70000", ""])
def test_run_http_refuses_a_bad_port(port: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MCP_HTTP_PORT", port)
    with pytest.raises(SystemExit, match="MCP_HTTP_PORT"):
        mcp_http.run_http(_make_server(), default_path=PATH, default_port=1, token=TEST_TOKEN)


@pytest.mark.parametrize(
    "headers",
    [
        mcp_headers(None),
        mcp_headers("wrong-token-wrong-token-wrong-token-1234"),
        mcp_headers(TEST_TOKEN, **{"Mcp-Session-Id": "stale"})
        | {"Authorization": "Bearer old-" + TEST_TOKEN},
        mcp_headers(None) | {"Authorization": f"Basic {TEST_TOKEN}"},
        mcp_headers(None) | {"Authorization": "Bearer "},
    ],
    ids=["missing", "wrong", "stale-with-session", "basic-scheme", "empty"],
)
def test_bad_credentials_get_401_and_no_tool_runs(
    client: TestClient, calls: list[str], headers: dict[str, str]
) -> None:
    r = client.post(
        PATH, headers=headers, json=_rpc("tools/call", {"name": "whoami", "arguments": {}})
    )
    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"
    assert r.content == b""
    assert calls == []


def test_duplicate_authorization_header_is_401(client: TestClient) -> None:
    r = client.post(
        PATH,
        headers=[
            ("Authorization", f"Bearer {TEST_TOKEN}"),
            ("Authorization", f"Bearer {TEST_TOKEN}"),
            ("Accept", "application/json, text/event-stream"),
            ("Content-Type", "application/json"),
        ],
        json=_rpc("tools/list"),
    )
    assert r.status_code == 401


def test_non_ascii_authorization_is_401_not_an_exception(client: TestClient) -> None:
    r = client.post(
        PATH,
        headers=[
            (b"Authorization", "Bearer тест-токен".encode()),
            (b"Accept", b"application/json, text/event-stream"),
            (b"Content-Type", b"application/json"),
        ],
        json=_rpc("tools/list"),
    )
    assert r.status_code == 401


def test_valid_token_lists_and_calls_tools(client: TestClient, calls: list[str]) -> None:
    r = client.post(PATH, headers=mcp_headers(), json=_rpc("tools/list"))
    assert r.status_code == 200
    assert [t["name"] for t in r.json()["result"]["tools"]] == ["whoami"]
    assert _call_tool(client, mcp_headers()) == "none"
    assert calls == ["whoami"]


def test_get_with_valid_token_is_405_and_without_is_401(client: TestClient) -> None:
    assert client.get(PATH, headers=mcp_headers()).status_code == 405
    assert client.get(PATH, headers=mcp_headers(None)).status_code == 401


def test_unknown_host_and_origin_are_rejected(client: TestClient, calls: list[str]) -> None:
    ok = client.post(PATH, headers=mcp_headers(Host="127.0.0.1:8771"), json=_rpc("tools/list"))
    assert ok.status_code == 200
    bad_host = client.post(PATH, headers=mcp_headers(Host="evil.example"), json=_rpc("tools/list"))
    assert bad_host.status_code in (403, 421)
    bad_origin = client.post(
        PATH, headers=mcp_headers(Origin="https://evil.example"), json=_rpc("tools/list")
    )
    assert bad_origin.status_code == 403
    assert calls == []


def test_token_never_reaches_logs(client: TestClient, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.DEBUG):
        client.post(PATH, headers=mcp_headers("bad-" + TEST_TOKEN), json=_rpc("tools/list"))
        client.post(PATH, headers=mcp_headers(), json=_rpc("tools/list"))
    assert TEST_TOKEN not in caplog.text


# --- workspace header --------------------------------------------------------


def test_workspace_header_sets_request_default_and_resets(client: TestClient) -> None:
    assert _call_tool(client, mcp_headers(**{"X-Plane-Workspace": "coinex"})) == "coinex"
    assert _call_tool(client, mcp_headers()) == "none"
    assert REQUEST_WORKSPACE.get() is None


def test_duplicate_workspace_headers_select_nothing(client: TestClient) -> None:
    """Codex finding: a client and a proxy that disagree must not choose by header order."""
    h = [
        ("Authorization", f"Bearer {TEST_TOKEN}"),
        ("Accept", "application/json, text/event-stream"),
        ("Content-Type", "application/json"),
        ("X-Plane-Workspace", "coinex"),
        ("X-Plane-Workspace", "qsale"),
    ]
    r = client.post(
        PATH, headers=h, json=_rpc("tools/call", {"name": "whoami", "arguments": {"delay": 0.0}})
    )
    assert r.json()["result"]["content"][0]["text"] == "none"


def test_invalid_workspace_header_is_ignored(client: TestClient) -> None:
    assert _call_tool(client, mcp_headers(**{"X-Plane-Workspace": "../etc;x"})) == "none"


def test_parallel_requests_keep_their_own_workspace(client: TestClient) -> None:
    barrier = threading.Barrier(2)

    def one(slug: str) -> str:
        barrier.wait()
        return _call_tool(client, mcp_headers(**{"X-Plane-Workspace": slug}), delay=0.3)

    with ThreadPoolExecutor(2) as pool:
        got = list(pool.map(one, ["coinex", "qsale"]))
    assert got == ["coinex", "qsale"]


# --- tools/list equals the stdio-era set -------------------------------------


def _without_titles(schema: object) -> object:
    """Drop the `title` annotations the mcp library generates (2.4 stopped emitting them).

    The fixture checks tool names and arguments; a property *named* `title` is kept.
    """
    if isinstance(schema, dict):
        return {
            k: _without_titles(v)
            for k, v in schema.items()
            if not (k == "title" and isinstance(v, str))
        }
    if isinstance(schema, list):
        return [_without_titles(v) for v in schema]
    return schema


def test_without_titles_drops_annotations_and_keeps_a_title_property() -> None:
    schema = {
        "title": "create_issueArguments",
        "properties": {
            "title": {"title": "Title", "type": "string"},
            "n": {"title": "N", "type": "integer"},
        },
        "required": ["title"],
    }
    assert _without_titles(schema) == {
        "properties": {"title": {"type": "string"}, "n": {"type": "integer"}},
        "required": ["title"],
    }


@pytest.mark.parametrize(
    ("name", "server", "path"),
    [("tower", mcp_tower.mcp, "/mcp/tower"), ("conductor", mcp_server.mcp, "/mcp/conductor")],
)
def test_tools_list_matches_pre_change_fixture(name: str, server: MCPServer, path: str) -> None:
    expected = json.loads((FIXTURES / f"mcp_tools_{name}.json").read_text())
    app = mcp_http.build_app(server, token=TEST_TOKEN, path=path)
    with TestClient(app, base_url="http://127.0.0.1:8771") as c:
        r = c.post(path, headers=mcp_headers(), json=_rpc("tools/list"))
    got = sorted(
        ({"name": t["name"], "inputSchema": t["inputSchema"]} for t in r.json()["result"]["tools"]),
        key=lambda t: t["name"],
    )
    assert _without_titles(got) == expected


# --- token file ---------------------------------------------------------------


def test_load_token_reads_strips_and_registers(tmp_path: Path) -> None:
    f = tmp_path / "token"
    f.write_text(TEST_TOKEN + "\n")
    assert mcp_http.load_token(f) == TEST_TOKEN
    from plane_conductor.redaction import redact

    assert TEST_TOKEN not in redact(f"boom {TEST_TOKEN}")


@pytest.mark.parametrize("content", [None, "", "tiny-secret", "x" * (MIN_TOKEN_LENGTH - 1)])
def test_load_token_fails_closed_without_leaking(tmp_path: Path, content: str | None) -> None:
    f = tmp_path / "token"
    if content is not None:
        f.write_text(content)
    with pytest.raises(TokenFileError) as exc:
        mcp_http.load_token(f)
    if content:
        assert content not in str(exc.value)


def test_load_token_unset_path() -> None:
    with pytest.raises(TokenFileError, match="MCP_TOKEN_FILE"):
        mcp_http.load_token(None)


def test_run_http_exits_nonzero_on_bad_token_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    f = tmp_path / "token"
    f.write_text("tiny-secret")
    monkeypatch.setenv("MCP_TOKEN_FILE", str(f))
    with pytest.raises(SystemExit) as exc:
        mcp_http.run_http(_make_server(), default_path=PATH, default_port=1)
    assert "tiny-secret" not in str(exc.value)
    monkeypatch.delenv("MCP_TOKEN_FILE")
    with pytest.raises(SystemExit):
        mcp_http.run_http(_make_server(), default_path=PATH, default_port=1)


# --- real uvicorn --------------------------------------------------------------


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def test_served_over_uvicorn_with_background_task() -> None:
    port = _free_port()
    ticks: list[int] = []

    async def background() -> None:
        while True:
            ticks.append(1)
            await asyncio.sleep(0.05)

    server = asyncio.create_task(
        mcp_http.serve(
            _make_server(), path=PATH, port=port, token=TEST_TOKEN, background=background
        )
    )
    url = f"http://127.0.0.1:{port}{PATH}"
    try:
        async with httpx.AsyncClient() as client:
            deadline = time.monotonic() + 10
            while True:
                try:
                    r = await client.post(url, headers=mcp_headers(), json=_rpc("tools/list"))
                    break
                except httpx.TransportError:
                    assert time.monotonic() < deadline, "server did not start"
                    await asyncio.sleep(0.05)
            assert r.status_code == 200
            no_token = await client.post(url, headers=mcp_headers(None), json=_rpc("tools/list"))
            assert no_token.status_code == 401
            call = await client.post(
                url,
                headers=mcp_headers(**{"X-Plane-Workspace": "coinex"}),
                json=_rpc("tools/call", {"name": "whoami", "arguments": {}}),
            )
            assert call.json()["result"]["content"][0]["text"] == "coinex"
        assert ticks, "background task did not run beside the server"
    finally:
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server
