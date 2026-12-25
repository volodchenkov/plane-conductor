"""plane-tower in its long-lived HTTP process: registry refresh and calls through the HTTP stack."""

from __future__ import annotations

import asyncio
import contextlib
import json
from typing import Any

import pytest
from starlette.testclient import TestClient

from plane_conductor import mcp_http, mcp_tower
from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.mcp_tower import TowerRegistry, WorkspaceContext
from tests.mcp_http_helpers import TEST_TOKEN, mcp_headers, mcp_rpc


def _ctx(config: WorkspaceConfig, slug: str | None = None, name: str = "Test") -> WorkspaceContext:
    cfg = config.model_copy(update={"workspace_slug": slug}) if slug else config
    return WorkspaceContext(config=cfg, project_identifier="TEST", project_name=name)


def _reg_with(
    *contexts: WorkspaceContext, configured: list[WorkspaceContext] | None = None
) -> TowerRegistry:
    """Registry holding ``contexts``; ``configured`` (default: the same) are the workspaces in conductor.d."""
    reg = TowerRegistry()
    for c in contexts:
        reg.by_slug[c.config.workspace_slug] = c
        reg.by_project_id[str(c.config.project_id)] = c
    reg.configured = {c.config.workspace_slug: c.config for c in (configured or list(contexts))}
    return reg


def test_merge_registries_swaps_in_the_new_one(workspace_config: WorkspaceConfig) -> None:
    old, fresh = _ctx(workspace_config), _ctx(workspace_config, name="New")
    merged = mcp_tower.merge_registries(_reg_with(old), _reg_with(fresh))
    assert merged is not None and merged.by_slug["testws"] is fresh


def test_merge_registries_keeps_a_workspace_that_failed_to_hydrate(
    workspace_config: WorkspaceConfig,
) -> None:
    main, other = _ctx(workspace_config), _ctx(workspace_config, "other")
    new = _reg_with(main, configured=[main, other])  # "other" is configured, not hydrated
    merged = mcp_tower.merge_registries(_reg_with(main, other), new)
    assert merged is not None and merged.by_slug["other"] is other


def test_merge_registries_drops_a_removed_workspace(workspace_config: WorkspaceConfig) -> None:
    main, other = _ctx(workspace_config), _ctx(workspace_config, "other")
    merged = mcp_tower.merge_registries(_reg_with(main, other), _reg_with(main))
    assert merged is not None and "other" not in merged.by_slug


def test_merge_registries_forgets_a_removed_workspace_even_when_the_rest_failed_to_hydrate(
    workspace_config: WorkspaceConfig,
) -> None:
    """Codex finding: a removed workspace stayed reachable while the remaining ones were down."""
    main, other = _ctx(workspace_config), _ctx(workspace_config, "other")
    new = _reg_with(
        configured=[main]
    )  # only "testws" is still configured, and it failed to hydrate
    merged = mcp_tower.merge_registries(_reg_with(main, other), new)
    assert merged is not None
    assert list(merged.by_slug) == ["testws"] and merged.by_slug["testws"] is main


def test_merge_registries_does_not_reuse_a_context_whose_config_changed(
    workspace_config: WorkspaceConfig,
) -> None:
    """Codex finding: a failed refresh kept writing with the previous project / key."""
    old = _ctx(workspace_config)
    changed = workspace_config.model_copy(update={"plane_api_key": "another-key-after-rotation"})
    other = _ctx(workspace_config, "other")
    new = _reg_with(other, configured=[_ctx(changed), other])
    merged = mcp_tower.merge_registries(_reg_with(old, other), new)
    assert merged is not None
    assert "testws" not in merged.by_slug and "other" in merged.by_slug


def test_merge_registries_swaps_in_an_empty_registry_when_every_context_is_stale(
    workspace_config: WorkspaceConfig,
) -> None:
    """Codex finding: re-keyed workspaces that fail to hydrate must not keep the old keys alive."""
    old = _ctx(workspace_config)
    changed = workspace_config.model_copy(update={"plane_api_key": "another-key-after-rotation"})
    merged = mcp_tower.merge_registries(_reg_with(old), _reg_with(configured=[_ctx(changed)]))
    assert merged is not None and merged.by_slug == {}


@pytest.mark.parametrize("raw", ["0", "-5", "abc", "9", "", "inf", "nan"])
def test_refresh_interval_below_the_floor_stops_the_start(
    raw: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MCP_REGISTRY_REFRESH_SECONDS", raw)
    with pytest.raises(SystemExit, match="MCP_REGISTRY_REFRESH_SECONDS"):
        mcp_tower._refresh_interval()


def test_refresh_interval_default_and_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MCP_REGISTRY_REFRESH_SECONDS", raising=False)
    assert mcp_tower._refresh_interval() == 300
    monkeypatch.setenv("MCP_REGISTRY_REFRESH_SECONDS", "10")
    assert mcp_tower._refresh_interval() == 10


async def test_non_strict_build_returns_the_configured_workspaces_when_all_fail(
    workspace_config: WorkspaceConfig, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    async def failing(_ws: Any) -> WorkspaceContext:
        raise RuntimeError("plane down")

    monkeypatch.setattr(mcp_tower, "_hydrate_workspace", failing)
    monkeypatch.setattr(
        mcp_tower, "load_workspaces", lambda _d: {workspace_config.workspace_slug: workspace_config}
    )
    reg = await mcp_tower.build_registry(tmp_path, strict=False)
    assert reg.by_slug == {} and list(reg.configured) == ["testws"]
    with pytest.raises(mcp_tower.TowerError, match="every workspace failed"):
        await mcp_tower.build_registry(tmp_path)


async def test_refresh_loop_swaps_registry_and_survives_a_failure(
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(mcp_tower, "_REGISTRY", _reg_with(_ctx(workspace_config)))
    fresh = _ctx(workspace_config, name="New")
    calls = {"n": 0}
    swapped = asyncio.Event()

    async def fake_build(_dir: Any, *, strict: bool = True) -> TowerRegistry:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("plane down, api_key=secretsecretsecret")
        swapped.set()
        return _reg_with(fresh)

    monkeypatch.setattr(mcp_tower, "build_registry", fake_build)
    task = asyncio.create_task(mcp_tower._refresh_registry_forever(0.01))
    await asyncio.wait_for(swapped.wait(), 2)
    await asyncio.sleep(0.02)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    assert calls["n"] >= 2
    assert mcp_tower._REGISTRY is not None and mcp_tower._REGISTRY.by_slug["testws"] is fresh
    assert "secretsecretsecret" not in caplog.text


def _post(client: TestClient, args: dict[str, Any], headers: dict[str, str] | None = None) -> str:
    resp = client.post(
        "/mcp/tower",
        headers=mcp_headers(TEST_TOKEN, **(headers or {})),
        json=mcp_rpc("tools/call", {"name": "list_sub_issues", "arguments": args}),
    )
    return json.dumps(resp.json())


def test_tower_over_http_requires_workspace_and_lists_known_slugs(
    workspace_config: WorkspaceConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Process env / cwd say nothing: no argument and no header → an error with the slugs."""
    monkeypatch.setattr(mcp_tower, "_REGISTRY", _reg_with(_ctx(workspace_config)))
    monkeypatch.setenv("WORKSPACE_SLUG", "testws")
    app = mcp_http.build_app(mcp_tower.mcp, token=TEST_TOKEN, path="/mcp/tower")
    with TestClient(app, base_url="http://127.0.0.1:8771") as c:
        text = _post(c, {"root_uuid": "r"})
        assert "workspace is required" in text and "testws" in text
        text = _post(c, {"root_uuid": "r"}, {"X-Plane-Workspace": "nope"})
        assert "not registered" in text and "testws" in text


def test_tower_main_checks_the_token_before_touching_the_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail closed first: with no valid token file nothing may reach Plane."""

    async def must_not_run() -> None:
        raise AssertionError("the registry was built before the token was checked")

    monkeypatch.setattr(mcp_tower, "_build_initial_registry", must_not_run)
    monkeypatch.delenv("MCP_TOKEN_FILE", raising=False)
    with pytest.raises(SystemExit, match="MCP_TOKEN_FILE"):
        mcp_tower.main()
