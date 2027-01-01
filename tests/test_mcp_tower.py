"""Tests for plane-tower — virtual MCP layer.

These exercise the workspace registry, label cache, and the protocol
invariants that the agent-side prompts used to enforce by discipline:
one-sub-per-role, label-non-empty after create, phase ordering, etc.

We mock Plane REST via respx so each test can pretend a workspace is
already hydrated and inspect the tower's calls.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest
import respx

from plane_conductor import mcp_tower
from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.mcp_http import REQUEST_WORKSPACE
from plane_conductor.mcp_tower import (
    PIPELINE_ROLES,
    DuplicateSubIssueError,
    LabelNotFoundError,
    MentionInBodyError,
    PipelineRole,
    RoleNotFoundError,
    TowerError,
    TowerRegistry,
    UnlabelledSubIssueError,
    WorkspaceContext,
    WorkspaceNotResolvedError,
    _assert_no_mentions,
    _role_mention,
    create_root_issue,
    create_sub_issue,
    escalate_upstream_gap,
    finalize_done,
    find_artifact_by_label,
    list_comments,
    mark_phase_complete,
    mark_spec_approved,
    pickup_issue,
    post_changes,
    post_comment,
    post_review,
    request_handoff,
    retrieve_work_item_by_identifier,
    set_pipeline_route,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

ROOT_UUID = "11111111-1111-1111-1111-111111111111"
SPEC_SUB_UUID = "22222222-2222-2222-2222-222222222222"
BACKEND_SUB_UUID = "33333333-3333-3333-3333-333333333333"
LABEL_SPEC = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
LABEL_BACKEND = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
LABEL_API_TESTING = "cccccccc-cccc-cccc-cccc-cccccccccccc"
SARK_MEMBER = "44444444-4444-4444-4444-444444444444"
INITIATOR = "00000000-0000-0000-0000-000000000099"


@pytest.fixture(autouse=True)
def _isolate_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("WORKSPACE_SLUG", raising=False)
    monkeypatch.delenv("AGENT_NICKNAME", raising=False)


@pytest.fixture
def ctx(workspace_config: WorkspaceConfig) -> WorkspaceContext:
    """Pre-hydrated WorkspaceContext — bypasses bootstrap fetch."""
    c = WorkspaceContext(
        config=workspace_config,
        project_identifier="TEST",
        project_name="Test Project",
    )
    c.label_by_name = {
        "artifact:spec": LABEL_SPEC,
        "artifact:backend": LABEL_BACKEND,
        "artifact:api-testing": LABEL_API_TESTING,
    }
    c.state_by_group = {"backlog": "state-bl", "cancelled": "state-can"}
    c.state_by_name = {"Backlog": "state-bl", "Cancelled": "state-can"}
    c.member_by_email = {"sark@example.io": SARK_MEMBER}
    c.member_by_nickname = {"sark": SARK_MEMBER}
    return c


@pytest.fixture
def registry(ctx: WorkspaceContext, monkeypatch: pytest.MonkeyPatch) -> TowerRegistry:
    reg = TowerRegistry()
    reg.by_slug[ctx.config.workspace_slug] = ctx
    reg.by_project_id[str(ctx.config.project_id)] = ctx
    monkeypatch.setattr(mcp_tower, "_REGISTRY", reg)
    return reg


@pytest.fixture
def project_id(ctx: WorkspaceContext) -> str:
    return str(ctx.config.project_id)


# ---------------------------------------------------------------------------
# Registry / routing
# ---------------------------------------------------------------------------


def test_resolve_explicit_workspace(registry: TowerRegistry, ctx: WorkspaceContext) -> None:
    assert registry.resolve(workspace=ctx.config.workspace_slug) is ctx


def test_resolve_unknown_workspace_raises(registry: TowerRegistry) -> None:
    with pytest.raises(WorkspaceNotResolvedError, match="not registered"):
        registry.resolve(workspace="nonexistent")


def test_resolve_ignores_process_env_and_cwd(
    registry: TowerRegistry,
    ctx: WorkspaceContext,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    """A shared HTTP process has no session: env, cwd and identifiers never pick a workspace."""
    monkeypatch.setenv("WORKSPACE_SLUG", ctx.config.workspace_slug)
    monkeypatch.chdir(ctx.config.agent_working_dir or tmp_path)
    with pytest.raises(
        WorkspaceNotResolvedError, match=r"workspace is required.*known: \['testws'\]"
    ):
        registry.resolve()


def test_resolve_uses_request_header_and_argument_wins(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    other = WorkspaceContext(
        config=ctx.config.model_copy(update={"workspace_slug": "other"}),
        project_identifier="OTH",
        project_name="Other",
    )
    registry.by_slug["other"] = other
    token = REQUEST_WORKSPACE.set("other")
    try:
        assert registry.resolve() is other
        assert registry.resolve(workspace=ctx.config.workspace_slug) is ctx
        REQUEST_WORKSPACE.set("nonexistent")
        with pytest.raises(WorkspaceNotResolvedError, match="not registered"):
            registry.resolve()
    finally:
        REQUEST_WORKSPACE.reset(token)


def test_resolve_no_signal_raises(registry: TowerRegistry) -> None:
    with pytest.raises(WorkspaceNotResolvedError, match="workspace is required"):
        registry.resolve()


def test_label_uuid_resolves_known_artifact(ctx: WorkspaceContext) -> None:
    assert ctx.artifact_label_uuid("spec") == LABEL_SPEC


def test_pipeline_roles_registry() -> None:
    """Role key → artifact label, title / CHANGES heading, coder flag — the contract with the plugin."""
    assert {
        "requirements": PipelineRole("artifact:requirements", "Requirements"),
        "spec": PipelineRole("artifact:spec", "SPEC"),
        "design": PipelineRole("artifact:design", "Design"),
        "backend": PipelineRole("artifact:backend", "Backend", coder=True),
        "frontend": PipelineRole("artifact:frontend", "Frontend", coder=True),
        "android": PipelineRole("artifact:android", "Android", coder=True),
        "ios": PipelineRole("artifact:ios", "iOS", coder=True),
        "1c": PipelineRole("artifact:1c", "1C", coder=True),
        "infra": PipelineRole("artifact:infra", "Infra", coder=True),
        "api-tests": PipelineRole("artifact:api-testing", "API Tests"),
        "ux-tests": PipelineRole("artifact:ux-testing", "UX Tests"),
        "mobile-tests": PipelineRole("artifact:mobile-testing", "Mobile Tests"),
    } == PIPELINE_ROLES


def test_label_uuid_unknown_role_raises(ctx: WorkspaceContext) -> None:
    with pytest.raises(LabelNotFoundError, match="unknown role"):
        ctx.artifact_label_uuid("nonsense")


def test_label_uuid_label_not_in_workspace_raises(ctx: WorkspaceContext) -> None:
    ctx.label_by_name = {}  # workspace has no labels yet
    with pytest.raises(LabelNotFoundError, match="not in cache"):
        ctx.artifact_label_uuid("spec")


def test_member_uuid_by_nickname(ctx: WorkspaceContext) -> None:
    assert ctx.member_uuid("sark") == SARK_MEMBER


def test_member_uuid_unknown_raises(ctx: WorkspaceContext) -> None:
    with pytest.raises(TowerError, match="no member matches"):
        ctx.member_uuid("ghost")


# ---------------------------------------------------------------------------
# pickup_issue
# ---------------------------------------------------------------------------


@respx.mock
async def test_pickup_issue_by_uuid(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    url = (
        f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/"
        f"projects/{project_id}/issues/{ROOT_UUID}/"
    )
    respx.get(url).mock(
        return_value=httpx.Response(
            200,
            json={
                "id": ROOT_UUID,
                "name": "Add user dashboard",
                "sequence_id": 42,
                "labels": [],
                "parent": None,
            },
        )
    )
    _mock_labels(ctx, project_id, [])
    _mock_issue_list(ctx, project_id, [])
    result = await pickup_issue(
        issue_uuid=ROOT_UUID,
        workspace=ctx.config.workspace_slug,
    )
    assert result["id"] == ROOT_UUID
    assert result["sequence_id"] == 42
    assert result["workspace_slug"] == ctx.config.workspace_slug
    assert result["project_identifier"] == "TEST"
    assert result["root_uuid"] == ROOT_UUID
    assert result["route"] is None
    assert result["route_conflict"] == []


# ---------------------------------------------------------------------------
# pipeline route: pickup_issue.route / set_pipeline_route
# ---------------------------------------------------------------------------

LABEL_BUG = "dddddddd-dddd-dddd-dddd-dddddddddddd"
LABEL_DOC = "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"
LABEL_OTHER = "ffffffff-ffff-ffff-ffff-ffffffffffff"
PROJECT_LABELS = [
    {"id": LABEL_SPEC, "name": "artifact:spec"},
    {"id": LABEL_BACKEND, "name": "artifact:backend"},
    {"id": LABEL_BUG, "name": "pipeline:bug"},
    {"id": LABEL_DOC, "name": "pipeline:doc-only"},
    {"id": LABEL_OTHER, "name": "frontend"},
]


def _labels_url(ctx: WorkspaceContext, project_id: str) -> str:
    return (
        f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/"
        f"projects/{project_id}/labels/"
    )


def _issue_url(ctx: WorkspaceContext, project_id: str, uuid: str) -> str:
    return (
        f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/"
        f"projects/{project_id}/issues/{uuid}/"
    )


def _mock_labels(ctx: WorkspaceContext, project_id: str, labels: list[dict[str, Any]]) -> None:
    respx.get(_labels_url(ctx, project_id)).mock(return_value=httpx.Response(200, json=labels))


def _mock_issue_list(ctx: WorkspaceContext, project_id: str, items: list[dict[str, Any]]) -> None:
    respx.get(_list_issues_url(ctx, project_id)).mock(
        return_value=httpx.Response(200, json={"results": items})
    )


def _mock_issue(
    ctx: WorkspaceContext, project_id: str, uuid: str, labels: list[str], parent: str | None = None
) -> None:
    respx.get(_issue_url(ctx, project_id, uuid)).mock(
        return_value=httpx.Response(
            200, json={"id": uuid, "name": "x", "labels": labels, "parent": parent}
        )
    )


@respx.mock
async def test_pickup_issue_on_sub_issue_reads_route_of_root(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Agents are spawned on sub-issues; the route lives on the root."""
    _mock_issue(ctx, project_id, SPEC_SUB_UUID, [LABEL_SPEC], parent=ROOT_UUID)
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_OTHER, LABEL_BUG])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    _mock_issue_list(ctx, project_id, [])
    result = await pickup_issue(issue_uuid=SPEC_SUB_UUID, workspace="testws")
    assert result["id"] == SPEC_SUB_UUID
    assert result["root_uuid"] == ROOT_UUID
    assert result["route"] == "bug"
    assert result["route_conflict"] == []


@respx.mock
async def test_pickup_issue_returns_sub_issues_of_root(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Spawned on the SPEC, a coder sees every sub-issue of the root with its role key."""
    stranger = "99999999-9999-9999-9999-999999999999"
    unlabelled = "88888888-8888-8888-8888-888888888888"
    _mock_issue(ctx, project_id, SPEC_SUB_UUID, [LABEL_SPEC], parent=ROOT_UUID)
    _mock_issue(ctx, project_id, ROOT_UUID, [])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    _mock_issue_list(
        ctx,
        project_id,
        [
            {"id": ROOT_UUID, "name": "Root", "sequence_id": 1, "parent": None, "labels": []},
            {"id": unlabelled, "name": "By hand", "sequence_id": 9, "parent": ROOT_UUID},
            {
                "id": BACKEND_SUB_UUID,
                "name": "Backend: Root",
                "sequence_id": 3,
                "parent": ROOT_UUID,
                "labels": [LABEL_BACKEND],
                "updated_at": "2026-12-30T10:00:00Z",
            },
            {
                "id": SPEC_SUB_UUID,
                "name": "SPEC: Root",
                "sequence_id": 2,
                "parent": ROOT_UUID,
                "labels": [LABEL_SPEC],
                "updated_at": "2026-12-29T10:00:00Z",
            },
            {"id": stranger, "name": "Other root's", "sequence_id": 4, "parent": stranger},
        ],
    )
    result = await pickup_issue(issue_uuid=SPEC_SUB_UUID, workspace="testws")
    assert result["sub_issues"] == [
        {
            "role": "spec",
            "id": SPEC_SUB_UUID,
            "name": "SPEC: Root",
            "updated_at": "2026-12-29T10:00:00Z",
        },
        {
            "role": "backend",
            "id": BACKEND_SUB_UUID,
            "name": "Backend: Root",
            "updated_at": "2026-12-30T10:00:00Z",
        },
        {"role": None, "id": unlabelled, "name": "By hand", "updated_at": None},
    ]


@respx.mock
async def test_pickup_issue_lists_a_child_with_two_roles_under_both(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, ROOT_UUID, [])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    child = {"id": SPEC_SUB_UUID, "parent": ROOT_UUID, "labels": [LABEL_SPEC, LABEL_BACKEND]}
    _mock_issue_list(ctx, project_id, [child])
    result = await pickup_issue(issue_uuid=ROOT_UUID, workspace="testws")
    assert [(s["role"], s["id"]) for s in result["sub_issues"]] == [
        ("spec", SPEC_SUB_UUID),
        ("backend", SPEC_SUB_UUID),
    ]


@respx.mock
async def test_pickup_issue_shows_duplicates_and_uses_fresh_labels(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Two children of one role are both listed; a label made after the tower booted counts."""
    fresh = "77777777-7777-7777-7777-777777777777"
    assert fresh not in ctx.label_by_name.values()
    _mock_issue(ctx, project_id, ROOT_UUID, [])
    _mock_labels(ctx, project_id, [{"id": fresh, "name": "artifact:ios"}])
    _mock_issue_list(
        ctx,
        project_id,
        [
            {"id": SPEC_SUB_UUID, "sequence_id": 2, "parent": ROOT_UUID, "labels": [fresh]},
            {"id": BACKEND_SUB_UUID, "sequence_id": 3, "parent": ROOT_UUID, "labels": [fresh]},
        ],
    )
    result = await pickup_issue(issue_uuid=ROOT_UUID, workspace="testws")
    assert [(s["role"], s["id"]) for s in result["sub_issues"]] == [
        ("ios", SPEC_SUB_UUID),
        ("ios", BACKEND_SUB_UUID),
    ]


@respx.mock
async def test_pickup_issue_without_sub_issues(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, ROOT_UUID, [])
    _mock_labels(ctx, project_id, [])
    _mock_issue_list(ctx, project_id, [])
    assert (await pickup_issue(issue_uuid=ROOT_UUID, workspace="testws"))["sub_issues"] == []


@respx.mock
async def test_pickup_issue_follows_parents_to_the_top(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """A grandchild made by hand in Plane still resolves to the top root's route."""
    _mock_issue(ctx, project_id, BACKEND_SUB_UUID, [], parent=SPEC_SUB_UUID)
    _mock_issue(ctx, project_id, SPEC_SUB_UUID, [LABEL_SPEC], parent=ROOT_UUID)
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_BUG])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    _mock_issue_list(ctx, project_id, [])
    result = await pickup_issue(issue_uuid=BACKEND_SUB_UUID, workspace="testws")
    assert result["root_uuid"] == ROOT_UUID
    assert result["route"] == "bug"


@respx.mock
async def test_pickup_issue_parent_cycle_raises(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, SPEC_SUB_UUID, [], parent=ROOT_UUID)
    _mock_issue(ctx, project_id, ROOT_UUID, [], parent=SPEC_SUB_UUID)
    with pytest.raises(TowerError, match="parent cycle"):
        await pickup_issue(issue_uuid=SPEC_SUB_UUID, workspace="testws")


@respx.mock
async def test_pickup_issue_route_reads_labels_fresh_not_from_cache(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """A route label created after the tower booted (absent from ctx cache) still counts."""
    assert "pipeline:doc-only" not in ctx.label_by_name
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_DOC])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    _mock_issue_list(ctx, project_id, [])
    assert (await pickup_issue(issue_uuid=ROOT_UUID, workspace="testws"))["route"] == "doc-only"


@respx.mock
async def test_pickup_issue_route_follows_label_pages(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """The route label on a second page of /labels/ is found."""
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_BUG])
    url = _labels_url(ctx, project_id)
    respx.get(url, params={"cursor": "100:1:0"}).mock(
        return_value=httpx.Response(
            200, json={"results": [{"id": LABEL_BUG, "name": "pipeline:bug"}], "next_cursor": "x"}
        )
    )
    respx.get(url, params={"cursor": "x"}).mock(
        return_value=httpx.Response(200, json={"results": [], "next_cursor": "y"})
    )
    respx.get(url).mock(
        return_value=httpx.Response(
            200,
            json={"results": [{"id": LABEL_OTHER, "name": "frontend"}], "next_cursor": "100:1:0"},
        )
    )
    _mock_issue_list(ctx, project_id, [])
    assert (await pickup_issue(issue_uuid=ROOT_UUID, workspace="testws"))["route"] == "bug"


@respx.mock
async def test_pickup_issue_two_routes_is_a_conflict(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_BUG, LABEL_DOC])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    _mock_issue_list(ctx, project_id, [])
    result = await pickup_issue(issue_uuid=ROOT_UUID, workspace="testws")
    assert result["route"] is None
    assert result["route_conflict"] == ["bug", "doc-only"]


@respx.mock
async def test_retrieve_work_item_by_identifier_returns_route(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Same shape as pickup_issue, route and sub-issues included."""
    respx.get(
        f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/"
        f"projects/{project_id}/issues/"
    ).mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {"id": ROOT_UUID, "sequence_id": 42, "labels": [LABEL_DOC]},
                    {"id": SPEC_SUB_UUID, "parent": ROOT_UUID, "labels": [LABEL_SPEC]},
                ],
                "next_cursor": None,
            },
        )
    )
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    result = await retrieve_work_item_by_identifier(
        identifier="TEST-42", workspace=ctx.config.workspace_slug
    )
    assert result["route"] == "doc-only"
    assert result["root_uuid"] == ROOT_UUID
    assert [(s["role"], s["id"]) for s in result["sub_issues"]] == [("spec", SPEC_SUB_UUID)]


@respx.mock
async def test_set_pipeline_route_adds_route_and_keeps_other_labels(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_OTHER])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    patch = respx.patch(_issue_url(ctx, project_id, ROOT_UUID)).mock(
        return_value=httpx.Response(200, json={"id": ROOT_UUID, "labels": [LABEL_OTHER, LABEL_BUG]})
    )
    result = await set_pipeline_route(root_uuid=ROOT_UUID, route="bug", workspace="testws")
    assert result == {
        "root_uuid": ROOT_UUID,
        "route": "bug",
        "changed": True,
        "labels": [LABEL_OTHER, LABEL_BUG],
    }
    assert json.loads(patch.calls.last.request.content) == {"labels": [LABEL_OTHER, LABEL_BUG]}


@respx.mock
async def test_set_pipeline_route_replaces_another_route(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """One route per root: setting one drops the other `pipeline:*` labels."""
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_DOC, LABEL_OTHER])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    patch = respx.patch(_issue_url(ctx, project_id, ROOT_UUID)).mock(
        return_value=httpx.Response(200, json={"id": ROOT_UUID, "labels": [LABEL_OTHER, LABEL_BUG]})
    )
    await set_pipeline_route(root_uuid=ROOT_UUID, route="bug", workspace="testws")
    assert json.loads(patch.calls.last.request.content) == {"labels": [LABEL_OTHER, LABEL_BUG]}


@respx.mock
async def test_set_pipeline_route_none_clears_every_route(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_BUG, LABEL_DOC, LABEL_OTHER])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    patch = respx.patch(_issue_url(ctx, project_id, ROOT_UUID)).mock(
        return_value=httpx.Response(200, json={"id": ROOT_UUID, "labels": [LABEL_OTHER]})
    )
    result = await set_pipeline_route(root_uuid=ROOT_UUID, route=None, workspace="testws")
    assert result["changed"] is True
    assert json.loads(patch.calls.last.request.content) == {"labels": [LABEL_OTHER]}


@respx.mock
async def test_set_pipeline_route_is_idempotent(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Already as asked → no write; a retry after an ambiguous write is safe."""
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_BUG, LABEL_OTHER])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    patch = respx.patch(_issue_url(ctx, project_id, ROOT_UUID))
    result = await set_pipeline_route(root_uuid=ROOT_UUID, route="bug", workspace="testws")
    assert result["changed"] is False
    assert patch.call_count == 0


@respx.mock
async def test_set_pipeline_route_refuses_sub_issue(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, SPEC_SUB_UUID, [LABEL_SPEC], parent=ROOT_UUID)
    with pytest.raises(TowerError, match="goes on the root"):
        await set_pipeline_route(root_uuid=SPEC_SUB_UUID, route="bug", workspace="testws")


async def test_set_pipeline_route_malformed_uuid_raises(registry: TowerRegistry) -> None:
    with pytest.raises(TowerError, match="not a valid UUID"):
        await set_pipeline_route(root_uuid="TEST-42", route="bug", workspace="testws")


@respx.mock
async def test_set_pipeline_route_label_missing_in_project_raises(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, ROOT_UUID, [])
    _mock_labels(ctx, project_id, [{"id": LABEL_DOC, "name": "pipeline:doc-only"}])
    with pytest.raises(LabelNotFoundError, match="plane-conductor setup"):
        await set_pipeline_route(root_uuid=ROOT_UUID, route="bug", workspace="testws")


@respx.mock
async def test_set_pipeline_route_response_without_route_raises(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    _mock_issue(ctx, project_id, ROOT_UUID, [LABEL_OTHER])
    _mock_labels(ctx, project_id, PROJECT_LABELS)
    respx.patch(_issue_url(ctx, project_id, ROOT_UUID)).mock(
        return_value=httpx.Response(200, json={"id": ROOT_UUID, "labels": [LABEL_OTHER]})
    )
    with pytest.raises(TowerError, match="call set_pipeline_route again"):
        await set_pipeline_route(root_uuid=ROOT_UUID, route="bug", workspace="testws")


@respx.mock
async def test_set_pipeline_route_plane_error_surfaces(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """A root deleted or access revoked → Plane's error reaches the agent, nothing is written."""
    respx.get(_issue_url(ctx, project_id, ROOT_UUID)).mock(
        return_value=httpx.Response(404, json={"error": "not found"})
    )
    patch = respx.patch(_issue_url(ctx, project_id, ROOT_UUID))
    with pytest.raises(Exception, match="404"):
        await set_pipeline_route(root_uuid=ROOT_UUID, route="bug", workspace="testws")
    assert patch.call_count == 0


# ---------------------------------------------------------------------------
# retrieve_work_item_by_identifier
# ---------------------------------------------------------------------------


@respx.mock
async def test_retrieve_work_item_by_identifier_happy_path(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """The canonical use case: operator types 'TEST-42' with the workspace,
    tower returns the full record."""
    list_url = (
        f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/"
        f"projects/{project_id}/issues/"
    )
    respx.get(list_url).mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {"id": "uuid-41", "sequence_id": 41, "name": "Older"},
                    {
                        "id": ROOT_UUID,
                        "sequence_id": 42,
                        "name": "Add user dashboard",
                        "parent": None,
                        "labels": [],
                        "state": "state-uuid",
                    },
                ],
                "next_cursor": None,
            },
        )
    )
    _mock_labels(ctx, project_id, [])
    result = await retrieve_work_item_by_identifier(
        identifier="TEST-42", workspace=ctx.config.workspace_slug
    )
    assert result["id"] == ROOT_UUID
    assert result["sequence_id"] == 42
    assert result["identifier"] == "TEST-42"
    assert result["workspace_slug"] == ctx.config.workspace_slug
    assert result["project_identifier"] == "TEST"


async def test_retrieve_work_item_by_identifier_rejects_another_projects_prefix(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    """Codex finding: OTHER-42 with the workspace of TEST used to return TEST-42."""
    with pytest.raises(TowerError, match="does not belong to workspace"):
        await retrieve_work_item_by_identifier(
            identifier="OTHER-42", workspace=ctx.config.workspace_slug
        )


@respx.mock
async def test_retrieve_work_item_by_identifier_case_insensitive(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Operators paste identifiers from many sources — accept lowercase too."""
    list_url = (
        f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/"
        f"projects/{project_id}/issues/"
    )
    respx.get(list_url).mock(
        return_value=httpx.Response(
            200,
            json={"results": [{"id": ROOT_UUID, "sequence_id": 42}], "next_cursor": None},
        )
    )
    _mock_labels(ctx, project_id, [])
    result = await retrieve_work_item_by_identifier(identifier="test-42", workspace="testws")
    assert result["sequence_id"] == 42


async def test_retrieve_work_item_by_identifier_malformed_raises(
    registry: TowerRegistry,
) -> None:
    """Identifier shape is part of the contract — reject early with a clear message."""
    with pytest.raises(TowerError, match="must match"):
        await retrieve_work_item_by_identifier(identifier="not-an-identifier")
    with pytest.raises(TowerError, match="must match"):
        await retrieve_work_item_by_identifier(identifier="42")
    with pytest.raises(TowerError, match="must match"):
        await retrieve_work_item_by_identifier(identifier="TEST-")


@respx.mock
async def test_retrieve_work_item_by_identifier_not_found_raises(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """When the prefix resolves but the sequence_id isn't in the project,
    callers get a ValueError naming the identifier they asked for."""
    list_url = (
        f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/"
        f"projects/{project_id}/issues/"
    )
    respx.get(list_url).mock(
        return_value=httpx.Response(
            200,
            json={"results": [{"id": "uuid-1", "sequence_id": 1}], "next_cursor": None},
        )
    )
    with pytest.raises(TowerError, match="TEST-999 not found"):
        await retrieve_work_item_by_identifier(identifier="TEST-999", workspace="testws")


# ---------------------------------------------------------------------------
# find_artifact_by_label
# ---------------------------------------------------------------------------


def _list_issues_url(ctx: WorkspaceContext, project_id: str) -> str:
    return (
        f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/"
        f"projects/{project_id}/issues/"
    )


@respx.mock
async def test_find_artifact_returns_none_when_no_match(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    respx.get(_list_issues_url(ctx, project_id)).mock(
        return_value=httpx.Response(200, json={"results": []})
    )
    result = await find_artifact_by_label(
        role="spec",
        root_uuid=ROOT_UUID,
        workspace=ctx.config.workspace_slug,
    )
    assert result == {"found": 0, "sub_issue": None}


@respx.mock
async def test_find_artifact_returns_one_match(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    respx.get(_list_issues_url(ctx, project_id)).mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {
                        "id": SPEC_SUB_UUID,
                        "parent": ROOT_UUID,
                        "labels": [LABEL_SPEC],
                        "name": "SPEC: …",
                        "sequence_id": 38,
                    },
                    # decoy: same parent, different label
                    {
                        "id": BACKEND_SUB_UUID,
                        "parent": ROOT_UUID,
                        "labels": [LABEL_BACKEND],
                        "name": "Backend: …",
                        "sequence_id": 39,
                    },
                    # decoy: same label, different parent
                    {
                        "id": "ffffffff-ffff-ffff-ffff-ffffffffffff",
                        "parent": "another-root",
                        "labels": [LABEL_SPEC],
                        "name": "other SPEC",
                        "sequence_id": 99,
                    },
                ]
            },
        )
    )
    result = await find_artifact_by_label(
        role="spec",
        root_uuid=ROOT_UUID,
        workspace=ctx.config.workspace_slug,
    )
    assert result["found"] == 1
    assert result["sub_issue"]["id"] == SPEC_SUB_UUID


@respx.mock
async def test_find_artifact_raises_on_duplicate(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """The Sark COIN-37/38/48 incident: two SPEC subs with the same parent."""
    respx.get(_list_issues_url(ctx, project_id)).mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {
                        "id": SPEC_SUB_UUID,
                        "parent": ROOT_UUID,
                        "labels": [LABEL_SPEC],
                        "name": "SPEC v1",
                        "sequence_id": 38,
                    },
                    {
                        "id": "55555555-5555-5555-5555-555555555555",
                        "parent": ROOT_UUID,
                        "labels": [LABEL_SPEC],
                        "name": "SPEC v2 (dupe)",
                        "sequence_id": 48,
                    },
                ]
            },
        )
    )
    with pytest.raises(DuplicateSubIssueError, match="2 sub-issues"):
        await find_artifact_by_label(
            role="spec",
            root_uuid=ROOT_UUID,
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_find_artifact_handles_pagination_duplicates(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """If a project has > one page of issues, both pages must be scanned for
    duplicate-detection. Regression for the silent-no-op risk of paginated
    responses against a real Plane project."""
    list_url = _list_issues_url(ctx, project_id)

    def _route(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("cursor")
        if cursor is None:
            return httpx.Response(
                200,
                json={
                    "next_cursor": "page2",
                    "results": [
                        {
                            "id": SPEC_SUB_UUID,
                            "parent": ROOT_UUID,
                            "labels": [LABEL_SPEC],
                            "name": "SPEC v1",
                            "sequence_id": 38,
                        },
                    ],
                },
            )
        if cursor == "page2":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "55555555-5555-5555-5555-555555555555",
                            "parent": ROOT_UUID,
                            "labels": [LABEL_SPEC],
                            "name": "SPEC v2 (dupe on page 2)",
                            "sequence_id": 48,
                        },
                    ],
                },
            )
        return httpx.Response(404)

    respx.get(list_url).mock(side_effect=_route)
    with pytest.raises(DuplicateSubIssueError, match="2 sub-issues"):
        await find_artifact_by_label(
            role="spec",
            root_uuid=ROOT_UUID,
            workspace=ctx.config.workspace_slug,
        )


# ---------------------------------------------------------------------------
# create_root_issue — file a new top-level task (Tron's DELEGATE route)
# ---------------------------------------------------------------------------


PIPELINE_DOC_ONLY_LABEL = "dddddddd-dddd-dddd-dddd-dddddddddddd"


@respx.mock
async def test_create_root_issue_happy_path(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    ctx.label_by_name["pipeline:doc-only"] = PIPELINE_DOC_ONLY_LABEL
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    new_uuid = "99999999-9999-9999-9999-999999999999"

    captured: dict[str, Any] = {}

    def _on_create(request: httpx.Request) -> httpx.Response:
        import json as _json

        captured["body"] = _json.loads(request.content.decode())
        return httpx.Response(
            201,
            json={
                "id": new_uuid,
                "name": "Backend docs coverage ratchet",
                "sequence_id": 99,
                "labels": [PIPELINE_DOC_ONLY_LABEL],
                "parent": None,
            },
        )

    respx.post(f"{base}/issues/").mock(side_effect=_on_create)
    respx.get(f"{base}/issues/{new_uuid}/").mock(
        return_value=httpx.Response(
            200,
            json={
                "id": new_uuid,
                "name": "Backend docs coverage ratchet",
                "sequence_id": 99,
                "labels": [PIPELINE_DOC_ONLY_LABEL],
                "parent": None,
            },
        )
    )

    result = await create_root_issue(
        name="Backend docs coverage ratchet",
        description_html="<p>baseline 28.1% → 100% in 5%-per-iteration steps</p>",
        labels=["pipeline:doc-only"],
        workspace=ctx.config.workspace_slug,
    )

    assert result["id"] == new_uuid
    assert result["sequence_id"] == 99
    assert result["identifier"] == "TEST-99"
    assert result["workspace_slug"] == ctx.config.workspace_slug
    assert PIPELINE_DOC_ONLY_LABEL in result["labels"]

    # Body sent to Plane: parent absent (root), labels resolved to UUID,
    # description_html present.
    assert "parent" not in captured["body"]
    assert captured["body"]["labels"] == [PIPELINE_DOC_ONLY_LABEL]
    assert "baseline 28.1%" in captured["body"]["description_html"]


@respx.mock
async def test_create_root_issue_unknown_label_raises(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Symbolic label that the workspace doesn't have → fail before any POST."""
    with pytest.raises(LabelNotFoundError, match="not in cache"):
        await create_root_issue(
            name="Backend docs coverage ratchet",
            labels=["pipeline:nonexistent"],
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_create_root_issue_unlabelled_post_condition_fails(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Same defense as create_sub_issue: if Plane silently drops labels,
    fail loudly so the issue isn't silently filed without its routing label."""
    ctx.label_by_name["pipeline:doc-only"] = PIPELINE_DOC_ONLY_LABEL
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    new_uuid = "88888888-8888-8888-8888-888888888888"

    respx.post(f"{base}/issues/").mock(
        return_value=httpx.Response(201, json={"id": new_uuid, "labels": []})
    )
    respx.get(f"{base}/issues/{new_uuid}/").mock(
        return_value=httpx.Response(
            200, json={"id": new_uuid, "labels": [], "parent": None, "sequence_id": 100}
        )
    )

    with pytest.raises(UnlabelledSubIssueError, match="silently dropped"):
        await create_root_issue(
            name="X",
            labels=["pipeline:doc-only"],
            workspace=ctx.config.workspace_slug,
        )


# ---------------------------------------------------------------------------
# create_sub_issue — the central protected operation
# ---------------------------------------------------------------------------


@respx.mock
async def test_create_sub_issue_happy_path(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    # Pre-condition list (no existing spec sub)
    respx.get(f"{base}/issues/").mock(return_value=httpx.Response(200, json={"results": []}))
    # Get root
    respx.get(f"{base}/issues/{ROOT_UUID}/").mock(
        return_value=httpx.Response(
            200, json={"id": ROOT_UUID, "name": "Add user dashboard", "sequence_id": 42}
        )
    )
    # Create
    respx.post(f"{base}/issues/").mock(
        return_value=httpx.Response(
            201,
            json={"id": SPEC_SUB_UUID, "name": "SPEC: …", "labels": [LABEL_SPEC]},
        )
    )
    # Re-read for post-condition assert
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(
            200,
            json={
                "id": SPEC_SUB_UUID,
                "name": "SPEC: …",
                "labels": [LABEL_SPEC],
                "parent": ROOT_UUID,
                "sequence_id": 43,
            },
        )
    )

    result = await create_sub_issue(
        role="spec",
        root_uuid=ROOT_UUID,
        description_html="<p>initial</p>",
        nickname="sark",
        workspace=ctx.config.workspace_slug,
    )
    assert result["id"] == SPEC_SUB_UUID
    assert LABEL_SPEC in result["labels"]


@respx.mock
async def test_create_sub_issue_refuses_when_duplicate_exists(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.get(f"{base}/issues/{ROOT_UUID}/").mock(
        return_value=httpx.Response(
            200, json={"id": ROOT_UUID, "name": "Add user dashboard", "sequence_id": 42}
        )
    )
    respx.get(f"{base}/issues/").mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {"id": SPEC_SUB_UUID, "parent": ROOT_UUID, "labels": [LABEL_SPEC]},
                ]
            },
        )
    )
    with pytest.raises(DuplicateSubIssueError, match="already exists"):
        await create_sub_issue(
            role="spec",
            root_uuid=ROOT_UUID,
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_create_sub_issue_refuses_when_name_matches_even_without_label(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Second-layer defense: a sub-issue under the same root with the same
    canonical title and empty `labels: []` still counts as a duplicate.

    Models the COINEX-48 / COINEX-50 incident: two SPEC sub-issues were
    created under the same root with `labels: []`, getting past the
    label-only check. The name pattern always survives, so we use it as
    a fallback.
    """
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.get(f"{base}/issues/{ROOT_UUID}/").mock(
        return_value=httpx.Response(
            200, json={"id": ROOT_UUID, "name": "Add user dashboard", "sequence_id": 42}
        )
    )
    respx.get(f"{base}/issues/").mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {
                        "id": SPEC_SUB_UUID,
                        "parent": ROOT_UUID,
                        "labels": [],
                        "name": "SPEC: Add user dashboard (TEST-42)",
                    },
                ]
            },
        )
    )
    with pytest.raises(DuplicateSubIssueError, match="already exists"):
        await create_sub_issue(
            role="spec",
            root_uuid=ROOT_UUID,
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_create_sub_issue_unlabelled_post_condition_fails_loudly(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """If Plane silently drops labels=[…] (e.g. UUID typo) — fail loudly.

    This is the exact failure mode that produced unlabelled COIN-38 →
    duplicate COIN-48/50 in the Sark incident.
    """
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.get(f"{base}/issues/").mock(return_value=httpx.Response(200, json={"results": []}))
    respx.get(f"{base}/issues/{ROOT_UUID}/").mock(
        return_value=httpx.Response(
            200, json={"id": ROOT_UUID, "name": "Add user dashboard", "sequence_id": 42}
        )
    )
    respx.post(f"{base}/issues/").mock(
        return_value=httpx.Response(
            201,
            json={"id": SPEC_SUB_UUID, "name": "SPEC: …", "labels": []},
        )
    )
    # Re-read returns labels=[] — Plane silently dropped the labels
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(
            200,
            json={"id": SPEC_SUB_UUID, "labels": [], "parent": ROOT_UUID},
        )
    )

    with pytest.raises(UnlabelledSubIssueError, match="silently dropped"):
        await create_sub_issue(
            role="spec",
            root_uuid=ROOT_UUID,
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_create_sub_issue_unknown_role_raises(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    with pytest.raises(LabelNotFoundError, match="unknown role"):
        await create_sub_issue(
            role="unicorn",
            root_uuid=ROOT_UUID,
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_create_sub_issue_concurrent_calls_serialize(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Two concurrent create_sub_issue calls for the same (root, role) must
    NOT both create. The per-(workspace, root, role) lock serializes the
    list+create span so the second caller sees the first one's sub-issue and
    raises DuplicateSubIssueError instead of producing a second sub.
    """
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"

    # State machine that mirrors real Plane: list reflects whatever has been
    # POSTed so far. Without a serializing lock, two concurrent calls would
    # both list (see empty) and both POST → a real duplicate.
    state: dict[str, list[dict[str, Any]]] = {"created": []}
    create_calls = {"n": 0}

    def _list(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"results": list(state["created"])})

    def _create(_: httpx.Request) -> httpx.Response:
        create_calls["n"] += 1
        state["created"].append({"id": SPEC_SUB_UUID, "parent": ROOT_UUID, "labels": [LABEL_SPEC]})
        return httpx.Response(
            201,
            json={"id": SPEC_SUB_UUID, "name": "SPEC: …", "labels": [LABEL_SPEC]},
        )

    respx.get(f"{base}/issues/").mock(side_effect=_list)
    respx.get(f"{base}/issues/{ROOT_UUID}/").mock(
        return_value=httpx.Response(
            200, json={"id": ROOT_UUID, "name": "Add user dashboard", "sequence_id": 42}
        )
    )

    respx.post(f"{base}/issues/").mock(side_effect=_create)
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(
            200,
            json={
                "id": SPEC_SUB_UUID,
                "labels": [LABEL_SPEC],
                "parent": ROOT_UUID,
                "sequence_id": 43,
            },
        )
    )

    async def _attempt() -> dict[str, Any] | TowerError:
        try:
            return await create_sub_issue(
                role="spec",
                root_uuid=ROOT_UUID,
                workspace=ctx.config.workspace_slug,
            )
        except TowerError as exc:
            return exc

    results = await asyncio.gather(_attempt(), _attempt())
    successes = [r for r in results if isinstance(r, dict)]
    failures = [r for r in results if isinstance(r, DuplicateSubIssueError)]
    assert len(successes) == 1, f"expected exactly one create, got {results}"
    assert len(failures) == 1
    assert create_calls["n"] == 1, f"lock failed: POST /issues/ called {create_calls['n']} times"


# ---------------------------------------------------------------------------
# post_review — iteration counter + verdict validation
# ---------------------------------------------------------------------------


@respx.mock
async def test_post_review_stamps_iter_n_passed_by_caller(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Caller passes iter_n (derived from comments they already read via
    read_artifact) — tower does not walk all comments to auto-detect."""
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    posted: dict[str, Any] = {}

    def _capture(request: httpx.Request) -> httpx.Response:
        posted["body"] = request.content.decode()
        return httpx.Response(201, json={"id": "new-comment-id"})

    respx.post(f"{base}/issues/{SPEC_SUB_UUID}/comments/").mock(side_effect=_capture)

    result = await post_review(
        sub_uuid=SPEC_SUB_UUID,
        verdict="approved",
        body_html="<p>fixed</p>",
        iter_n=3,
        workspace=ctx.config.workspace_slug,
    )
    assert result["iter"] == 3
    assert result["verdict"] == "APPROVED"
    assert result["sub_uuid"] == SPEC_SUB_UUID
    assert "REVIEW (iter 3) — APPROVED" in posted["body"]


@respx.mock
async def test_post_review_defaults_to_iter_1(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.post(f"{base}/issues/{SPEC_SUB_UUID}/comments/").mock(
        return_value=httpx.Response(201, json={"id": "c-new"})
    )
    result = await post_review(
        sub_uuid=SPEC_SUB_UUID,
        verdict="CHANGES_REQUIRED",
        body_html="<p>findings</p>",
        workspace=ctx.config.workspace_slug,
    )
    assert result["iter"] == 1


async def test_post_review_invalid_verdict_raises(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    with pytest.raises(TowerError, match="verdict must be"):
        await post_review(
            sub_uuid=SPEC_SUB_UUID,
            verdict="MAYBE",
            body_html="",
            workspace=ctx.config.workspace_slug,
        )


async def test_post_review_invalid_iter_raises(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    with pytest.raises(TowerError, match="iter_n must be"):
        await post_review(
            sub_uuid=SPEC_SUB_UUID,
            verdict="APPROVED",
            body_html="",
            iter_n=0,
            workspace=ctx.config.workspace_slug,
        )


# ---------------------------------------------------------------------------
# post_changes — OpenAPI defense
# ---------------------------------------------------------------------------


async def test_post_changes_refuses_ready_without_openapi_when_views_touched(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Defense fires BEFORE any HTTP — no Plane mock needed."""
    with pytest.raises(TowerError, match="API documentation defense"):
        await post_changes(
            sub_uuid=BACKEND_SUB_UUID,
            target="backend",
            summary="add tracking endpoint",
            files=[["apps/orders/views.py", "add OrderTrackingView"]],
            verification=[["./make.sh lint", "0 errors"], ["pytest", "all green"]],
            ready_for_review=True,
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_post_changes_accepts_when_openapi_in_verification(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.post(f"{base}/issues/{BACKEND_SUB_UUID}/comments/").mock(
        return_value=httpx.Response(201, json={"id": "c-new"})
    )
    result = await post_changes(
        sub_uuid=BACKEND_SUB_UUID,
        target="backend",
        summary="add tracking endpoint",
        files=[["apps/orders/views.py", "add OrderTrackingView"]],
        verification=[
            ["./make.sh lint", "0 errors"],
            ["/verify-openapi", "0 warnings, 0 errors"],
        ],
        ready_for_review=True,
        workspace=ctx.config.workspace_slug,
    )
    assert result["ready_for_review"] is True


@respx.mock
async def test_post_changes_skips_openapi_check_when_no_views_touched(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.post(f"{base}/issues/{BACKEND_SUB_UUID}/comments/").mock(
        return_value=httpx.Response(201, json={"id": "c-new"})
    )
    # No views/serializers touched → openapi check not required
    result = await post_changes(
        sub_uuid=BACKEND_SUB_UUID,
        target="backend",
        summary="refactor models",
        files=[["apps/orders/models.py", "split Order into Order + OrderLine"]],
        verification=[["./make.sh lint", "0 errors"]],
        ready_for_review=True,
        workspace=ctx.config.workspace_slug,
    )
    assert result["ready_for_review"] is True


@respx.mock
@pytest.mark.parametrize(
    ("target", "heading"),
    [
        ("backend", "Backend"),
        ("frontend", "Frontend"),
        ("android", "Android"),
        ("ios", "iOS"),
        ("1c", "1C"),
        ("infra", "Infra"),
    ],
)
async def test_post_changes_accepts_every_coder_target(
    registry: TowerRegistry,
    ctx: WorkspaceContext,
    project_id: str,
    target: str,
    heading: str,
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    route = respx.post(f"{base}/issues/{BACKEND_SUB_UUID}/comments/").mock(
        return_value=httpx.Response(201, json={"id": "c-new"})
    )
    result = await post_changes(
        sub_uuid=BACKEND_SUB_UUID,
        target=target,
        summary="x",
        files=[["README.md", "docs"]],
        verification=[["make test", "green"]],
        ready_for_review=True,
        workspace=ctx.config.workspace_slug,
    )
    assert result["ready_for_review"] is True
    sent = json.loads(route.calls.last.request.content)
    assert sent["comment_html"].startswith(f"<h1>{heading} CHANGES</h1>")


async def test_post_changes_rejects_unknown_target(ctx: WorkspaceContext) -> None:
    with pytest.raises(TowerError, match="post_changes target must be") as err:
        await post_changes(
            sub_uuid=BACKEND_SUB_UUID,
            target="watchos",
            summary="x",
            files=[],
            verification=[],
            workspace=ctx.config.workspace_slug,
        )
    assert all(
        t in str(err.value) for t in ("backend", "frontend", "android", "ios", "1c", "infra")
    )


# ---------------------------------------------------------------------------
# mark_phase_complete — ordering
# ---------------------------------------------------------------------------


@respx.mock
async def test_mark_phase_complete_flips_checkbox(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    desc = (
        "## Phase status\n"
        "- [x] Phase 1: Context & Domain\n"
        "- [ ] Phase 2: Data Model\n"
        "- [ ] Phase 3: API Contract\n"
    )
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(200, json={"id": SPEC_SUB_UUID, "description_html": desc})
    )
    captured: dict[str, Any] = {}

    def _capture(request: httpx.Request) -> httpx.Response:
        captured["body"] = request.content.decode()
        return httpx.Response(200, json={"id": SPEC_SUB_UUID})

    respx.patch(f"{base}/issues/{SPEC_SUB_UUID}/").mock(side_effect=_capture)
    result = await mark_phase_complete(
        my_sub_uuid=SPEC_SUB_UUID,
        phase=2,
        workspace=ctx.config.workspace_slug,
    )
    assert result["phase"] == 2
    assert "[x] Phase 2" in captured["body"]
    assert "[ ] Phase 3" in captured["body"]  # phase 3 still open


@respx.mock
async def test_mark_phase_complete_refuses_to_skip_phases(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    desc = "- [ ] Phase 1: Context\n- [ ] Phase 2: Data Model\n"
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(200, json={"id": SPEC_SUB_UUID, "description_html": desc})
    )
    with pytest.raises(TowerError, match="Phase 1 is still open"):
        await mark_phase_complete(
            my_sub_uuid=SPEC_SUB_UUID,
            phase=2,
            workspace=ctx.config.workspace_slug,
        )


# ---------------------------------------------------------------------------
# mark_spec_approved — posts SPEC_APPROVED marker; caller attests the prior
# REVIEW was APPROVED (tower no longer walks comments to verify — that was
# a hang source). The architect is who calls this, right after they posted
# the APPROVED review themselves.
# ---------------------------------------------------------------------------


@respx.mock
async def test_mark_spec_approved_posts_marker(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    captured: dict[str, Any] = {}

    def _capture(request: httpx.Request) -> httpx.Response:
        captured["body"] = request.content.decode()
        return httpx.Response(201, json={"id": "c-spec-approved"})

    respx.post(f"{base}/issues/{SPEC_SUB_UUID}/comments/").mock(side_effect=_capture)

    result = await mark_spec_approved(
        spec_sub_uuid=SPEC_SUB_UUID,
        summary_html="<p>scope: backend only</p>",
        workspace=ctx.config.workspace_slug,
    )
    assert result == {"comment_id": "c-spec-approved"}
    assert "SPEC_APPROVED" in captured["body"]


# ---------------------------------------------------------------------------
# escalate_upstream_gap
# ---------------------------------------------------------------------------


@respx.mock
async def test_escalate_upstream_gap_posts_comment(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    captured: dict[str, Any] = {}

    def _capture(request: httpx.Request) -> httpx.Response:
        captured["body"] = request.content.decode()
        return httpx.Response(201, json={"id": "c-new"})

    respx.post(f"{base}/issues/{BACKEND_SUB_UUID}/comments/").mock(side_effect=_capture)

    result = await escalate_upstream_gap(
        my_sub_uuid=BACKEND_SUB_UUID,
        affected="SPEC §3.2 API Contract",
        issue="missing pagination contract for /orders",
        proposed_resolution="re-trigger system-analyst to clarify §3",
        workspace=ctx.config.workspace_slug,
    )
    assert result["comment_id"] == "c-new"
    assert "BLOCKED — upstream gap" in captured["body"]
    assert "missing pagination" in captured["body"]
    assert str(ctx.config.initiator_uuid) in captured["body"]


# ---------------------------------------------------------------------------
# Mention routing — role resolver, body-scan defense, request_handoff
# ---------------------------------------------------------------------------


RINZLER_MEMBER = "55555555-5555-5555-5555-555555555555"
GEM_MEMBER = "66666666-6666-6666-6666-666666666666"


@pytest.fixture
def ctx_with_all_members(ctx: WorkspaceContext) -> WorkspaceContext:
    """Extend the default ctx with rinzler+gem so role resolution tests
    cover all three agents in the workspace_config fixture roster."""
    ctx.member_by_nickname["rinzler"] = RINZLER_MEMBER
    ctx.member_by_nickname["gem"] = GEM_MEMBER
    ctx.member_by_email["rinzler@example.io"] = RINZLER_MEMBER
    ctx.member_by_email["gem@example.io"] = GEM_MEMBER
    return ctx


def test_role_mention_resolves_by_prompt_role(ctx_with_all_members: WorkspaceContext) -> None:
    """system-analyst → sark in the test fixture roster → SARK_MEMBER UUID."""
    html = _role_mention(ctx_with_all_members, "system-analyst")
    assert SARK_MEMBER in html
    assert "<mention-component" in html


def test_role_mention_strips_namespace_prefix(ctx_with_all_members: WorkspaceContext) -> None:
    """`sdlc-agents:python-developer` and `python-developer` should both resolve."""
    bare = _role_mention(ctx_with_all_members, "python-developer")
    namespaced = _role_mention(ctx_with_all_members, "sdlc-agents:python-developer")
    assert RINZLER_MEMBER in bare
    assert RINZLER_MEMBER in namespaced


def test_role_mention_unknown_role_raises(ctx_with_all_members: WorkspaceContext) -> None:
    """Role with no agent in the workspace roster fails fast."""
    with pytest.raises(RoleNotFoundError, match="no agent registered"):
        _role_mention(ctx_with_all_members, "architect")


def test_role_mention_role_with_uncached_member_raises(ctx: WorkspaceContext) -> None:
    """Role exists in roster but its nickname is not in the member cache."""
    # ctx (without ctx_with_all_members extension) has no rinzler in member_by_nickname.
    with pytest.raises(RoleNotFoundError, match="not in the project member cache"):
        _role_mention(ctx, "python-developer")


def test_assert_no_mentions_blocks_html() -> None:
    with pytest.raises(MentionInBodyError, match="tower-managed"):
        _assert_no_mentions(
            '<p>I am done. <mention-component entity_identifier="abc" '
            'entity_name="user_mention"/></p>'
        )


def test_assert_no_mentions_passes_clean_html() -> None:
    _assert_no_mentions("<p>nothing to see here</p>")
    _assert_no_mentions("")
    _assert_no_mentions(None)


@respx.mock
async def test_post_comment_refuses_embedded_mention(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Defense-in-depth: free-form post_comment cannot smuggle a mention."""
    with pytest.raises(MentionInBodyError):
        await post_comment(
            work_item_uuid=ROOT_UUID,
            comment_html=(
                '<p>review please <mention-component entity_identifier="x" '
                'entity_name="user_mention"/></p>'
            ),
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_request_handoff_happy_path(
    registry: TowerRegistry, ctx_with_all_members: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx_with_all_members.config.workspace_slug}/projects/{project_id}"
    captured: dict[str, Any] = {}

    def _capture(request: httpx.Request) -> httpx.Response:
        captured["body"] = request.content.decode()
        return httpx.Response(201, json={"id": "c-handoff"})

    respx.post(f"{base}/issues/{BACKEND_SUB_UUID}/comments/").mock(side_effect=_capture)

    result = await request_handoff(
        sub_uuid=BACKEND_SUB_UUID,
        target_role="system-analyst",
        message_html="ready for SPEC review",
        workspace=ctx_with_all_members.config.workspace_slug,
    )
    assert result["comment_id"] == "c-handoff"
    assert result["target_role"] == "system-analyst"
    assert result["target_uuid"] == SARK_MEMBER
    assert SARK_MEMBER in captured["body"]
    assert "ready for SPEC review" in captured["body"]


@respx.mock
async def test_request_handoff_unknown_role_raises(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    """Unknown target_role refuses BEFORE any POST."""
    with pytest.raises(RoleNotFoundError, match="no agent registered"):
        await request_handoff(
            sub_uuid=BACKEND_SUB_UUID,
            target_role="reviewer",  # not in the test workspace roster
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_request_handoff_initiator_special_case(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """target_role='initiator' resolves to ctx.config.initiator_uuid — used
    by startup comments / blocking-question / summary handoffs where the
    agent pings the human, not another bot."""
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    captured: dict[str, Any] = {}

    def _capture(request: httpx.Request) -> httpx.Response:
        captured["body"] = request.content.decode()
        return httpx.Response(201, json={"id": "c-startup"})

    respx.post(f"{base}/issues/{BACKEND_SUB_UUID}/comments/").mock(side_effect=_capture)

    result = await request_handoff(
        sub_uuid=BACKEND_SUB_UUID,
        target_role="initiator",
        message_html="picked up. reading SPEC.",
        workspace=ctx.config.workspace_slug,
    )
    assert result["target_role"] == "initiator"
    assert result["target_uuid"] == str(ctx.config.initiator_uuid)
    assert str(ctx.config.initiator_uuid) in captured["body"]


async def test_request_handoff_refuses_mention_in_message(
    registry: TowerRegistry, ctx_with_all_members: WorkspaceContext
) -> None:
    """Even the structured tool refuses a hand-typed mention in message_html."""
    with pytest.raises(MentionInBodyError):
        await request_handoff(
            sub_uuid=BACKEND_SUB_UUID,
            target_role="system-analyst",
            message_html=(
                'thanks <mention-component entity_identifier="x" entity_name="user_mention"/>'
            ),
            workspace=ctx_with_all_members.config.workspace_slug,
        )


@respx.mock
async def test_post_changes_with_next_role_stamps_mention(
    registry: TowerRegistry, ctx_with_all_members: WorkspaceContext, project_id: str
) -> None:
    """post_changes(next_role=...) injects the next-role mention alongside initiator."""
    base = f"https://plane.test/api/v1/workspaces/{ctx_with_all_members.config.workspace_slug}/projects/{project_id}"
    captured: dict[str, Any] = {}

    def _on_post(request: httpx.Request) -> httpx.Response:
        captured["body"] = request.content.decode()
        return httpx.Response(201, json={"id": "c-changes"})

    respx.post(f"{base}/issues/{BACKEND_SUB_UUID}/comments/").mock(side_effect=_on_post)

    await post_changes(
        sub_uuid=BACKEND_SUB_UUID,
        target="backend",
        summary="all done",
        files=[["src/foo.py", "added bar"]],
        verification=[["pytest", "passed"]],
        ready_for_review=True,
        next_role="ui-tester",
        workspace=ctx_with_all_members.config.workspace_slug,
    )
    assert GEM_MEMBER in captured["body"]
    assert str(ctx_with_all_members.config.initiator_uuid) in captured["body"]


# ---------------------------------------------------------------------------
# list_comments — comments-only pagination (no description re-fetch)
# ---------------------------------------------------------------------------


@respx.mock
async def test_list_comments_returns_newest_first_with_pagination(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """list_comments: newest-first, sliced by limit/offset, no description GET."""
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    comments_route = respx.get(f"{base}/issues/{SPEC_SUB_UUID}/comments/").mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {
                        "id": f"c{i}",
                        "comment_html": f"<p>n{i}</p>",
                        "created_at": f"2026-05-10T00:{i:02d}:00Z",
                        "created_by": "u1",
                    }
                    for i in range(10)
                ]
            },
        )
    )

    result = await list_comments(
        sub_uuid=SPEC_SUB_UUID, limit=3, workspace=ctx.config.workspace_slug
    )

    assert result["total"] == 10
    assert result["returned"] == 3
    assert result["offset"] == 0
    assert result["has_more"] is True
    assert result["order"] == "desc"
    # newest first: c9, c8, c7
    assert [c["id"] for c in result["comments"]] == ["c9", "c8", "c7"]
    # No GET on the issue itself — only the comments endpoint was hit.
    assert comments_route.called


@respx.mock
async def test_list_comments_offset_walks_to_eof(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/comments/").mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {"id": f"c{i}", "comment_html": "", "created_at": f"2026-05-10T00:{i:02d}:00Z"}
                    for i in range(5)
                ]
            },
        )
    )
    result = await list_comments(
        sub_uuid=SPEC_SUB_UUID, limit=10, offset=3, workspace=ctx.config.workspace_slug
    )
    assert result["total"] == 5
    assert result["returned"] == 2  # 5 - 3
    assert result["has_more"] is False


async def test_list_comments_rejects_negative_pagination(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    with pytest.raises(TowerError, match="non-negative"):
        await list_comments(sub_uuid=SPEC_SUB_UUID, offset=-1, workspace=ctx.config.workspace_slug)


# ---------------------------------------------------------------------------
# read_artifact + html_to_markdown
# ---------------------------------------------------------------------------


def test_html_to_markdown_strips_to_compact_text() -> None:
    """Plane editor HTML has class/style noise on every tag — the markdown
    output should drop the markup but keep heading/list/emphasis structure,
    so the agent's reasoning pass still sees the document outline."""
    from plane_conductor.mcp_tower import html_to_markdown

    html_input = (
        '<h2 class="x" style="margin:0">Phase 1</h2>'
        '<p class="x">Scope: <strong>customers-app</strong> with '
        '<a href="https://example.io">spec</a>.</p>'
        '<ul class="x"><li>Item one</li><li>Item two</li></ul>'
        "<pre><code>def f(): pass</code></pre>"
    )
    md = html_to_markdown(html_input)

    assert "## Phase 1" in md
    assert "**customers-app**" in md
    assert "[spec](https://example.io)" in md
    assert "- Item one" in md
    assert "- Item two" in md
    assert "```\ndef f(): pass\n```" in md
    # No stray HTML tags or attributes
    assert "<" not in md and "class=" not in md and "style=" not in md
    # Markdown is materially smaller than the input
    assert len(md) < len(html_input)


def test_html_to_markdown_empty_input() -> None:
    from plane_conductor.mcp_tower import html_to_markdown

    assert html_to_markdown("") == ""
    assert html_to_markdown(None) == ""  # type: ignore[arg-type]


def _read_artifact_setup(
    ctx: WorkspaceContext,
    project_id: str,
    *,
    description_html: str,
    comments: list[dict[str, Any]],
) -> None:
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(
            200,
            json={
                "id": SPEC_SUB_UUID,
                "name": "SPEC sub",
                "description_html": description_html,
                "labels": [LABEL_SPEC],
                "state": "in-progress",
                "updated_at": "2026-05-10T00:00:00Z",
            },
        )
    )
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/comments/").mock(
        return_value=httpx.Response(200, json={"results": comments})
    )


@respx.mock
async def test_read_artifact_default_returns_markdown(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Default `description_format='markdown'` — agents read here, so the
    big SPECs no longer blow the MCP tool-result token cap."""
    from plane_conductor.mcp_tower import read_artifact

    _read_artifact_setup(
        ctx,
        project_id,
        description_html="<h1>SPEC</h1><p>body with <strong>bold</strong></p>",
        comments=[],
    )

    result = await read_artifact(SPEC_SUB_UUID, workspace=ctx.config.workspace_slug)

    assert result["description_format"] == "markdown"
    assert "# SPEC" in result["description"]
    assert "**bold**" in result["description"]
    assert "<" not in result["description"]
    assert result["description_size_chars"] == len(result["description"])
    # No pagination requested → whole document, no more chunks.
    assert result["description_offset"] == 0
    assert result["description_returned_chars"] == len(result["description"])
    assert result["description_has_more"] is False
    # Old key removed — callers must adapt; document the breaking change.
    assert "description_html" not in result


@respx.mock
async def test_read_artifact_html_format_returns_raw(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """`description_format='html'` is the escape hatch — full markup, for
    callers that genuinely need the HTML (e.g. relaying it back to Plane)."""
    from plane_conductor.mcp_tower import read_artifact

    raw = '<p class="x">verbatim</p>'
    _read_artifact_setup(ctx, project_id, description_html=raw, comments=[])

    result = await read_artifact(
        SPEC_SUB_UUID,
        description_format="html",
        workspace=ctx.config.workspace_slug,
    )

    assert result["description_format"] == "html"
    assert result["description"] == raw


@respx.mock
async def test_read_artifact_comments_default_last_5_newest_first(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Comments come back newest-first; default limit=5 picks the last 5,
    which is the re-entry slice — older comments are heartbeat noise that
    agents don't need to scan linearly (structured tools handle history)."""
    from plane_conductor.mcp_tower import read_artifact

    comments = [
        {
            "id": f"c{i}",
            "comment_html": f"<p>n{i}</p>",
            "created_at": f"2026-05-10T00:{i:02d}:00Z",
            "created_by": "u1",
        }
        for i in range(25)
    ]
    _read_artifact_setup(ctx, project_id, description_html="", comments=comments)

    result = await read_artifact(SPEC_SUB_UUID, workspace=ctx.config.workspace_slug)

    assert result["total_comments"] == 25
    assert result["comments_returned"] == 5
    assert result["comments_offset"] == 0
    assert result["has_more_comments"] is True
    assert result["comments_order"] == "desc"
    # Newest first → c24, c23, c22, c21, c20
    assert [c["id"] for c in result["comments"]] == ["c24", "c23", "c22", "c21", "c20"]


@respx.mock
async def test_read_artifact_comments_offset_paginates_into_older(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """offset=20 with default limit=20 returns the next-older slice."""
    from plane_conductor.mcp_tower import read_artifact

    comments = [
        {
            "id": f"c{i}",
            "comment_html": f"<p>n{i}</p>",
            "created_at": f"2026-05-10T00:{i:02d}:00Z",
        }
        for i in range(25)
    ]
    _read_artifact_setup(ctx, project_id, description_html="", comments=comments)

    result = await read_artifact(
        SPEC_SUB_UUID,
        comments_offset=20,
        workspace=ctx.config.workspace_slug,
    )

    assert result["comments_returned"] == 5
    assert result["has_more_comments"] is False
    # Oldest 5 in desc order → c4, c3, c2, c1, c0
    assert [c["id"] for c in result["comments"]] == ["c4", "c3", "c2", "c1", "c0"]


@respx.mock
async def test_read_artifact_comments_limit_zero_returns_empty(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Reading just the description without paying for comments."""
    from plane_conductor.mcp_tower import read_artifact

    comments = [{"id": "c0", "comment_html": "<p>x</p>", "created_at": "2026-05-10T00:00:00Z"}]
    _read_artifact_setup(ctx, project_id, description_html="<p>body</p>", comments=comments)

    result = await read_artifact(
        SPEC_SUB_UUID, comments_limit=0, workspace=ctx.config.workspace_slug
    )

    assert result["comments"] == []
    assert result["total_comments"] == 1
    assert result["has_more_comments"] is True


@respx.mock
async def test_read_artifact_rejects_bad_format(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    from plane_conductor.mcp_tower import read_artifact

    with pytest.raises(TowerError, match="description_format"):
        await read_artifact(
            SPEC_SUB_UUID,
            description_format="plaintext",
            workspace=ctx.config.workspace_slug,
        )


@respx.mock
async def test_read_artifact_rejects_negative_pagination(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    from plane_conductor.mcp_tower import read_artifact

    with pytest.raises(TowerError, match="non-negative"):
        await read_artifact(SPEC_SUB_UUID, comments_offset=-1, workspace=ctx.config.workspace_slug)


@respx.mock
async def test_read_artifact_description_limit_returns_head_chunk(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """`description_limit` slices the rendered Markdown by chars. `has_more`
    fires when the cap is below the full size — this is the walk-a-huge-SPEC
    escape hatch."""
    from plane_conductor.mcp_tower import read_artifact

    # html_to_markdown of <p>xxxx…</p> strips the tags, leaving the body chars.
    body = "x" * 300
    _read_artifact_setup(ctx, project_id, description_html=f"<p>{body}</p>", comments=[])

    result = await read_artifact(
        SPEC_SUB_UUID, description_limit=100, workspace=ctx.config.workspace_slug
    )

    assert result["description_size_chars"] == 300
    assert result["description_offset"] == 0
    assert result["description_returned_chars"] == 100
    assert result["description"] == "x" * 100
    assert result["description_has_more"] is True


@respx.mock
async def test_read_artifact_description_offset_walks_to_eof(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Caller bumps offset by `description_returned_chars` and re-calls until
    `description_has_more` is False — that's the documented walk pattern."""
    from plane_conductor.mcp_tower import read_artifact

    body = "x" * 300
    _read_artifact_setup(ctx, project_id, description_html=f"<p>{body}</p>", comments=[])

    chunks: list[str] = []
    offset = 0
    while True:
        result = await read_artifact(
            SPEC_SUB_UUID,
            description_offset=offset,
            description_limit=100,
            workspace=ctx.config.workspace_slug,
        )
        chunks.append(result["description"])
        if not result["description_has_more"]:
            break
        offset += result["description_returned_chars"]
        assert len(chunks) < 10, "loop should terminate well before 10 iters"

    assert "".join(chunks) == "x" * 300
    assert offset + len(chunks[-1]) == 300


@respx.mock
async def test_read_artifact_description_offset_past_end_returns_empty(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Offset beyond document size → empty string, `has_more=False`. The
    caller's loop already exits before this, but the tool must not raise."""
    from plane_conductor.mcp_tower import read_artifact

    _read_artifact_setup(ctx, project_id, description_html="<p>short</p>", comments=[])

    result = await read_artifact(
        SPEC_SUB_UUID,
        description_offset=10_000,
        workspace=ctx.config.workspace_slug,
    )

    assert result["description"] == ""
    assert result["description_returned_chars"] == 0
    assert result["description_has_more"] is False
    # Full size is still reported — it's the document size, not the slice size.
    assert result["description_size_chars"] == len("short")


@respx.mock
async def test_read_artifact_rejects_negative_description_pagination(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    from plane_conductor.mcp_tower import read_artifact

    with pytest.raises(TowerError, match="description_offset"):
        await read_artifact(
            SPEC_SUB_UUID, description_offset=-1, workspace=ctx.config.workspace_slug
        )
    with pytest.raises(TowerError, match="description_limit"):
        await read_artifact(
            SPEC_SUB_UUID, description_limit=-1, workspace=ctx.config.workspace_slug
        )


# ---------------------------------------------------------------------------
# description size feedback (soft limit signal)
# ---------------------------------------------------------------------------


@respx.mock
async def test_update_sub_issue_description_reports_size_under_limit(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Author sees size on every write — small body, no warning."""
    from plane_conductor.mcp_tower import (
        DESCRIPTION_SOFT_LIMIT_CHARS,
        update_sub_issue_description,
    )

    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.patch(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(
            200,
            json={
                "id": SPEC_SUB_UUID,
                "sequence_id": 38,
                "name": "SPEC",
                "parent": ROOT_UUID,
                "labels": [LABEL_SPEC],
                "state": "in-progress",
            },
        )
    )

    result = await update_sub_issue_description(
        SPEC_SUB_UUID,
        "<p>short body</p>",
        workspace=ctx.config.workspace_slug,
    )

    assert result["description_size_chars"] == len("short body")
    assert result["description_soft_limit_chars"] == DESCRIPTION_SOFT_LIMIT_CHARS
    assert result["description_size_warning"] is False


@respx.mock
async def test_update_sub_issue_description_warns_over_soft_limit(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """The conciseness signal: write past soft cap → flag flips. Tower does not
    reject — the author still gets to write, but every subsequent read also
    surfaces the warning so it cannot be missed."""
    from plane_conductor.mcp_tower import (
        DESCRIPTION_SOFT_LIMIT_CHARS,
        update_sub_issue_description,
    )

    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.patch(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(
            200,
            json={
                "id": SPEC_SUB_UUID,
                "sequence_id": 38,
                "name": "SPEC",
                "parent": ROOT_UUID,
                "labels": [LABEL_SPEC],
                "state": "in-progress",
            },
        )
    )

    fat = "<p>" + ("x" * (DESCRIPTION_SOFT_LIMIT_CHARS + 100)) + "</p>"
    result = await update_sub_issue_description(
        SPEC_SUB_UUID, fat, workspace=ctx.config.workspace_slug
    )

    assert result["description_size_chars"] > DESCRIPTION_SOFT_LIMIT_CHARS
    assert result["description_size_warning"] is True


@respx.mock
async def test_read_artifact_surfaces_size_warning(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Read path carries the same signal — reviewer / architect sees a
    bloated SPEC's size on every read, not only at write time."""
    from plane_conductor.mcp_tower import DESCRIPTION_SOFT_LIMIT_CHARS, read_artifact

    fat_html = "<p>" + ("x" * (DESCRIPTION_SOFT_LIMIT_CHARS + 100)) + "</p>"
    _read_artifact_setup(ctx, project_id, description_html=fat_html, comments=[])

    result = await read_artifact(SPEC_SUB_UUID, workspace=ctx.config.workspace_slug)

    assert result["description_size_chars"] > DESCRIPTION_SOFT_LIMIT_CHARS
    assert result["description_soft_limit_chars"] == DESCRIPTION_SOFT_LIMIT_CHARS
    assert result["description_size_warning"] is True


# ---------------------------------------------------------------------------
# finalize_done
# ---------------------------------------------------------------------------


@respx.mock
async def test_finalize_done_closes_children_then_root_and_skips_done(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    ctx.state_by_group["completed"] = "state-done"
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.get(f"{base}/issues/{ROOT_UUID}/").mock(
        return_value=httpx.Response(
            200, json={"id": ROOT_UUID, "parent": None, "state": "state-bl"}
        )
    )
    respx.get(f"{base}/issues/").mock(
        side_effect=[
            httpx.Response(
                200,
                json={
                    "results": [
                        {"id": ROOT_UUID, "parent": None, "state": "state-bl"},
                        {"id": SPEC_SUB_UUID, "parent": ROOT_UUID, "state": "state-done"},
                        {"id": BACKEND_SUB_UUID, "parent": ROOT_UUID, "state": "state-bl"},
                        {
                            "id": "55555555-5555-5555-5555-555555555555",
                            "parent": None,
                            "state": "state-bl",
                        },
                    ],
                    "next_cursor": "100:1:0",
                },
            ),
            httpx.Response(200, json={"results": []}),
            httpx.Response(
                200,
                json={
                    "results": [
                        {"id": SPEC_SUB_UUID, "parent": ROOT_UUID, "state": "state-done"},
                        {"id": BACKEND_SUB_UUID, "parent": ROOT_UUID, "state": "state-done"},
                    ]
                },
            ),
            httpx.Response(200, json={"results": []}),
        ]
    )
    order: list[str] = []

    def _patch(request: httpx.Request) -> httpx.Response:
        import json as _json

        assert _json.loads(request.content.decode()) == {"state": "state-done"}
        order.append(request.url.path.rstrip("/").rsplit("/", 1)[-1])
        return httpx.Response(200, json={})

    respx.patch(url__regex=rf"{base}/issues/[0-9a-f-]+/").mock(side_effect=_patch)

    result = await finalize_done(ROOT_UUID, workspace=ctx.config.workspace_slug)

    assert order == [BACKEND_SUB_UUID, ROOT_UUID]
    assert result["closed"] == [BACKEND_SUB_UUID, ROOT_UUID]
    assert result["already_done"] == [SPEC_SUB_UUID]


@respx.mock
async def test_finalize_done_refuses_a_sub_issue(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    ctx.state_by_group["completed"] = "state-done"
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.get(f"{base}/issues/{SPEC_SUB_UUID}/").mock(
        return_value=httpx.Response(200, json={"id": SPEC_SUB_UUID, "parent": ROOT_UUID})
    )
    patch = respx.patch(url__regex=rf"{base}/issues/.*").mock(
        return_value=httpx.Response(200, json={})
    )

    with pytest.raises(TowerError, match="closes a root"):
        await finalize_done(SPEC_SUB_UUID, workspace=ctx.config.workspace_slug)
    assert not patch.called


async def test_finalize_done_without_completed_state_raises(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    with pytest.raises(TowerError, match="no state in group 'completed'"):
        await finalize_done(ROOT_UUID, workspace=ctx.config.workspace_slug)


@respx.mock
async def test_finalize_done_fails_loudly_on_a_child_opened_meanwhile(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    ctx.state_by_group["completed"] = "state-done"
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    late = "66666666-6666-6666-6666-666666666666"
    respx.get(f"{base}/issues/{ROOT_UUID}/").mock(
        return_value=httpx.Response(
            200, json={"id": ROOT_UUID, "parent": None, "state": "state-bl"}
        )
    )
    respx.get(f"{base}/issues/").mock(
        side_effect=[
            # no next_cursor → each listing is one page
            httpx.Response(
                200, json={"results": [{"id": ROOT_UUID, "parent": None, "state": "state-bl"}]}
            ),
            httpx.Response(
                200, json={"results": [{"id": late, "parent": ROOT_UUID, "state": "state-bl"}]}
            ),
        ]
    )
    respx.patch(url__regex=rf"{base}/issues/.*").mock(return_value=httpx.Response(200, json={}))

    with pytest.raises(TowerError, match=late):
        await finalize_done(ROOT_UUID, workspace=ctx.config.workspace_slug)


# ---------------------------------------------------------------------------
# QSALE-55 FR-1 — the agent sees a reason, never an empty error
# ---------------------------------------------------------------------------


def _mock_create_flow(
    base: str, created_status: int = 201, created_json: Any = None
) -> respx.Route:
    respx.get(f"{base}/issues/").mock(return_value=httpx.Response(200, json={"results": []}))
    respx.get(f"{base}/issues/{ROOT_UUID}/").mock(
        return_value=httpx.Response(200, json={"id": ROOT_UUID, "name": "Root", "sequence_id": 1})
    )
    return respx.post(f"{base}/issues/").mock(
        return_value=httpx.Response(
            created_status,
            json=created_json
            if created_json is not None
            else {"id": SPEC_SUB_UUID, "name": "SPEC", "labels": [LABEL_SPEC]},
        )
    )


@respx.mock
async def test_fr1_create_sub_issue_without_description_succeeds(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Given create_sub_issue without description_html; Then it is sent as a valid paragraph."""
    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    route = _mock_create_flow(base)
    result = await create_sub_issue(role="spec", root_uuid=ROOT_UUID, workspace="testws")
    assert result["id"] == SPEC_SUB_UUID
    import json as _json

    sent = _json.loads(route.calls.last.request.content)
    assert sent["description_html"] == "<p></p>"  # an empty string is a Plane 400


@respx.mock
async def test_fr1_plane_400_on_create_reaches_agent_with_status_and_body(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Given Plane answers 400; Then the ToolError names operation, status and Plane's text."""
    from mcp.server.mcpserver.exceptions import ToolError

    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    _mock_create_flow(base, 400, {"error": "Invalid HTML passed"})
    with pytest.raises(ToolError) as ei:
        await create_sub_issue(role="spec", root_uuid=ROOT_UUID, workspace="testws")
    msg = str(ei.value)
    assert "op=create_sub_issue" in msg and "status=400" in msg and "Invalid HTML passed" in msg
    assert "outcome_unknown" not in msg  # a definite 4xx is not ambiguous
    assert msg.startswith("plane_error: ")  # tower's own answer (TOWER_ERROR_PREFIXES)


@respx.mock
async def test_fr1_5xx_on_write_says_outcome_unknown(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    from mcp.server.mcpserver.exceptions import ToolError

    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    _mock_create_flow(base, 502, {"error": "bad gateway"})
    with pytest.raises(ToolError, match=r"status=502.*outcome_unknown"):
        await create_sub_issue(role="spec", root_uuid=ROOT_UUID, workspace="testws")


async def test_fr1_unknown_exception_has_type_and_message_without_secrets(
    registry: TowerRegistry, ctx: WorkspaceContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Given an unexpected exception carrying the API key; Then type+message are shown, key redacted."""
    from mcp.server.mcpserver.exceptions import ToolError

    from plane_conductor.redaction import register_secrets

    register_secrets(
        [ctx.config.plane_api_key.get_secret_value(), ctx.config.webhook_secret.get_secret_value()]
    )

    async def boom(*_a: Any, **_k: Any) -> Any:
        raise KeyError(
            f"lookup failed for key {ctx.config.plane_api_key.get_secret_value()} api_key=abcd1234"
        )

    monkeypatch.setattr(mcp_tower, "_client_for", boom)
    with pytest.raises(ToolError) as ei:
        await post_comment(work_item_uuid=ROOT_UUID, comment_html="<p>x</p>", workspace="testws")
    msg = str(ei.value)
    assert "internal_error" in msg and "KeyError" in msg and "op=post_comment" in msg
    assert msg.startswith("internal_error: ")  # tower's own answer (TOWER_ERROR_PREFIXES)
    assert ctx.config.plane_api_key.get_secret_value() not in msg and "abcd1234" not in msg


async def test_fr1_unknown_role_lists_allowed_roles(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    from mcp.server.mcpserver.exceptions import ToolError

    with pytest.raises(ToolError) as ei:
        await create_sub_issue(role="nonsense", root_uuid=ROOT_UUID, workspace="testws")
    assert "backend" in str(ei.value) and "api-tests" in str(ei.value)


async def test_a_tool_raised_tower_error_carries_a_tower_prefix_and_keeps_its_type(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    """The runner tells tower's answer from a call that never got one by the prefix (the
    plane_error / internal_error branches: the two tests above); a caller that catches the
    specific type still can."""
    from plane_conductor.exceptions import TOWER_ERROR_PREFIXES

    with pytest.raises(LabelNotFoundError) as ei:
        await create_sub_issue(role="nonsense", root_uuid=ROOT_UUID, workspace="testws")
    assert str(ei.value).startswith("tower_error: ")
    assert str(ei.value).startswith(TOWER_ERROR_PREFIXES)


async def test_fr1_unknown_handoff_role_lists_configured_roles(
    registry: TowerRegistry, ctx: WorkspaceContext
) -> None:
    from mcp.server.mcpserver.exceptions import ToolError

    with pytest.raises(ToolError) as ei:
        await request_handoff(sub_uuid=ROOT_UUID, target_role="ghost-role", workspace="testws")
    assert "system-analyst" in str(ei.value) or "python-developer" in str(ei.value)


@respx.mock
async def test_fr1_post_bug_report_backlink_failure_keeps_handoff_visible(
    registry: TowerRegistry, ctx: WorkspaceContext, project_id: str
) -> None:
    """Back-link raising any error still returns the committed comment id + a warning."""
    from plane_conductor.mcp_tower import post_bug_report

    base = f"https://plane.test/api/v1/workspaces/{ctx.config.workspace_slug}/projects/{project_id}"
    respx.post(f"{base}/issues/{SPEC_SUB_UUID}/comments/").mock(
        return_value=httpx.Response(201, json={"id": "c-1"})
    )
    respx.post(f"{base}/issues/{BACKEND_SUB_UUID}/links/").mock(side_effect=RuntimeError("boom"))
    result = await post_bug_report(
        test_sub_uuid=SPEC_SUB_UUID,
        severity="minor",
        title="t",
        repro_steps=["a"],
        actual="x",
        expected="y",
        affected_sub_uuid=BACKEND_SUB_UUID,
        workspace="testws",
    )
    assert result["comment_id"] == "c-1" and result["warnings"]
