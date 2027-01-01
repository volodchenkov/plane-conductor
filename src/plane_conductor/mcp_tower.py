"""plane-tower — virtual MCP layer over the per-workspace Plane MCPs.

The pipeline-protocol tools (create_sub_issue, post_review, post_changes, ...)
live here as actual MCP tools rather than as discipline rules in agent prompts.
Each tool resolves the workspace from the call (argument / request header), enforces invariants (one-sub-per-role, label-non-empty, post-create
asserts, iteration markers, etc.), and routes the underlying Plane REST call
with the right per-workspace API key.

Run via the `plane-conductor-tower` console script: streamable HTTP behind a bearer
token (`mcp_http.py`), one shared process; the workspace of a call is the `workspace`
argument or the `X-Plane-Workspace` header.
"""

from __future__ import annotations

import asyncio
import contextlib
import html
import json
import logging
import math
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import wraps
from pathlib import Path
from typing import Any, Literal, TypeVar, cast
from uuid import UUID

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from plane_conductor.conductor_config import (
    WorkspaceConfig,
    load_workspaces,
)
from plane_conductor.exceptions import OUTCOME_UNKNOWN, TOWER_ERROR_PREFIXES, PlaneAPIError
from plane_conductor.mcp_http import REQUEST_WORKSPACE, run_http, token_from_env
from plane_conductor.plane_client import PlaneClient
from plane_conductor.redaction import (
    diagnostic_text,
    error_detail,
    redact,
    register_workspace_secrets,
    secrets_registered,
)

logger = logging.getLogger(__name__)


def _esc(value: Any) -> str:
    """HTML-escape a fragment of caller-controlled text before interpolating
    it into a Plane comment template. Use for paths, names, summaries, error
    messages — anything that came from the agent and is not itself a
    documented HTML field (body_html, description_html, comment_html,
    summary_html stay verbatim)."""
    return html.escape(str(value), quote=True)


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class TowerError(ToolError):
    """Base for plane-tower invariant violations and routing failures.

    A ``ToolError`` so the MCP SDK shows the *text* to the agent; any other exception
    type reaches the model only as ``Error executing tool <name>`` (QSALE-55 FR-1).
    """


class WorkspaceNotResolvedError(TowerError):
    """The MCP could not figure out which workspace this call belongs to."""


class LabelNotFoundError(TowerError):
    """A symbolic label (e.g. 'spec') has no corresponding UUID in the workspace."""


class DuplicateSubIssueError(TowerError):
    """Hard violation of the one-sub-per-role-per-root invariant."""


class UnlabelledSubIssueError(TowerError):
    """Plane silently dropped the labels list during create — fail loudly."""


class RoleNotFoundError(TowerError):
    """A symbolic role (e.g. 'reviewer') has no member registered in this workspace."""


class MentionInBodyError(TowerError):
    """Free-form HTML contained a <mention-component> tag.

    Mentions are tower-managed to prevent self-mention bugs (the Beck/Sark
    incident class). Use `request_handoff(target_role=...)` for explicit
    handoffs, or pass `next_role=…` to post_changes / post_review /
    mark_phase_complete / mark_spec_approved.
    """


# ---------------------------------------------------------------------------
# Workspace registry — load conductor.d/*.yaml + Plane constants at boot
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PipelineRole:
    """One pipeline role key as agents pass it to the tower (`role=` / `target=`)."""

    label: str  # artifact label name in Plane
    display: str  # sub-issue title / CHANGES heading (plane-api.md §6.5)
    coder: bool = False  # may post CHANGES (`post_changes(target=<key>)`)


# The single registry of role keys. Adding a role here is the whole change on
# the tower side; the workspace still needs its `artifact:*` label (setup).
PIPELINE_ROLES: dict[str, PipelineRole] = {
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
}

# Role keys that may post CHANGES — derived from the registry, never listed twice.
CODER_TARGETS: tuple[str, ...] = tuple(k for k, r in PIPELINE_ROLES.items() if r.coder)

# Route of a root = its one `pipeline:<route>` label (claude-sdlc-agents plane-api.md §6.13b).
PIPELINE_LABEL_PREFIX = "pipeline:"
PipelineRoute = Literal["bug", "doc-only"]

# Soft cap on artifact description size (Markdown chars after HTML-strip). Tower
# does not reject above this — it just stamps `description_size_warning: True`
# on every read / write so the author sees the cost. Chosen well below the
# observed MCP tool-result token cap so there's headroom for the comment
# slice that read_artifact returns alongside the description.
DESCRIPTION_SOFT_LIMIT_CHARS = 50_000


@dataclass
class WorkspaceContext:
    """In-memory snapshot of a workspace's config + Plane constants."""

    config: WorkspaceConfig
    project_identifier: str  # e.g. "COIN" — the prefix in <IDENT>-<N> issue keys
    project_name: str
    label_by_name: dict[str, str] = field(default_factory=dict)
    state_by_group: dict[str, str] = field(default_factory=dict)  # backlog/cancelled/done
    state_by_name: dict[str, str] = field(default_factory=dict)
    member_by_email: dict[str, str] = field(default_factory=dict)
    member_by_nickname: dict[str, str] = field(default_factory=dict)

    def label_uuid(self, label_name: str) -> str:
        """Resolve a label by display name, raising if it is not in the workspace cache."""
        uuid = self.label_by_name.get(label_name)
        if not uuid:
            raise LabelNotFoundError(
                f"workspace {self.config.workspace_slug!r}: label "
                f"{label_name!r} not in cache. Either the label was never "
                f"created (add it to its `labels` section in conductor.d/<workspace>.yaml — "
                f"`labels.artifacts` for `artifact:*` — "
                f"run `plane-conductor setup`, then restart the tower — it "
                f"loads labels at boot), or you mistyped the role. "
                f"Known artifact labels: "
                f"{sorted(n for n in self.label_by_name if n.startswith('artifact:'))}"
            )
        return uuid

    def artifact_label_uuid(self, role: str) -> str:
        """Resolve the `artifact:<role>` label UUID for a pipeline role."""
        spec = PIPELINE_ROLES.get(role)
        if not spec:
            raise LabelNotFoundError(f"unknown role {role!r}; supported: {sorted(PIPELINE_ROLES)}")
        return self.label_uuid(spec.label)

    def member_uuid(self, identifier: str) -> str:
        """Resolve a member by nickname (preferred) or email."""
        ident = identifier.strip().lower()
        if ident in self.member_by_nickname:
            return self.member_by_nickname[ident]
        if ident in self.member_by_email:
            return self.member_by_email[ident]
        raise TowerError(
            f"workspace {self.config.workspace_slug!r}: no member matches "
            f"{identifier!r} (nickname or email)"
        )


@dataclass
class TowerRegistry:
    """All workspaces this tower instance knows about."""

    by_slug: dict[str, WorkspaceContext] = field(default_factory=dict)
    by_project_id: dict[str, WorkspaceContext] = field(default_factory=dict)

    #: Config of every workspace in conductor.d, hydrated or not (refresh keeps the old
    #: context of one that failed to hydrate this time only while its config is unchanged,
    #: and drops one that was removed).
    configured: dict[str, WorkspaceConfig] = field(default_factory=dict)

    def slugs(self) -> list[str]:
        """Sorted list of workspace slugs known to this tower instance."""
        return sorted(self.by_slug)

    def resolve(
        self,
        *,
        workspace: str | None = None,
        root_uuid: str | None = None,
    ) -> WorkspaceContext:
        """Determine the workspace for this call: the `workspace` argument, else the
        request's `X-Plane-Workspace` header, else an error listing the known slugs.

        The server is one shared process, so nothing about the process (cwd, env,
        a project identifier) says which workspace a caller means. A UUID-based fallback
        (``root_uuid``) would need an API probe per workspace, so it is not tried.
        """
        slug = (workspace or "").strip() or REQUEST_WORKSPACE.get()
        if not slug:
            raise WorkspaceNotResolvedError(
                f"workspace is required over HTTP: pass workspace=… or send the "
                f"X-Plane-Workspace header. known: {self.slugs()}"
            )
        if slug in self.by_slug:
            return self.by_slug[slug]
        raise WorkspaceNotResolvedError(f"workspace={slug!r} not registered. known: {self.slugs()}")


# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------


async def _hydrate_workspace(config: WorkspaceConfig) -> WorkspaceContext:
    """Fetch labels / states / members for one workspace and snapshot in memory."""
    async with PlaneClient(
        config.plane_base_url,
        config.plane_api_key.get_secret_value(),
        config.workspace_slug,
    ) as plane:
        project, labels, states, members = await asyncio.gather(
            plane.get_project(config.project_id),
            plane.list_labels(config.project_id),
            plane.list_states(config.project_id),
            plane.list_project_members(config.project_id),
        )

    ctx = WorkspaceContext(
        config=config,
        project_identifier=str(project.get("identifier") or "").upper(),
        project_name=str(project.get("name") or ""),
    )
    for lbl in labels:
        name = str(lbl.get("name") or "").strip()
        uuid = str(lbl.get("id") or "")
        if name and uuid:
            ctx.label_by_name[name] = uuid
    for state in states:
        name = str(state.get("name") or "")
        group = str(state.get("group") or "")
        uuid = str(state.get("id") or "")
        if uuid:
            if name:
                ctx.state_by_name[name] = uuid
            if group and group not in ctx.state_by_group:
                ctx.state_by_group[group] = uuid  # first state in group wins
    for m in members:
        inner = m.get("member") if isinstance(m.get("member"), dict) else m
        uuid = str(inner.get("id") or "")
        email = str(inner.get("email") or "").strip().lower()
        if uuid and email:
            ctx.member_by_email[email] = uuid
            local = email.split("@", 1)[0]
            ctx.member_by_nickname[local] = uuid

    return ctx


async def build_registry(conductor_dir: Path | str, *, strict: bool = True) -> TowerRegistry:
    """Load every conductor.d/*.yaml and snapshot all Plane constants.

    Hydration runs per-workspace in parallel with `return_exceptions=True`:
    one bad workspace (unreachable Plane, revoked key, transient 5xx) is
    logged and skipped, not allowed to take down the whole tower for every
    other tenant. Raises only if EVERY workspace failed to hydrate, unless
    ``strict`` is False (the refresh loop, which reconciles the result itself).
    """
    workspaces = load_workspaces(Path(conductor_dir))
    # Before any hydration: a failing hydration must not leak a key into its own error text.
    register_workspace_secrets(workspaces.values())
    registry = TowerRegistry()
    ws_list = list(workspaces.values())
    registry.configured = workspaces
    if not ws_list:
        return registry
    results = await asyncio.gather(
        *(_hydrate_workspace(ws) for ws in ws_list),
        return_exceptions=True,
    )
    failures: list[tuple[str, BaseException]] = []
    for ws, result in zip(ws_list, results, strict=True):
        if isinstance(result, BaseException):
            failures.append((ws.workspace_slug, result))
            logger.error(
                "plane-tower: failed to hydrate workspace %r: %s",
                ws.workspace_slug,
                result,
            )
            continue
        ctx = result
        registry.by_slug[ctx.config.workspace_slug] = ctx
        registry.by_project_id[str(ctx.config.project_id)] = ctx
    if not registry.by_slug and failures and strict:
        # Every workspace failed — propagate the first error so the operator
        # sees a real traceback instead of an empty registry that 500s every
        # subsequent tool call.
        slug, exc = failures[0]
        raise TowerError(
            f"plane-tower: every workspace failed to hydrate "
            f"({len(failures)} total); first failure was {slug!r}: {exc}"
        ) from exc
    return registry


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


_REVIEW_MARKER_RE = re.compile(
    # Matches the canonical post_review template:
    #   `<strong>{marker} (iter {N}) — {VERDICT}.</strong>`
    # Verdict group is optional so the regex still matches legacy comments
    # without a verdict suffix; it captures from a controlled enum, so
    # substring noise like "previously APPROVED" inside body_html cannot
    # produce a false positive.
    r"(?P<kind>REVIEW|ARCH_REVIEW)\s*\(iter\s+(?P<iter>\d+)\)"
    r"(?:\s*[—-]\s*(?P<verdict>APPROVED|CHANGES_REQUIRED|BLOCKED))?",
    re.IGNORECASE,
)
_MENTION_TEMPLATE = (
    '<mention-component entity_identifier="{uuid}" entity_name="user_mention"></mention-component>'
)
_MENTION_RE = re.compile(r"<mention-component\b[^>]*>", re.IGNORECASE)


def _initiator_mention(ctx: WorkspaceContext) -> str:
    """Render a Plane `<mention-component>` tag for this workspace's initiator."""
    return _MENTION_TEMPLATE.format(uuid=str(ctx.config.initiator_uuid))


def _role_mention(ctx: WorkspaceContext, role: str) -> str:
    """Resolve a pipeline role (e.g. 'reviewer', 'architect') to its member
    mention component for this workspace. Match is against `prompt_role` of
    the workspace's `agents` list, with any optional `<namespace>:` prefix
    stripped (so `sdlc-agents:reviewer` and `reviewer` both work).

    The special role `'initiator'` resolves to `ctx.config.initiator_uuid` —
    used by startup comments / blocking-question / final-summary handoffs
    where the agent wants to ping the human, not another bot.

    Raises RoleNotFoundError if no agent in this workspace has that role,
    or if the resolved nickname has no member UUID in the cache.
    """
    target = role.strip().rsplit(":", 1)[-1].lower()
    if not target:
        raise RoleNotFoundError("target_role is empty")
    if target == "initiator":
        return _initiator_mention(ctx)
    for agent in ctx.config.agents:
        bare = agent.prompt_role.rsplit(":", 1)[-1].lower()
        if bare == target:
            try:
                uuid = ctx.member_uuid(agent.nickname)
            except TowerError as exc:
                raise RoleNotFoundError(
                    f"workspace {ctx.config.workspace_slug!r}: role {role!r} maps "
                    f"to nickname {agent.nickname!r}, but that member is not in "
                    f"the project member cache. Re-run hydration or add the bot "
                    f"to the project."
                ) from exc
            return _MENTION_TEMPLATE.format(uuid=uuid)
    known = sorted({a.prompt_role.rsplit(":", 1)[-1] for a in ctx.config.agents})
    raise RoleNotFoundError(
        f"workspace {ctx.config.workspace_slug!r}: no agent registered for "
        f"role {role!r}. Known roles: {known}"
    )


def _assert_no_mentions(comment_html: str | None) -> None:
    """Refuse if caller-supplied HTML contains any <mention-component> tag.

    All mentions in tower-posted comments are constructed by the tower from
    structured params (`next_role`, `target_role`) — agents must not embed
    `<mention-component>` themselves, otherwise we lose the self-mention
    defense.
    """
    if comment_html and _MENTION_RE.search(comment_html):
        raise MentionInBodyError(
            "comment_html contains <mention-component>. Mentions are "
            "tower-managed: use `request_handoff(target_role=...)` for "
            "explicit handoffs, or pass `next_role=...` to post_changes / "
            "post_review / mark_phase_complete / mark_spec_approved."
        )


def _ensure_uuid(value: str | UUID, name: str) -> str:
    """Validate that `value` looks like a UUID; return its canonical str form."""
    try:
        return str(UUID(str(value)))
    except (ValueError, AttributeError) as exc:
        raise TowerError(f"{name} is not a valid UUID: {value!r}") from exc


async def _client_for(ctx: WorkspaceContext) -> PlaneClient:
    """Build a fresh PlaneClient for this workspace context (per-call, not singleton — see PR #18)."""
    return PlaneClient(
        ctx.config.plane_base_url,
        ctx.config.plane_api_key.get_secret_value(),
        ctx.config.workspace_slug,
    )


# ---------------------------------------------------------------------------
# MCP server + tools
# ---------------------------------------------------------------------------


mcp = MCPServer("plane-tower")
_REGISTRY: TowerRegistry | None = None


# ---------------------------------------------------------------------------
# Error text for the agent (QSALE-55 FR-1) + redaction
# ---------------------------------------------------------------------------

# Secret values are registered by ``build_registry`` *before* hydration starts, so a
# failing hydration cannot leak a key into its own error text (shared with the runner).
_MAX_BODY = 1000


class _RedactFilter(logging.Filter):
    """Redact secrets from log message and traceback text of the tower logger."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = redact(record.getMessage())
        record.args = ()
        if record.exc_info:
            import traceback

            record.exc_text = redact("".join(traceback.format_exception(*record.exc_info)))
            record.exc_info = None
        return True


logger.addFilter(_RedactFilter())


def _agent_error_text(op: str, exc: BaseException) -> str:
    """The text an agent sees for a failed tool call: operation, type, status, cause.

    The one formatter of tower's errors. Never empty, always starting with one of
    :data:`TOWER_ERROR_PREFIXES` (the runner tells tower's answer from a call that never got
    one by it). A ``ToolError`` a tool raised keeps its own text (redacted) behind
    ``tower_error:``. ``outcome_unknown`` is appended to an ambiguous failure of a *write*
    (transport error, 5xx, deadline, exhausted 429 budget): Plane may have committed it.
    """
    if isinstance(exc, ToolError):
        text = redact(str(exc)) if secrets_registered() else str(exc)
        return text if text.startswith(TOWER_ERROR_PREFIXES) else f"tower_error: {text}"
    if isinstance(exc, PlaneAPIError):
        body = diagnostic_text(str(exc.message), _MAX_BODY) or "(empty body)"
        text = f"plane_error: op={op} status={exc.status_code} path={exc.url or '-'} body={body}"
        write = (exc.method or "").upper() not in {"", "GET", "HEAD"}
        if write and (exc.is_transient):
            text += (
                f" {OUTCOME_UNKNOWN}: the comment/record may have been created — "
                "list_comments / read the artifact before retrying"
            )
        return text
    return f"internal_error: op={op} {type(exc).__name__}: {diagnostic_text(str(exc), _MAX_BODY)}"


# Call log: one JSON line per tool invocation, written to
# $LOG_DIR/tower-<pid>.jsonl. Enabled by env `TOWER_CALL_LOG=1`. Off by
# default. Used to diagnose «agent silently hung» — claude --print discards
# child MCP server stderr, so without a sidecar log we can't tell which tool
# call was in-flight at the time of a hang.
_CALL_LOG_ON = os.environ.get("TOWER_CALL_LOG", "").strip().lower() in {"1", "true", "yes", "on"}
_log_fh: Any = None
if _CALL_LOG_ON:
    _log_path = (
        Path(os.environ.get("LOG_DIR", "/var/log/plane-conductor")) / f"tower-{os.getpid()}.jsonl"
    )
    _log_path.parent.mkdir(parents=True, exist_ok=True)
    _log_fh = open(_log_path, "a", buffering=1, encoding="utf-8")  # noqa: SIM115  (long-lived handle for process lifetime)


def _emit(**event: Any) -> None:
    """Append a single JSON-line event to the tower call log (no-op when disabled)."""
    if _log_fh is None:
        return
    with contextlib.suppress(Exception):
        _log_fh.write(json.dumps(event, default=str) + "\n")


_F = TypeVar("_F", bound=Callable[..., Any])
_orig_tool = mcp.tool


def _wrapped_tool(*a: Any, **kw: Any) -> Callable[[_F], _F]:
    """Shim around ``mcp.tool``: every tool converts any exception into a readable ``ToolError``.

    Always on (it used to be gated by ``TOWER_CALL_LOG``); only the JSONL logging stays gated.
    """
    register = _orig_tool(*a, **kw)

    def wrap(fn: _F) -> _F:
        """Decorator returned by the shimmed ``mcp.tool`` — wraps ``fn`` in ``inner`` then registers it."""

        @wraps(fn)
        async def inner(*args: Any, **kwargs: Any) -> Any:
            """Timed wrapper: log start/end, map any failure to ``ToolError`` with a real message."""
            t0 = time.monotonic()
            _emit(event="start", tool=fn.__name__, args=sorted(kwargs))
            try:
                result = await fn(*args, **kwargs)
            except Exception as exc:
                _emit(
                    event="error",
                    tool=fn.__name__,
                    ms=int((time.monotonic() - t0) * 1000),
                    exc=type(exc).__name__,
                    msg=diagnostic_text(str(exc), 300),
                )
                if isinstance(exc, ToolError):
                    # Tower's text on the exception itself: a new ToolError would lose the
                    # subtype callers catch (LabelNotFoundError, DuplicateSubIssueError …), and
                    # the subtypes take their own constructor arguments, so it cannot be rebuilt
                    exc.args = (_agent_error_text(fn.__name__, exc),)
                    raise
                logger.error(
                    "tower tool %s failed: %s",
                    fn.__name__,
                    type(exc).__name__,
                    exc_info=True,
                )
                raise ToolError(_agent_error_text(fn.__name__, exc)) from None
            size = len(json.dumps(result, default=str)) if isinstance(result, dict | list) else 0
            _emit(
                event="end",
                tool=fn.__name__,
                ms=int((time.monotonic() - t0) * 1000),
                size=size,
            )
            return result

        return cast("_F", register(inner))

    return wrap


mcp.tool = _wrapped_tool  # type: ignore[method-assign]


def _registry() -> TowerRegistry:
    """Return the process-wide TowerRegistry, raising if `main()` has not run yet."""
    global _REGISTRY
    if _REGISTRY is None:
        raise TowerError("plane-tower registry is not initialised; call main()")
    return _REGISTRY


# ----- pickup_issue --------------------------------------------------------


@mcp.tool()
async def pickup_issue(
    issue_uuid: str,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Resolve an issue by UUID — the first call of a run, with the spawn `issue_uuid`.

    The spawn issue is the one you were mentioned on, usually an upstream artifact and
    not your own. Your own sub-issue is the `sub_issues` entry with your role key; none →
    `create_sub_issue`.

    Returns the work item's fields, the resolved workspace slug, the route of its
    root (`root_uuid`, `route`, `route_conflict`) and `sub_issues`: every direct child of
    the root as `{role, id, name, updated_at}`. `role` is the role key (`spec`, `backend`, …),
    `null` for a child without a pipeline role's `artifact:*` label. The same role twice is a duplicate:
    do not pick one, report the UUIDs on the root and stop.
    """
    ctx = _registry().resolve(workspace=workspace)
    async with await _client_for(ctx) as plane:
        issue = await plane.get_issue(ctx.config.project_id, issue_uuid)
        route = await _root_context(plane, ctx, issue)
    return {
        **route,
        "id": issue.get("id"),
        "name": issue.get("name"),
        "sequence_id": issue.get("sequence_id"),
        "project_id": str(ctx.config.project_id),
        "project_identifier": ctx.project_identifier,
        "workspace_slug": ctx.config.workspace_slug,
        "url": f"{ctx.config.plane_base_url}/{ctx.config.workspace_slug}/projects/"
        f"{ctx.config.project_id}/issues/{issue.get('id')}/",
        "parent": issue.get("parent"),
        "labels": issue.get("labels") or [],
        "state": issue.get("state"),
    }


# ----- find_artifact_by_label / list_sub_issues ----------------------------


_IDENTIFIER_RE = re.compile(r"^([A-Z][A-Z0-9]*)-(\d+)$")


@mcp.tool()
async def retrieve_work_item_by_identifier(
    identifier: str,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Resolve a human-readable identifier `<PROJECT_IDENTIFIER>-<N>` to its UUID.

    Counterpart to `pickup_issue` for interactive use — when the operator
    has only the canonical identifier (e.g. from a Plane browse URL or a
    comment reference) and no UUID. SDLC-pipeline agents already receive
    UUIDs via the spawn prompt and should keep using `pickup_issue`.

    Args:
      identifier: full identifier like `"COINEX-72"` (case-insensitive
        prefix). Must match `^[A-Z][A-Z0-9]*-\\d+$`.
      workspace: workspace slug. Optional only when the request carries
        the `X-Plane-Workspace` header; otherwise required.

    Returns the same shape as `pickup_issue` plus a canonical
    `identifier` field. Raises `ValueError` on a malformed identifier or
    when no work item with that sequence exists in the resolved project.
    """
    cleaned = identifier.strip().upper()
    m = _IDENTIFIER_RE.match(cleaned)
    if not m:
        raise TowerError(
            f"identifier {identifier!r} must match '<PROJECT_IDENTIFIER>-<N>' (e.g. 'COINEX-72')"
        )
    project_identifier, seq_str = m.group(1), m.group(2)
    sequence_id = int(seq_str)

    ctx = _registry().resolve(workspace=workspace)
    if ctx.project_identifier != project_identifier:
        raise TowerError(
            f"identifier {cleaned} does not belong to workspace {ctx.config.workspace_slug!r} "
            f"(its project is {ctx.project_identifier!r})"
        )
    async with await _client_for(ctx) as plane:
        issue = await plane.retrieve_issue_by_sequence_id(ctx.config.project_id, sequence_id)
        if issue is None:
            raise TowerError(
                f"work item {cleaned} not found in workspace {ctx.config.workspace_slug!r}"
            )
        route = await _root_context(plane, ctx, issue)
    return {
        **route,
        "id": issue.get("id"),
        "sequence_id": issue.get("sequence_id"),
        "identifier": f"{ctx.project_identifier}-{issue.get('sequence_id')}",
        "name": issue.get("name"),
        "project_id": str(ctx.config.project_id),
        "project_identifier": ctx.project_identifier,
        "workspace_slug": ctx.config.workspace_slug,
        "url": f"{ctx.config.plane_base_url}/{ctx.config.workspace_slug}/projects/"
        f"{ctx.config.project_id}/issues/{issue.get('id')}/",
        "parent": issue.get("parent"),
        "labels": issue.get("labels") or [],
        "state": issue.get("state"),
    }


@mcp.tool()
async def find_artifact_by_label(
    role: str,
    root_uuid: str,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Find the sub-issue with `artifact:<role>` label among root's children.

    Enforces the one-sub-per-role-per-root invariant: returns
    `{found: 1, sub_issue: {...}}` on a unique match, `{found: 0, sub_issue: null}`
    when the upstream artifact does not exist yet, and **raises** on duplicates.
    """
    ctx = _registry().resolve(workspace=workspace)
    label_uuid = ctx.artifact_label_uuid(role)
    root_uuid = _ensure_uuid(root_uuid, "root_uuid")
    async with await _client_for(ctx) as plane:
        items = await plane.list_issues(ctx.config.project_id)
    matched = [
        i
        for i in items
        if str(i.get("parent") or "") == root_uuid and label_uuid in (i.get("labels") or [])
    ]
    if len(matched) > 1:
        uuids = [str(i.get("id")) for i in matched]
        raise DuplicateSubIssueError(
            f"workspace {ctx.config.workspace_slug!r}: {len(matched)} sub-issues "
            f"under root {root_uuid} have label {PIPELINE_ROLES[role].label}. "
            f"Fatal consistency violation. UUIDs: {uuids}. "
            f"Initiator must merge manually before re-triggering."
        )
    sub = matched[0] if matched else None
    return {
        "found": len(matched),
        "sub_issue": _summarize_issue(sub) if sub else None,
    }


@mcp.tool()
async def list_sub_issues(
    root_uuid: str,
    *,
    workspace: str | None = None,
) -> list[dict[str, Any]]:
    """Return every direct child of root, regardless of label.

    `pickup_issue` already returns this list (role, id, name, updated_at) — call this one
    to re-read it later in the run, or for `state` and `created_at`.
    """
    ctx = _registry().resolve(workspace=workspace)
    root_uuid = _ensure_uuid(root_uuid, "root_uuid")
    async with await _client_for(ctx) as plane:
        children = await _children_of(plane, ctx, root_uuid)
    return [_summarize_issue(c) for c in children]


@mcp.tool()
async def finalize_done(
    root_uuid: str,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Close a finished task: move the root and every direct sub-issue to the Done state.

    plane-api.md §6.12. The initiator's (or Tron's, on the initiator's request) final
    action after acceptance — pipeline agents never call it. Refuses a non-root issue
    (one with a parent). Idempotent: items already in the Done state are left untouched
    and reported under `already_done`.
    """
    ctx = _registry().resolve(workspace=workspace)
    root_uuid = _ensure_uuid(root_uuid, "root_uuid")
    done = ctx.state_by_group.get("completed")
    if not done:
        raise TowerError(
            f"workspace {ctx.config.workspace_slug!r}: no state in group 'completed' — "
            f"cannot close. Known groups: {sorted(ctx.state_by_group)}"
        )
    async with await _client_for(ctx) as plane:
        root = await plane.get_issue(ctx.config.project_id, root_uuid)
        if root.get("parent"):
            raise TowerError(
                f"{root_uuid} has parent {root.get('parent')} — finalize_done closes a root, "
                f"pass the root issue"
            )
        items = await plane.list_issues(ctx.config.project_id)
        children = [i for i in items if str(i.get("parent") or "") == root_uuid]
        closed: list[str] = []
        already: list[str] = []
        # Children first: a root shown Done while a child is still open would be a lie.
        for item in [*children, root]:
            item_id = str(item.get("id"))
            if str(item.get("state") or "") == done:
                already.append(item_id)
                continue
            await plane.update_issue(ctx.config.project_id, item_id, {"state": done})
            closed.append(item_id)
        # No lock against a concurrent create_sub_issue (finalize runs after acceptance, when no
        # agent is active); a re-read afterwards turns that race into a loud error, not a silent lie.
        after = await plane.list_issues(ctx.config.project_id)
    still_open = [
        str(i.get("id"))
        for i in after
        if str(i.get("parent") or "") == root_uuid and str(i.get("state") or "") != done
    ]
    if still_open:
        raise TowerError(
            f"root {root_uuid} closed, but sub-issues opened meanwhile are not Done: {still_open}. "
            f"Re-run finalize_done."
        )
    return {"root": root_uuid, "state": done, "closed": closed, "already_done": already}


# ----- pipeline route ------------------------------------------------------


async def _label_names(plane: PlaneClient, ctx: WorkspaceContext) -> dict[str, str]:
    """`{label uuid: name}` of the project's labels, read from Plane on every call.

    Not the boot-time `ctx.label_by_name` cache: a route or artifact label created or
    renamed after the tower started must count at once.
    """
    labels = await plane.list_labels(ctx.config.project_id)
    return {str(lbl.get("id")): str(lbl.get("name") or "") for lbl in labels}


def _pipeline_labels(names: dict[str, str]) -> dict[str, str]:
    """`{label uuid: route}` of the `pipeline:*` labels among `names`."""
    return {
        uuid: name[len(PIPELINE_LABEL_PREFIX) :]
        for uuid, name in names.items()
        if name.startswith(PIPELINE_LABEL_PREFIX)
    }


async def _root_context(
    plane: PlaneClient, ctx: WorkspaceContext, issue: dict[str, Any]
) -> dict[str, Any]:
    """Route and sub-issues of the root of `issue` (itself when it has no parent).

    The root is found by following `parent` to the top (the pipeline keeps two levels, a
    deeper tree made by hand in Plane still resolves; a cycle raises).
    `route` is the one `pipeline:*` label on the root, without the prefix, or None.
    Two or more → `route` None and `route_conflict` lists them: the initiator picks one.
    `sub_issues` has one entry per artifact label of a child, so a child labelled by hand
    with two roles hides neither.
    """
    root, seen = issue, {str(issue.get("id"))}
    while root.get("parent"):
        parent = str(root.get("parent"))
        if parent in seen:
            raise TowerError(f"parent cycle at {parent} — fix the hierarchy in Plane")
        seen.add(parent)
        root = await plane.get_issue(ctx.config.project_id, parent)
    names = await _label_names(plane, ctx)
    pipeline = _pipeline_labels(names)
    routes = sorted({pipeline[str(u)] for u in root.get("labels") or [] if str(u) in pipeline})
    root_uuid = str(root.get("id"))
    role_by_name = {role.label: key for key, role in PIPELINE_ROLES.items()}
    sub_issues: list[dict[str, Any]] = []
    for child in await _children_of(plane, ctx, root_uuid):
        labels = [names.get(str(u), "") for u in child.get("labels") or []]
        roles: list[str | None] = [role_by_name[n] for n in labels if n in role_by_name]
        sub_issues += [
            {
                "role": role,
                "id": child.get("id"),
                "name": child.get("name"),
                "updated_at": child.get("updated_at"),
            }
            for role in roles or [None]
        ]
    return {
        "root_uuid": root_uuid,
        "route": routes[0] if len(routes) == 1 else None,
        "route_conflict": routes if len(routes) > 1 else [],
        "sub_issues": sub_issues,
    }


@mcp.tool()
async def set_pipeline_route(
    root_uuid: str,
    route: PipelineRoute | None,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Set the route of a root issue: its one `pipeline:<route>` label (plane-api.md §6.13b).

    `route` replaces any other `pipeline:*` label on the root; None removes them all. Every
    other label stays. Refuses a sub-issue. Idempotent: labels already as asked → no write,
    `changed: False`; so after an ambiguous write, call it again — it re-reads the root first.

    The write replaces the whole label list (Plane has no add-one-label call): a label someone
    adds in the Plane UI between this read and the write is lost. Route writers are the
    business-analyst (once per root) and Tron at filing time, so the window is accepted.
    """
    ctx = _registry().resolve(workspace=workspace)
    root_uuid = _ensure_uuid(root_uuid, "root_uuid")
    async with await _client_for(ctx) as plane:
        root = await plane.get_issue(ctx.config.project_id, root_uuid)
        if root.get("parent"):
            raise TowerError(
                f"{root_uuid} has parent {root.get('parent')} — the route goes on the root, "
                f"pass the root issue"
            )
        pipeline = _pipeline_labels(await _label_names(plane, ctx))
        wanted: list[str] = []
        if route is not None:
            wanted = [u for u, r in pipeline.items() if r == route][:1]
            if not wanted:
                raise LabelNotFoundError(
                    f"workspace {ctx.config.workspace_slug!r}: no label "
                    f"{PIPELINE_LABEL_PREFIX}{route} in the project — run `plane-conductor setup`"
                )
        current = [str(u) for u in root.get("labels") or []]
        target = [u for u in current if u not in pipeline] + wanted
        if set(target) == set(current):
            return {"root_uuid": root_uuid, "route": route, "changed": False, "labels": current}
        updated = await plane.update_issue(ctx.config.project_id, root_uuid, {"labels": target})
    got = {str(u) for u in updated.get("labels") or []}
    if got != set(target):
        raise TowerError(
            f"root {root_uuid}: Plane returned labels {sorted(got)}, expected {sorted(target)} — "
            f"call set_pipeline_route again"
        )
    return {"root_uuid": root_uuid, "route": route, "changed": True, "labels": target}


async def _children_of(
    plane: PlaneClient, ctx: WorkspaceContext, root_uuid: str
) -> list[dict[str, Any]]:
    """Direct children of `root_uuid`, oldest first (Plane has no `parent` filter)."""
    items = await plane.list_issues(ctx.config.project_id)
    children = [i for i in items if str(i.get("parent") or "") == root_uuid]
    children.sort(key=lambda i: i.get("sequence_id") or 0)
    return children


def _summarize_issue(item: dict[str, Any]) -> dict[str, Any]:
    """Project a Plane issue dict onto the small surface the tower exposes to agents."""
    return {
        "id": item.get("id"),
        "sequence_id": item.get("sequence_id"),
        "name": item.get("name"),
        "parent": item.get("parent"),
        "labels": item.get("labels") or [],
        "state": item.get("state"),
        "created_at": item.get("created_at"),
        "updated_at": item.get("updated_at"),
    }


# ----- create_root_issue ---------------------------------------------------


@mcp.tool()
async def create_root_issue(
    name: str,
    *,
    description_html: str = "",
    labels: list[str] | None = None,
    assignee_nicknames: list[str] | None = None,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Create a top-level (parent-less) issue in the workspace's project.

    Counterpart to `create_sub_issue` — for filing brand-new work that the
    SDLC pipeline will then sub-issue into. Used by the project-manager
    (Tron) DELEGATE route to file new tasks without leaving the chat.

    Args:
      name: issue title.
      description_html: optional initial description (HTML allowed).
      labels: list of symbolic label names to apply (e.g.
        `["pipeline:doc-only"]`). Resolved against the workspace label
        cache; raises `LabelNotFoundError` if any name is unknown.
      assignee_nicknames: list of member nicknames (or emails). Resolved
        against the workspace member cache; raises `TowerError` if any is
        unknown.
      workspace: workspace slug; when omitted, the request's
        `X-Plane-Workspace` header, else an error listing the known slugs.

    Trusts Plane's create-response: if `created["labels"]` is missing the
    requested UUIDs, raises `UnlabelledSubIssueError` without a re-read.
    Plane returns the full record on POST.

    Returns `{id, sequence_id, identifier, name, labels, ...}` where
    `identifier` is the canonical `<PROJECT_IDENTIFIER>-<N>` form.
    """
    ctx = _registry().resolve(workspace=workspace)
    label_uuids = [ctx.label_uuid(lbl) for lbl in (labels or [])]
    assignee_uuids = [ctx.member_uuid(n) for n in (assignee_nicknames or [])]

    async with await _client_for(ctx) as plane:
        created = await plane.create_issue(
            ctx.config.project_id,
            name=name,
            description_html=description_html or None,
            labels=label_uuids or None,
            assignees=assignee_uuids or None,
        )
    new_id = str(created.get("id") or "")
    if not new_id:
        raise TowerError("Plane returned no id for the created root issue")
    if label_uuids:
        got = created.get("labels") or []
        missing = [u for u in label_uuids if u not in got]
        if missing:
            raise UnlabelledSubIssueError(
                f"created root issue {new_id} has labels={got} on POST "
                f"response — expected {label_uuids}. Plane silently dropped "
                f"one or more labels (likely a UUID typo). Manual intervention "
                f"required."
            )

    seq = created.get("sequence_id")
    identifier = f"{ctx.project_identifier}-{seq}" if ctx.project_identifier and seq else None
    return {
        **_summarize_issue(created),
        "identifier": identifier,
        "workspace_slug": ctx.config.workspace_slug,
    }


# ----- create_sub_issue ----------------------------------------------------


# Per-(workspace, root, role) locks to serialize the list+create span within
# one tower process. Plane has no server-side unique constraint on
# (parent, label), so two concurrent `create_sub_issue` calls for the same
# (root, role) would otherwise both pass the duplicate-check and both create
# a sub-issue. The lock closes the TOCTOU window for the deployment shape we
# actually run (one tower process per host); cross-process safety would
# require server-side enforcement, which is outside our control.
_create_sub_issue_locks: dict[tuple[str, str, str], asyncio.Lock] = {}


def _create_lock_for(workspace_slug: str, root_uuid: str, role: str) -> asyncio.Lock:
    """Get or create the asyncio.Lock serialising create_sub_issue for this (workspace, root, role)."""
    key = (workspace_slug, root_uuid, role)
    lock = _create_sub_issue_locks.get(key)
    if lock is None:
        # asyncio.Lock() construction is sync and dict.setdefault is atomic
        # under the GIL → safe without an outer guard. The first concurrent
        # creator wins; losers reuse its lock.
        lock = _create_sub_issue_locks.setdefault(key, asyncio.Lock())
    return lock


@mcp.tool()
async def create_sub_issue(
    role: str,
    root_uuid: str,
    *,
    description_html: str = "",
    nickname: str | None = None,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Create the role's sub-issue under root with the right label + assignee.

    Enforces:
      - one-sub-per-role: refuses if a sub-issue with the same artifact label
        already exists under this root (use `find_artifact_by_label` /
        re-entry update path instead). Serialized within this process by a
        per-(workspace, root, role) asyncio lock so two concurrent calls
        cannot both pass the duplicate-check and both create.
      - label-non-empty: resolves the artifact label UUID at call time;
        refuses if the workspace has no such label.
      - post-create assert: checks `created["labels"]` from the POST response
        and fails loudly if Plane silently dropped the labels list (UUID typo).
      - title shape: `<Role>: <root_name> (<PROJECT_IDENTIFIER>-<N>)` per
        plane-api.md §6.5.

    Returns `{id, name, labels, ...}` of the new sub-issue.
    """
    ctx = _registry().resolve(workspace=workspace)
    label_uuid = ctx.artifact_label_uuid(role)
    root_uuid = _ensure_uuid(root_uuid, "root_uuid")

    lock = _create_lock_for(ctx.config.workspace_slug, root_uuid, role)
    async with lock, await _client_for(ctx) as plane:
        # Resolve root for title + name (also used by the name-fallback check).
        root = await plane.get_issue(ctx.config.project_id, root_uuid)
        root_name = str(root.get("name") or "").strip()
        seq = root.get("sequence_id")
        identifier = (
            f"{ctx.project_identifier}-{seq}" if ctx.project_identifier and seq else f"{seq}"
        )
        title = f"{_role_display(role)}: {root_name} ({identifier})"

        # Pre-condition: no duplicate. Two-layer check.
        #   (1) label match — the intended invariant: a sub-issue carrying
        #       artifact:<role> already exists under this root.
        #   (2) name match — fallback for label-loss incidents (label dropped
        #       by Plane after create, or stripped by a later workflow). We
        #       observed in 2026-05 that two SPEC sub-issues (COINEX-48/50)
        #       were created under the same root with empty `labels: []` after
        #       a successful create — the cause was not pinned down, but the
        #       name pattern always survives, so we use it as a second net.
        items = await plane.list_issues(ctx.config.project_id)
        existing = [
            i
            for i in items
            if str(i.get("parent") or "") == root_uuid
            and (label_uuid in (i.get("labels") or []) or str(i.get("name") or "").strip() == title)
        ]
        if existing:
            uuids = [str(i.get("id")) for i in existing]
            raise DuplicateSubIssueError(
                f"workspace {ctx.config.workspace_slug!r}: a sub-issue for "
                f"role {role!r} already exists under root {root_uuid} "
                f"({uuids}). Use re-entry path: read the existing artifact "
                f"and update its description, do not create a second one."
            )

        # Resolve assignee (the bot for this role/nickname).
        assignees: list[str] = []
        if nickname:
            assignees.append(ctx.member_uuid(nickname))

        created = await plane.create_issue(
            ctx.config.project_id,
            name=title,
            parent=root_uuid,
            # Plane's serializer rejects an empty string ("Invalid HTML passed"); a blank
            # description is a valid call (QSALE-55 FR-1), so send an empty paragraph.
            description_html=description_html if description_html.strip() else "<p></p>",
            labels=[label_uuid],
            assignees=assignees,
        )
    # Trust Plane's create-response: it returns the full record with labels.
    sub_id = str(created.get("id") or "")
    if not sub_id:
        raise TowerError("Plane returned no id for the created sub-issue")
    labels = created.get("labels") or []
    if label_uuid not in labels:
        raise UnlabelledSubIssueError(
            f"created sub-issue {sub_id} has labels={labels} on POST "
            f"response — expected {label_uuid}. Plane silently dropped the "
            f"labels list (likely a UUID typo). The sub-issue exists but is "
            f"unlabelled and will break find_artifact_by_label re-entry. "
            f"Manual intervention required."
        )

    return _summarize_issue(created)


def _role_display(role: str) -> str:
    """Canonical display name for a role (e.g. `api-tests` → `API Tests`)."""
    spec = PIPELINE_ROLES.get(role)
    return spec.display if spec else role.replace("-", " ").title()


# ----- read_artifact -------------------------------------------------------

# Plane stores description/comments as `description_html` / `comment_html`. The
# editor (BlockNote/TipTap) emits valid but markup-heavy HTML: every <p> carries
# class/style attributes, lists are nested deep, etc. For a real SPEC this means
# the raw HTML is roughly 30 % larger than the underlying text — and on a
# 100 KB-class document that pushes the MCP tool-result over Claude Code's
# token cap, which is the failure mode the next two helpers exist to defuse.

_MD_HEADING_RE = re.compile(r"<h([1-6])\b[^>]*>(.*?)</h\1>", re.IGNORECASE | re.DOTALL)
_MD_BOLD_RE = re.compile(r"<(?:strong|b)\b[^>]*>(.*?)</(?:strong|b)>", re.IGNORECASE | re.DOTALL)
_MD_EM_RE = re.compile(r"<(?:em|i)\b[^>]*>(.*?)</(?:em|i)>", re.IGNORECASE | re.DOTALL)
_MD_PRE_RE = re.compile(
    r"<pre\b[^>]*>\s*<code\b[^>]*>(.*?)</code>\s*</pre>", re.IGNORECASE | re.DOTALL
)
_MD_CODE_RE = re.compile(r"<code\b[^>]*>(.*?)</code>", re.IGNORECASE | re.DOTALL)
_MD_LINK_RE = re.compile(r'<a\b[^>]*href="([^"]*)"[^>]*>(.*?)</a>', re.IGNORECASE | re.DOTALL)
_MD_LI_RE = re.compile(r"<li\b[^>]*>(.*?)</li>", re.IGNORECASE | re.DOTALL)
_MD_BR_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_MD_BLOCK_END_RE = re.compile(
    r"</(?:p|div|h[1-6]|li|tr|pre|blockquote|ul|ol|table|thead|tbody)>", re.IGNORECASE
)
_MD_STRIP_TAGS_RE = re.compile(r"<[^>]+>")


def _strip_inline_tags(s: str) -> str:
    """Drop any `<...>` HTML tag and surrounding whitespace from a snippet of text."""
    return _MD_STRIP_TAGS_RE.sub("", s).strip()


def html_to_markdown(html_text: str) -> str:
    """Convert Plane's editor HTML to a compact Markdown-ish string.

    Goal is token reduction without losing structure: headings stay as `#`,
    lists as `- `, code as fenced/inline, links as `[text](url)`, emphasis as
    `**`/`*`. This is NOT a general-purpose HTML-to-Markdown — it is sized for
    the subset Plane emits (BlockNote/TipTap output: p, h1-h6, strong/b, em/i,
    code, pre>code, a, ul/ol/li, br, simple tables). Adequate fidelity for an
    agent's reasoning pass.

    Empty input returns "" (callers can rely on bool-checks).
    """
    if not html_text:
        return ""
    s = html_text
    s = _MD_PRE_RE.sub(
        lambda m: "\n```\n" + html.unescape(_strip_inline_tags(m.group(1))) + "\n```\n", s
    )
    s = _MD_CODE_RE.sub(lambda m: "`" + html.unescape(_strip_inline_tags(m.group(1))) + "`", s)
    s = _MD_HEADING_RE.sub(
        lambda m: "\n" + "#" * int(m.group(1)) + " " + _strip_inline_tags(m.group(2)) + "\n", s
    )
    s = _MD_BOLD_RE.sub(lambda m: "**" + _strip_inline_tags(m.group(1)) + "**", s)
    s = _MD_EM_RE.sub(lambda m: "*" + _strip_inline_tags(m.group(1)) + "*", s)
    s = _MD_LINK_RE.sub(lambda m: "[" + _strip_inline_tags(m.group(2)) + "](" + m.group(1) + ")", s)
    s = _MD_LI_RE.sub(lambda m: "- " + _strip_inline_tags(m.group(1)) + "\n", s)
    s = _MD_BR_RE.sub("\n", s)
    s = _MD_BLOCK_END_RE.sub("\n", s)
    s = _MD_STRIP_TAGS_RE.sub("", s)
    s = html.unescape(s)
    s = re.sub(r"\n{3,}", "\n\n", s)
    s = re.sub(r"[ \t]+\n", "\n", s)
    s = re.sub(r"\n[ \t]+", "\n", s)
    return s.strip()


@mcp.tool()
async def read_artifact(
    sub_uuid: str,
    *,
    description_format: str = "markdown",
    description_offset: int = 0,
    description_limit: int | None = None,
    comments_limit: int = 5,
    comments_offset: int = 0,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Return a sub-issue's description + a slice of its comments.

    An upstream artifact (another role's) is its description: read it with
    `comments_limit=0`. Comments are for your own sub-issue, a review thread, or a
    marker you look for (`SPEC_APPROVED`, CHANGES) — `list_comments` reads them without
    re-sending the description.

    `description_format`:
      - `'markdown'` (default) — HTML stripped to Markdown; typically ~70 % of
        the raw size. **This is what you want for reading SPEC/REQUIREMENTS/etc.**
      - `'html'` — raw `description_html` from Plane, full markup. Only use if
        you genuinely need the HTML (e.g. relaying it back into Plane verbatim).
        Risk: a bloated SPEC's HTML can exceed Claude Code's MCP tool-result
        token cap and silently hang the agent.

    Description pagination (`description_offset` / `description_limit`):
      Slice of the (Markdown- or HTML-) rendered description in CHARACTERS,
      counted on the converted body — i.e. align with `description_size_chars`,
      not with the raw HTML. Default `description_limit=None` returns the
      whole document (back-compat with pre-pagination callers). When a SPEC
      exceeds the soft cap (`description_size_warning=True`) the caller can
      walk it in chunks: pass `description_limit=40_000`, then re-call with
      `description_offset += description_returned_chars` while
      `description_has_more` is `True`. Chunk boundaries are NOT structural —
      a chunk can split a heading/table mid-line; that is the caller's
      problem to reassemble.

    Comments are returned newest-first (`comments_order='desc'`), sliced
    `[comments_offset : comments_offset + comments_limit]`. `comments_limit=0`
    means «no comments»; pass a large number to fetch all. The default of
    5 is sized for re-entry / latest-verdict detection — most pipeline comment
    history is heartbeat noise («@nick picking up», «exited 143»). Agents
    that need older context paginate via `comments_offset`; agents that need
    structured verdict parsing should use the dedicated tools (`mark_spec_approved`,
    `post_review`'s prior-comment scan) which already filter internally.

    Response carries `total_comments`, `comments_returned`, `comments_offset`,
    `has_more_comments` so the caller can decide whether to page back, plus
    `description_size_chars` (full size of the rendered description, NOT the
    returned slice), `description_offset`, `description_returned_chars`,
    `description_has_more`, `description_soft_limit_chars`,
    `description_size_warning` (cf. `DESCRIPTION_SOFT_LIMIT_CHARS`) — the
    same conciseness signal `update_sub_issue_description` returns.
    """
    if description_format not in {"markdown", "html"}:
        raise TowerError(
            f"description_format must be 'markdown' or 'html', got {description_format!r}"
        )
    if comments_limit < 0 or comments_offset < 0:
        raise TowerError("comments_limit and comments_offset must be non-negative")
    if description_offset < 0:
        raise TowerError("description_offset must be non-negative")
    if description_limit is not None and description_limit < 0:
        raise TowerError("description_limit must be non-negative or None")

    ctx = _registry().resolve(workspace=workspace)
    sub_uuid = _ensure_uuid(sub_uuid, "sub_uuid")
    async with await _client_for(ctx) as plane:
        sub, comments = await asyncio.gather(
            plane.get_issue(ctx.config.project_id, sub_uuid),
            plane.list_issue_comments(ctx.config.project_id, sub_uuid),
        )

    raw_description = sub.get("description_html") or ""
    if description_format == "markdown":
        full_description = html_to_markdown(raw_description)
    else:
        full_description = raw_description

    desc_size = len(full_description)
    if description_limit is None:
        description = full_description[description_offset:]
    else:
        description = full_description[description_offset : description_offset + description_limit]
    description_has_more = description_offset + len(description) < desc_size

    comments_sorted = sorted(comments, key=lambda c: c.get("created_at") or "", reverse=True)
    total = len(comments_sorted)
    sliced = comments_sorted[comments_offset : comments_offset + comments_limit]
    has_more = comments_offset + len(sliced) < total

    def _comment_text(c: dict[str, Any]) -> str:
        """Return the comment body in the format requested by the caller (markdown or raw HTML)."""
        raw = c.get("comment_html") or ""
        return html_to_markdown(raw) if description_format == "markdown" else raw

    return {
        "id": sub.get("id"),
        "name": sub.get("name"),
        "description": description,
        "description_format": description_format,
        "description_size_chars": desc_size,
        "description_offset": description_offset,
        "description_returned_chars": len(description),
        "description_has_more": description_has_more,
        "description_soft_limit_chars": DESCRIPTION_SOFT_LIMIT_CHARS,
        "description_size_warning": desc_size > DESCRIPTION_SOFT_LIMIT_CHARS,
        "labels": sub.get("labels") or [],
        "state": sub.get("state"),
        "updated_at": sub.get("updated_at"),
        "comments": [
            {
                "id": c.get("id"),
                "comment": _comment_text(c),
                "actor": c.get("actor") or c.get("created_by"),
                "created_at": c.get("created_at"),
                "updated_at": c.get("updated_at"),
            }
            for c in sliced
        ],
        "comments_order": "desc",
        "comments_offset": comments_offset,
        "comments_returned": len(sliced),
        "total_comments": total,
        "has_more_comments": has_more,
    }


# ----- list_comments -------------------------------------------------------


@mcp.tool()
async def list_comments(
    sub_uuid: str,
    *,
    limit: int = 50,
    offset: int = 0,
    description_format: str = "markdown",
    workspace: str | None = None,
) -> dict[str, Any]:
    """Return a sub-issue's comments without re-fetching its (possibly huge)
    description.

    Pagination shape mirrors `read_artifact`: newest-first
    (`order='desc'`), sliced `[offset : offset + limit]`. Default
    `limit=50` covers most iter_n-counting / re-entry-scan use cases in
    one call; bump higher for full audits.

    `description_format` controls whether comments come back as Markdown
    (stripped via `html_to_markdown`, default) or raw HTML.

    Use this when you've already called `read_artifact` once for the
    description and now need older comments — re-calling `read_artifact`
    with a larger `comments_limit` re-pulls the description (often 50 KB+).
    """
    if limit < 0 or offset < 0:
        raise TowerError("limit and offset must be non-negative")
    if description_format not in {"markdown", "html"}:
        raise TowerError(
            f"description_format must be 'markdown' or 'html', got {description_format!r}"
        )
    ctx = _registry().resolve(workspace=workspace)
    sub_uuid = _ensure_uuid(sub_uuid, "sub_uuid")
    async with await _client_for(ctx) as plane:
        comments = await plane.list_issue_comments(ctx.config.project_id, sub_uuid)

    comments_sorted = sorted(comments, key=lambda c: c.get("created_at") or "", reverse=True)
    total = len(comments_sorted)
    sliced = comments_sorted[offset : offset + limit]
    has_more = offset + len(sliced) < total

    def _comment_text(c: dict[str, Any]) -> str:
        """Return the comment body in the format requested by the caller (markdown or raw HTML)."""
        raw = c.get("comment_html") or ""
        return html_to_markdown(raw) if description_format == "markdown" else raw

    return {
        "comments": [
            {
                "id": c.get("id"),
                "comment": _comment_text(c),
                "actor": c.get("actor") or c.get("created_by"),
                "created_at": c.get("created_at"),
                "updated_at": c.get("updated_at"),
            }
            for c in sliced
        ],
        "order": "desc",
        "offset": offset,
        "returned": len(sliced),
        "total": total,
        "has_more": has_more,
    }


# ----- update_sub_issue_description ----------------------------------------


@mcp.tool()
async def update_sub_issue_description(
    sub_uuid: str,
    description_html: str,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Replace the sub-issue's `description_html`. Used for re-entry / rework.

    Response includes `description_size_chars` (after Markdown stripping) and
    `description_size_warning: True` when the new body crosses
    `DESCRIPTION_SOFT_LIMIT_CHARS` — the author sees the cost on every write
    and can apply the conciseness rules from artifact-templates (revisions
    in place, ADR-thin, reference-don't-quote, soft section budget).
    """
    ctx = _registry().resolve(workspace=workspace)
    sub_uuid = _ensure_uuid(sub_uuid, "sub_uuid")
    async with await _client_for(ctx) as plane:
        updated = await plane.update_issue(
            ctx.config.project_id,
            sub_uuid,
            {"description_html": description_html},
        )
    md_size = len(html_to_markdown(description_html))
    summary = _summarize_issue(updated)
    summary["description_size_chars"] = md_size
    summary["description_soft_limit_chars"] = DESCRIPTION_SOFT_LIMIT_CHARS
    summary["description_size_warning"] = md_size > DESCRIPTION_SOFT_LIMIT_CHARS
    return summary


# ----- post_review (architect + reviewer) ----------------------------------


@mcp.tool()
async def post_review(
    sub_uuid: str,
    verdict: str,
    body_html: str,
    *,
    iter_n: int = 1,
    next_role: str | None = None,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Post a REVIEW comment on the given sub-issue.

    `sub_uuid` is the sub-issue under review, the one receiving the comment — take it
    from `pickup_issue` → `sub_issues` by role key (the architect: `spec`); never assume
    it is the spawn issue. The final reviewer calls once per artifact; the cross-cutting
    verdict goes on the root.

    `verdict` is `APPROVED` / `CHANGES_REQUIRED` / `BLOCKED`.

    `iter_n` is the iteration counter (1-based). Agents derive it from
    prior comments they already read via `read_artifact` — tower no longer
    walks all comments for auto-detection, that was a hang source.

    `next_role` (optional) — pipeline role to mention alongside the
    initiator. Tower resolves the role to its member UUID. `body_html`
    must NOT contain `<mention-component>` — those are tower-managed.

    One HTTP call (`create_issue_comment`). No `list_issues` /
    `list_issue_comments` underneath.
    """
    _assert_no_mentions(body_html)
    verdict_clean = verdict.strip().upper()
    if verdict_clean not in {"APPROVED", "CHANGES_REQUIRED", "BLOCKED"}:
        raise TowerError(f"verdict must be APPROVED|CHANGES_REQUIRED|BLOCKED, got {verdict!r}")
    if iter_n < 1:
        raise TowerError(f"iter_n must be >= 1, got {iter_n}")
    ctx = _registry().resolve(workspace=workspace)
    next_mention = _role_mention(ctx, next_role) if next_role else ""
    sub_uuid = _ensure_uuid(sub_uuid, "sub_uuid")
    comment_html = (
        f"<p><strong>REVIEW (iter {iter_n}) — {verdict_clean}.</strong></p>"
        f"{body_html}"
        f"<p>{_initiator_mention(ctx)}{next_mention}</p>"
    )
    async with await _client_for(ctx) as plane:
        comment = await plane.create_issue_comment(ctx.config.project_id, sub_uuid, comment_html)
    return {
        "comment_id": comment.get("id"),
        "iter": iter_n,
        "sub_uuid": sub_uuid,
        "verdict": verdict_clean,
    }


# ----- mark_spec_approved (architect only) ---------------------------------


@mcp.tool()
async def mark_spec_approved(
    spec_sub_uuid: str,
    summary_html: str,
    *,
    next_role: str | None = None,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Post the SPEC_APPROVED marker comment.

    Caller is responsible for having posted an APPROVED REVIEW first —
    tower no longer walks comments to verify (that was a hang source on
    long pipelines). The architect is who calls this, and they just
    posted the APPROVED review themselves one step earlier.

    `next_role` (optional) — pipeline role to mention alongside the
    initiator (typically the next coder, e.g. `django-developer`).
    `summary_html` must NOT contain `<mention-component>` — tower-managed.
    """
    _assert_no_mentions(summary_html)
    ctx = _registry().resolve(workspace=workspace)
    next_mention = _role_mention(ctx, next_role) if next_role else ""
    spec_sub_uuid = _ensure_uuid(spec_sub_uuid, "spec_sub_uuid")
    comment_html = (
        f"<p><strong>SPEC_APPROVED</strong></p>{summary_html}"
        f"<p>{_initiator_mention(ctx)}{next_mention}</p>"
    )
    async with await _client_for(ctx) as plane:
        comment = await plane.create_issue_comment(
            ctx.config.project_id, spec_sub_uuid, comment_html
        )
    return {"comment_id": comment.get("id")}


# ----- post_changes (coders) -----------------------------------------------


@mcp.tool()
async def post_changes(
    sub_uuid: str,
    target: str,
    summary: str,
    files: list[list[str]],
    verification: list[list[str]],
    *,
    migrations: list[list[str]] | None = None,
    perf: dict[str, Any] | None = None,
    deviations_from_plan: list[str] | None = None,
    not_implemented: list[str] | None = None,
    ready_for_review: bool = False,
    next_role: str | None = None,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Post the canonical CHANGES comment on the coder's sub-issue.

    `sub_uuid` is the coder's own sub-issue (`pickup_issue` → `sub_issues` by role key);
    never assume it is the spawn issue.
    `target` is the coder's role key (e.g. `backend`; an unknown key raises with the
    accepted list) — used only for the display label and the OpenAPI verifier defense check.

    `files`/`verification` are pairs of `[path_or_command,
    oneline_summary_or_result]`. The op renders the template and refuses
    `ready_for_review=True` when:

    - `verification` is empty
    - `target='backend'` and any path in `files` matches `views.py` /
      `serializers.py` / `schemas.py` AND `verification` does not contain a
      passing line for `/verify-openapi` (i.e. a string mentioning
      `verify-openapi` or `spectacular`).

    `next_role` (optional) — pipeline role to mention after the initiator
    (typically `reviewer` once `ready_for_review=True`). Tower resolves
    the role to its member UUID and stamps the mention.

    One HTTP call (`create_issue_comment`). No `list_issues` underneath.
    """
    if target not in CODER_TARGETS:
        raise TowerError(f"post_changes target must be {'|'.join(CODER_TARGETS)}, got {target!r}")
    ctx = _registry().resolve(workspace=workspace)
    next_mention = _role_mention(ctx, next_role) if next_role else ""
    sub_uuid = _ensure_uuid(sub_uuid, "sub_uuid")

    # Defenses on ready_for_review (no Plane API needed — run before HTTP)
    if ready_for_review:
        if not verification:
            raise TowerError("ready_for_review=True requires non-empty verification")
        if target == "backend":
            touches_api = any(
                re.search(r"(views|serializers|schemas)\.py$", path) for path, _ in (files or [])
            )
            if touches_api:
                has_openapi = any(
                    ("verify-openapi" in cmd or "spectacular" in cmd) for cmd, _ in verification
                )
                if not has_openapi:
                    raise TowerError(
                        "API documentation defense (plane-api.md §6.7d): "
                        "you modified views/serializers/schemas but "
                        "verification does not include /verify-openapi (or "
                        "spectacular --validate --fail-on-warn). Run the "
                        "project's OpenAPI verifier before claiming ready_for_review."
                    )

    # Render. All caller-controlled fragments are HTML-escaped (paths,
    # summaries, command output, etc.). Plane's rich-text renderer trusts
    # comment_html, so an unescaped angle-bracket in a path could break
    # the comment shape or smuggle markup.
    files_html = "".join(
        f"<li><code>{_esc(path)}</code> — {_esc(summary_line)}</li>"
        for path, summary_line in (files or [])
    )
    verification_html = "".join(
        f"<li><code>{_esc(cmd)}</code> — {_esc(result)}</li>"
        for cmd, result in (verification or [])
    )
    migrations_html = ""
    if migrations:
        migrations_rows = "".join(
            f"<li><code>{_esc(name)}</code> — {_esc(descr)}</li>" for name, descr in migrations
        )
        migrations_html = f"<h2>Migrations</h2><ul>{migrations_rows}</ul>"
    perf_html = ""
    if perf:
        perf_html = "<h2>Performance</h2><pre>" + _esc(perf) + "</pre>"
    dev_html = ""
    if deviations_from_plan:
        rows = "".join(f"<li>{_esc(d)}</li>" for d in deviations_from_plan)
        dev_html = f"<h2>Deviations from PLAN</h2><ul>{rows}</ul>"
    ni_html = ""
    if not_implemented:
        rows = "".join(f"<li>{_esc(d)}</li>" for d in not_implemented)
        ni_html = f"<h2>Not implemented (deferred)</h2><ul>{rows}</ul>"
    ready_html = "READY FOR REVIEW: yes" if ready_for_review else "READY FOR REVIEW: no"

    comment_html = (
        f"<h1>{_esc(_role_display(target))} CHANGES</h1>"
        f"<p>{_esc(summary)}</p>"
        f"<h2>Files modified</h2><ul>{files_html}</ul>"
        f"{migrations_html}"
        f"<h2>Verification</h2><ul>{verification_html}</ul>"
        f"{perf_html}{dev_html}{ni_html}"
        f"<p><strong>{ready_html}</strong></p>"
        f"<p>{_initiator_mention(ctx)}{next_mention}</p>"
    )
    async with await _client_for(ctx) as plane:
        comment = await plane.create_issue_comment(ctx.config.project_id, sub_uuid, comment_html)
    return {
        "comment_id": comment.get("id"),
        "sub_uuid": sub_uuid,
        "ready_for_review": ready_for_review,
    }


# ----- post_bug_report (testers) -------------------------------------------


@mcp.tool()
async def post_bug_report(
    test_sub_uuid: str,
    severity: str,
    title: str,
    repro_steps: list[str],
    actual: str,
    expected: str,
    *,
    affected_sub_uuid: str | None = None,
    failing_tc: str = "",
    environment: dict[str, Any] | None = None,
    fix_hint: str = "",
    screenshots: list[str] | None = None,
    next_role: str | None = None,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Post an ISTQB bug report on the tester's sub-issue and (optionally)
    back-link the affected coder's sub-issue.

    `test_sub_uuid` is the tester's own sub-issue receiving the bug comment
    (`pickup_issue` → `sub_issues` by role key); never assume it is the spawn issue.
    `affected_sub_uuid` is the coder's sub-issue that gets the back-link; pass `None` to
    skip the back-link.

    `severity` ∈ {blocker, major, minor, cosmetic}.

    `next_role` (optional) — pipeline role to mention alongside the
    initiator (typically the coder responsible for the affected role).

    One HTTP call for the comment, one optional for the back-link. No
    `list_issues` underneath.
    """
    severity = severity.strip().lower()
    if severity not in {"blocker", "major", "minor", "cosmetic"}:
        raise TowerError("severity must be blocker|major|minor|cosmetic")

    ctx = _registry().resolve(workspace=workspace)
    next_mention = _role_mention(ctx, next_role) if next_role else ""
    test_sub_uuid = _ensure_uuid(test_sub_uuid, "test_sub_uuid")
    if affected_sub_uuid:
        affected_sub_uuid = _ensure_uuid(affected_sub_uuid, "affected_sub_uuid")

    steps_html = "".join(f"<li>{_esc(s)}</li>" for s in repro_steps)
    env_html = ""
    if environment:
        rows = "".join(
            f"<li><strong>{_esc(k)}:</strong> {_esc(v)}</li>" for k, v in environment.items()
        )
        env_html = f"<h2>Environment</h2><ul>{rows}</ul>"
    screenshots_html = ""
    if screenshots:
        shots = "".join(f'<li><a href="{_esc(u)}">{_esc(u)}</a></li>' for u in screenshots)
        screenshots_html = f"<h2>Attachments</h2><ul>{shots}</ul>"
    fix_html = f"<p><em>Fix hint:</em> {_esc(fix_hint)}</p>" if fix_hint else ""

    affected_id_disp = affected_sub_uuid or "?"
    comment_html = (
        f"<h1>Bug ({_esc(severity)}): {_esc(title)}</h1>"
        f"<p><strong>Severity:</strong> {_esc(severity)}<br>"
        f"<strong>Priority:</strong> TBD by initiator<br>"
        f"<strong>Failing TC:</strong> {_esc(failing_tc or 'n/a')}</p>"
        f"<h2>Steps to reproduce</h2><ol>{steps_html}</ol>"
        f"<h2>Actual</h2><p>{_esc(actual)}</p>"
        f"<h2>Expected</h2><p>{_esc(expected)}</p>"
        f"{env_html}{screenshots_html}{fix_html}"
        f"<p>Affected sub-issue: <code>{_esc(affected_id_disp)}</code></p>"
        f"<p>{_initiator_mention(ctx)}{next_mention}</p>"
    )

    back_link_warning = ""
    async with await _client_for(ctx) as plane:
        comment = await plane.create_issue_comment(
            ctx.config.project_id, test_sub_uuid, comment_html
        )
        # Back-link: a work-item link from the affected sub to the bug comment.
        if affected_sub_uuid:
            try:
                link_url = (
                    f"{ctx.config.plane_base_url}/{ctx.config.workspace_slug}/"
                    f"projects/{ctx.config.project_id}/issues/"
                    f"{test_sub_uuid}/#comment-{comment.get('id')}"
                )
                await plane.create_issue_link(
                    ctx.config.project_id,
                    affected_sub_uuid,
                    url=link_url,
                    title=f"[{severity}] {title}",
                )
            except Exception as exc:
                # Best-effort — the bug comment is the source of truth. Any failure (not
                # only PlaneAPIError) must not hide the committed comment: conductor
                # registers a handoff only from a *successful* tool result.
                back_link_warning = f"back-link failed: {type(exc).__name__}"

    result: dict[str, Any] = {
        "comment_id": comment.get("id"),
        "test_sub_uuid": test_sub_uuid,
        "affected_sub_uuid": affected_sub_uuid,
        "severity": severity,
    }
    if back_link_warning:
        result["warnings"] = [back_link_warning]
    return result


# ----- escalate_upstream_gap -----------------------------------------------


@mcp.tool()
async def escalate_upstream_gap(
    my_sub_uuid: str,
    affected: str,
    issue: str,
    proposed_resolution: str,
    *,
    upstream_role: str | None = None,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Post a `BLOCKED — upstream gap` comment in your own sub-issue. Used
    when a downstream agent (coder/tester/designer/reviewer) finds a defect
    that belongs upstream — missing FR, ambiguous AC, broken design contract.
    Do not patch locally; the upstream role updates its existing artifact.

    `upstream_role` (optional) — the role that owns the gap (e.g.
    `system-analyst` for a SPEC defect, `business-analyst` for a missing
    FR). Tower mentions both initiator and upstream; agent never types a
    UUID.
    """
    ctx = _registry().resolve(workspace=workspace)
    upstream_mention = _role_mention(ctx, upstream_role) if upstream_role else ""
    my_sub_uuid = _ensure_uuid(my_sub_uuid, "my_sub_uuid")
    comment_html = (
        "<p><strong>BLOCKED — upstream gap.</strong></p>"
        f"<p>Affected: <code>{_esc(affected)}</code></p>"
        f"<p>Issue: {_esc(issue)}</p>"
        f"<p>Proposed resolution: {_esc(proposed_resolution)}</p>"
        f"<p>{_initiator_mention(ctx)}{upstream_mention}</p>"
    )
    async with await _client_for(ctx) as plane:
        comment = await plane.create_issue_comment(ctx.config.project_id, my_sub_uuid, comment_html)
    return {"comment_id": comment.get("id")}


# ----- mark_phase_complete (BA, SA) ----------------------------------------


@mcp.tool()
async def mark_phase_complete(
    my_sub_uuid: str,
    phase: int,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Flip `- [ ] Phase N: …` → `- [x] Phase N: …` in your sub-issue's
    description. Refuses to close phase N if any earlier phase (1..N-1) is
    still open — agents must not skip phases.
    """
    ctx = _registry().resolve(workspace=workspace)
    my_sub_uuid = _ensure_uuid(my_sub_uuid, "my_sub_uuid")
    async with await _client_for(ctx) as plane:
        sub = await plane.get_issue(ctx.config.project_id, my_sub_uuid)
        desc = sub.get("description_html") or ""
        # Validate ordering
        for n in range(1, phase):
            if re.search(rf"\[ \]\s*Phase\s*{n}\b", desc):
                raise TowerError(
                    f"cannot close Phase {phase}: Phase {n} is still open. "
                    f"Phases must close in order."
                )
        pattern = re.compile(rf"\[ \](\s*Phase\s*{phase}\b)", re.IGNORECASE)
        if not pattern.search(desc):
            raise TowerError(f"no `[ ] Phase {phase}` checkbox found in description")
        new_desc = pattern.sub(r"[x]\1", desc, count=1)
        updated = await plane.update_issue(
            ctx.config.project_id, my_sub_uuid, {"description_html": new_desc}
        )
    return {"id": updated.get("id"), "phase": phase, "status": "closed"}


# ----- request_handoff (replaces hand-rolled mention HTML) -----------------


@mcp.tool()
async def request_handoff(
    sub_uuid: str,
    target_role: str,
    *,
    message_html: str = "",
    workspace: str | None = None,
) -> dict[str, Any]:
    """Post a handoff comment on `sub_uuid` mentioning the next pipeline role.

    Use this when an agent has finished its artifact and wants the next role
    to pick up — instead of constructing a free-form comment with a hand-typed
    `<mention-component>` (the Beck/Sark self-mention failure mode).

    `target_role` is matched against the workspace's `agents` roster by
    `prompt_role` bare name (so `architect`, `business-analyst`, `reviewer`,
    `django-developer`, `react-developer`, `system-analyst`, `designer`,
    `api-tester`, `ui-tester`, etc. — whatever your conductor.d/*.yaml
    declares). Tower resolves the nickname → member UUID and stamps the
    mention itself. The agent never types a UUID.

    `message_html` is optional context (e.g. one-line gist). It must NOT
    contain `<mention-component>` tags — those are tower-managed.

    Returns `{comment_id, target_role, target_uuid, sub_uuid}`.
    """
    _assert_no_mentions(message_html)
    ctx = _registry().resolve(workspace=workspace)
    sub_uuid = _ensure_uuid(sub_uuid, "sub_uuid")
    target_mention = _role_mention(ctx, target_role)
    # _role_mention returns the full HTML; extract the UUID for the response.
    m = re.search(r'entity_identifier="([^"]+)"', target_mention)
    target_uuid = m.group(1) if m else ""
    body = f"<p>{message_html}</p>" if message_html else ""
    comment_html = f"{body}<p>{target_mention}</p>"
    async with await _client_for(ctx) as plane:
        comment = await plane.create_issue_comment(ctx.config.project_id, sub_uuid, comment_html)
    return {
        "comment_id": comment.get("id"),
        "target_role": target_role,
        "target_uuid": target_uuid,
        "sub_uuid": sub_uuid,
    }


# ----- post_comment / update_comment (free-form, mention-blocked) ----------


@mcp.tool()
async def post_comment(
    work_item_uuid: str,
    comment_html: str,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Generic comment on any work item (sub-issue or root). Lower-level than
    post_review / post_changes / post_bug_report — use those when they fit.

    Refuses any `<mention-component>` in `comment_html`: mentions are
    tower-managed (use `request_handoff` for handoffs, or `next_role=…` on
    a structured tool). This blocks the self-mention failure mode at the
    tool boundary.
    """
    _assert_no_mentions(comment_html)
    ctx = _registry().resolve(workspace=workspace)
    work_item_uuid = _ensure_uuid(work_item_uuid, "work_item_uuid")
    async with await _client_for(ctx) as plane:
        comment = await plane.create_issue_comment(
            ctx.config.project_id, work_item_uuid, comment_html
        )
    return {"id": comment.get("id")}


@mcp.tool()
async def update_comment(
    work_item_uuid: str,
    comment_id: str,
    comment_html: str,
    *,
    workspace: str | None = None,
) -> dict[str, Any]:
    """Update an existing comment (used for promoting startup-comment to summary
    at end-of-run).

    Same mention restriction as `post_comment` — refuses `<mention-component>`.
    """
    _assert_no_mentions(comment_html)
    ctx = _registry().resolve(workspace=workspace)
    work_item_uuid = _ensure_uuid(work_item_uuid, "work_item_uuid")
    comment_id = _ensure_uuid(comment_id, "comment_id")
    async with await _client_for(ctx) as plane:
        await plane.update_issue_comment(
            ctx.config.project_id, work_item_uuid, comment_id, comment_html
        )
    return {"id": comment_id}


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def _conductor_dir() -> Path:
    """Resolve the directory holding per-workspace `*.yaml` config (overridable via `CONDUCTOR_DIR`)."""
    return Path(os.environ.get("CONDUCTOR_DIR", "/etc/plane-conductor/conductor.d"))


#: Shortest registry refresh period accepted at start, seconds.
MIN_REFRESH_SECONDS = 10


def merge_registries(old: TowerRegistry | None, new: TowerRegistry) -> TowerRegistry:
    """Registry to swap in after a refresh.

    ``new.configured`` is the truth about which workspaces exist: one removed from conductor.d
    is gone even when every remaining workspace failed to hydrate. A workspace that is still
    configured but failed to hydrate keeps its previous context only while its config (project,
    URL, keys) is unchanged; when none is left usable the registry is swapped in empty, so a
    removed or re-keyed workspace is never served with its old credentials. No configured
    workspace at all (an empty directory) or a broken YAML makes ``load_workspaces`` raise: the
    refresh is logged and the old registry stays, so removing the last workspace takes a restart.
    """
    if old is not None:
        for slug, config in new.configured.items():
            if slug in new.by_slug:
                continue
            ctx = old.by_slug.get(slug)
            if ctx is not None and ctx.config == config:
                new.by_slug[slug] = ctx
                new.by_project_id[str(ctx.config.project_id)] = ctx
    return new


async def _refresh_registry_forever(interval: float) -> None:
    """Rebuild the registry every ``interval`` seconds and swap it in whole.

    A call reads ``_REGISTRY`` once and builds its own `PlaneClient`, so the swap is safe for
    calls in flight. A failed refresh is logged without values and the process lives on.
    """
    global _REGISTRY
    while True:
        await asyncio.sleep(interval)
        try:
            merged = merge_registries(
                _REGISTRY, await build_registry(_conductor_dir(), strict=False)
            )
        except Exception as exc:
            logger.warning("plane-tower: registry refresh failed: %s", error_detail(exc))
            continue
        _REGISTRY = merged


async def _build_initial_registry() -> None:
    """Build the workspace registry from conductor.d once, before serving."""
    global _REGISTRY
    _REGISTRY = await build_registry(_conductor_dir())
    if not _REGISTRY.by_slug:
        raise TowerError(
            f"plane-tower: no workspaces found in {_conductor_dir()}; "
            f"populate conductor.d/*.yaml first"
        )


def _refresh_interval() -> float:
    """`MCP_REGISTRY_REFRESH_SECONDS` (default 300); below 10 or not a number stops the start,
    so a typo cannot turn the refresh into a request flood against Plane."""
    raw = os.environ.get("MCP_REGISTRY_REFRESH_SECONDS", "300")
    try:
        value = float(raw)
    except ValueError:
        value = 0.0
    if not MIN_REFRESH_SECONDS <= value < math.inf:
        raise SystemExit(
            f"plane-tower: MCP_REGISTRY_REFRESH_SECONDS={raw!r} must be a finite number >= {MIN_REFRESH_SECONDS}"
        )
    return value


def main() -> None:
    """Console-script entry point: build the registry, then serve MCP over HTTP.

    Needs `MCP_TOKEN_FILE`; port 8771, path `/mcp/tower` unless `MCP_HTTP_PORT` /
    `MCP_HTTP_PATH` say otherwise; the registry refreshes every
    `MCP_REGISTRY_REFRESH_SECONDS` (default 300).
    """
    token = token_from_env()  # before anything touches Plane: no valid token, no server
    interval = _refresh_interval()
    asyncio.run(_build_initial_registry())
    run_http(
        mcp,
        token=token,
        default_path="/mcp/tower",
        default_port=8771,
        background=lambda: _refresh_registry_forever(interval),
    )


if __name__ == "__main__":
    main()
