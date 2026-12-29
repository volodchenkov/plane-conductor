"""Workspace config — one self-contained YAML per workspace.

Layout (nginx-vhost style):

    /etc/plane-conductor/conductor.d/
        qsale.yaml      # full self-contained workspace (creds + workflow)
        aist.yaml

Each file describes ONE workspace: Plane creds, project, initiator, agent
working dir, prompts dir, plus the agents / labels / states for that
workspace's workflow. Files are gitignored on the host (they hold secrets).

The top-level `Settings` (see `config.py`) keeps only host-wide runtime
concerns (port, log dir, capacity, timeouts) — nothing workspace-specific.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationInfo,
    field_validator,
    model_validator,
)

# Credentials of a workspace. Each is given either inline (`<name>: value`) or
# as a file (`<name>_file: path`), never both. The file form keeps the YAML
# value-free, so the values can live in a vault and be laid out at start.
SECRET_FIELDS = ("plane_api_key", "webhook_secret")

# Validation errors of these models are printed by `serve` into the journal.
# Pydantic includes the offending input in the message by default — for an
# extra key or a bad secret that input is the secret itself.
_CONFIG = ConfigDict(extra="forbid", hide_input_in_errors=True)


class AgentDef(BaseModel):
    """One agent the orchestrator will spawn when its nickname is mentioned."""

    model_config = _CONFIG

    nickname: str = Field(
        ..., description="Email local-part. Becomes the @mention name and the --agent flag."
    )
    prompt_role: str = Field(
        ...,
        description=(
            "Filename stem in PROMPTS_DIR (e.g. 'system-analyst' → 'system-analyst.md') or"
            " '<plugin>:<name>' as `claude --agent` takes it; with runtime: codex the latter"
            " reads agents/<name>.md of the installed plugin."
        ),
    )
    implementer: Literal["claude", "codex"] = Field(
        default="claude",
        description=(
            "Who writes the code of the agent's PLAN steps. `codex` adds `Implementer: codex` to the "
            "spawn prompt (claude-sdlc-agents agent-base §9.5 step 3b); the agent keeps everything else."
        ),
    )
    runtime: Literal["claude", "codex", "agy"] = Field(
        default="claude",
        description=(
            "CLI that runs the role. `codex` runs it directly with `codex exec` (role prompt, the "
            "claude-sdlc-agents `runtimes/codex.md` overrides and skill paths in the prompt); "
            "`agy` runs it with Antigravity CLI (`agy --print --output-format stream-json`); "
            "neither can be combined with `implementer: codex`."
        ),
    )
    model: str | None = Field(
        default=None,
        min_length=1,
        description="Model passed to the role's CLI (`--model`). Unset = the CLI's own default.",
    )
    display_name: str = Field(
        default="",
        description="Used by `plane-conductor setup` for the bot's Plane display name.",
    )
    image: str | None = Field(
        default=None,
        min_length=1,
        description="Optional per-role container image override when `execution.backend: worker`.",
    )
    setup_cmd: str | None = Field(
        default=None,
        description="Optional per-role setup command override when `execution.backend: worker`.",
    )
    worker_tags: list[str] | None = Field(
        default=None,
        description="Optional per-role required worker tags when `execution.backend: worker`.",
    )

    @model_validator(mode="after")
    def _normalize(self) -> AgentDef:
        # Trim and reject whitespace inside — a typo like "dev " would otherwise
        # turn into an invalid invite email and a nickname that never matches
        # mentions. Fail fast at config load.
        nickname = self.nickname.strip().lower()
        if not nickname or any(ch.isspace() for ch in nickname):
            raise ValueError("agent nickname must be a non-empty single token")
        object.__setattr__(self, "nickname", nickname)
        return self

    @model_validator(mode="after")
    def _check_codex_runtime(self) -> AgentDef:
        """A direct Codex or Antigravity role neither nests Codex nor reads an unsafe prompt path.

        ``prompt_role`` for ``codex`` is a stem in ``prompts_dir`` or ``<plugin>:<name>`` — a
        role of an installed plugin, as ``claude --agent`` takes it.
        """
        if self.runtime == "claude":
            return self
        if self.implementer != "claude":
            raise ValueError(f"runtime: {self.runtime} cannot be combined with implementer: codex")
        if self.runtime == "codex" and not re.fullmatch(
            r"(?:[a-zA-Z0-9_-]+:)?[a-zA-Z0-9_-]+", self.prompt_role
        ):
            raise ValueError("runtime: codex requires a prompt filename stem or <plugin>:<name>")
        return self


class LabelDef(BaseModel):
    model_config = _CONFIG

    name: str
    color: str | None = None
    description: str = ""


class StateDef(BaseModel):
    model_config = _CONFIG

    name: str
    group: str = Field(
        ..., description="One of: backlog | unstarted | started | completed | cancelled."
    )
    color: str = "#cccccc"


def _default_pipeline_labels() -> list[LabelDef]:
    """Pipeline-routing labels created in every new workspace by default.

    `pipeline:doc-only` triggers the short doc pipeline (see
    claude-sdlc-agents `plane-api.md` §6.13b): initiator triggers a coder
    directly, no SPEC / ARCH_REVIEW / tests / final REVIEW.
    `pipeline:bug` is set by the business-analyst (tower `set_pipeline_route`)
    when the root is one bug fix: short SPEC, tests scoped to the bug.
    """
    return [
        LabelDef(
            name="pipeline:doc-only",
            color="#7c8db5",
            description=(
                "Short pipeline: documentation-only. Initiator triggers a "
                "coder directly; no SPEC/ARCH_REVIEW/tests/REVIEW."
            ),
        ),
        LabelDef(
            name="pipeline:bug",
            color="#d9534f",
            description="Bug route: one fix — short SPEC, tests scoped to the bug and its screen.",
        ),
    ]


class LabelsConfig(BaseModel):
    model_config = _CONFIG

    artifacts: list[LabelDef] = Field(default_factory=list)
    roles: list[LabelDef] = Field(default_factory=list)
    pipelines: list[LabelDef] = Field(default_factory=_default_pipeline_labels)


class ExecutionConfig(BaseModel):
    """How agents of this workspace execute: on the local host (default) or on ``plane-worker``."""

    model_config = _CONFIG

    backend: Literal["host", "worker"] = Field(
        default="host",
        description="`host` spawns local subprocesses; `worker` dispatches ephemeral Docker runs.",
    )
    image: str = Field(
        default="",
        description="Default container image for `backend: worker` (e.g. plane-agent-base:latest).",
    )
    repo_url: str = Field(
        default="",
        description="Git repository URL cloned inside each ephemeral container.",
    )
    git_ref: str = Field(
        default="",
        description="Optional default git branch/ref to check out when cloning.",
    )
    git_token_file: Path | None = Field(
        default=None,
        description="Optional file holding a repo-scoped git token (re-read per run).",
    )
    setup_cmd: str = Field(
        default="",
        description="Optional shell command run after clone (e.g. `uv sync --frozen`).",
    )
    setup_roles: list[str] = Field(
        default_factory=list,
        description="If non-empty, run `setup_cmd` only for these bare role names.",
    )
    tower_url: str = Field(
        default="",
        description="plane-tower HTTP URL reachable from worker containers.",
    )
    tower_token_file: Path | None = Field(
        default=None,
        description="File holding the plane-tower bearer token passed to worker containers.",
    )
    worker_tags: list[str] = Field(
        default_factory=list,
        description="Required worker capability tags (all must match).",
    )
    cpus: float | None = Field(default=None, gt=0)
    memory_mb: int | None = Field(default=None, ge=256)
    pids_limit: int | None = Field(default=None, ge=32)
    min_free_ram_mb: int = Field(default=0, ge=0)
    min_free_disk_gb: float = Field(default=0.0, ge=0.0)

    @model_validator(mode="before")
    @classmethod
    def _resolve_token_paths(cls, data: Any, info: ValidationInfo) -> Any:
        if not isinstance(data, dict):
            return data
        data = dict(data)
        base_dir = (info.context or {}).get("base_dir")
        for key in ("git_token_file", "tower_token_file"):
            if data.get(key) is not None:
                p = Path(str(data[key])).expanduser()
                if not p.is_absolute() and base_dir is not None:
                    p = Path(base_dir) / p
                data[key] = p
        return data

    @model_validator(mode="after")
    def _validate(self) -> ExecutionConfig:
        object.__setattr__(
            self, "worker_tags", sorted({t.strip().lower() for t in self.worker_tags if t.strip()})
        )
        object.__setattr__(
            self,
            "setup_roles",
            sorted({r.strip().rsplit(":", 1)[-1].lower() for r in self.setup_roles if r.strip()}),
        )
        if self.backend == "worker" and not self.image.strip():
            raise ValueError("execution.image is required when execution.backend is 'worker'")
        return self


#: A workspace slug: URL path segment, log filename prefix, and the `X-Plane-Workspace` header value.
WORKSPACE_SLUG_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")


class WorkspaceConfig(BaseModel):
    """Self-contained per-workspace config. One YAML file per workspace."""

    model_config = _CONFIG

    # --- identity / Plane connection ---------------------------------------
    workspace_slug: str = Field(
        ...,
        description="Workspace slug (lowercase). Path segment of the webhook URL: /<slug>/webhook.",
    )
    plane_base_url: str = Field(..., description="Plane base URL, e.g. https://plane.example.io")
    plane_api_key: SecretStr = Field(..., description="Plane API token (workspace-scoped)")
    plane_api_key_file: Path | None = Field(
        default=None,
        description="File holding the Plane API token; instead of `plane_api_key`.",
    )
    project_id: UUID = Field(..., description="Project UUID inside the workspace.")
    initiator_uuid: UUID = Field(
        ...,
        description="Human initiator UUID — ignored as a target so we don't trigger you as an agent.",
    )

    # --- webhook -----------------------------------------------------------
    webhook_secret: SecretStr = Field(
        ..., description="HMAC secret for inbound webhook verification (per workspace)."
    )
    webhook_secret_file: Path | None = Field(
        default=None,
        description="File holding the webhook secret; instead of `webhook_secret`.",
    )
    webhook_signature_header: str = Field(
        default="X-Plane-Signature", description="Header Plane uses to send the signature."
    )

    # --- agent invocation --------------------------------------------------
    email_domain: str = Field(
        ..., description="Bot email domain. setup invites <nickname>@<email_domain>."
    )
    prompts_dir: Path | None = Field(
        default=None,
        description="Directory holding agent prompt files (<role>.md). Required for host backend.",
    )
    agent_working_dir: Path | None = Field(
        default=None, description="Working dir for spawned claude. Defaults to cwd."
    )
    execution: ExecutionConfig = Field(
        default_factory=ExecutionConfig,
        description="Execution backend (`host` local subprocesses or `worker` ephemeral Docker).",
    )

    # --- workflow ----------------------------------------------------------
    agents: list[AgentDef]
    labels: LabelsConfig = Field(default_factory=LabelsConfig)
    states: list[StateDef] = Field(default_factory=list)

    # --- behaviour ---------------------------------------------------------
    announce_spawn: bool = Field(
        default=True,
        description=(
            "When true, post a 'Picking up @nick…' comment on spawn and update it on exit. "
            "Gives instant feedback in Plane even before the agent itself produces output."
        ),
    )
    allowed_nicknames: list[str] = Field(
        default_factory=list,
        description="Allow-list of nicknames. Empty = allow all configured agents.",
    )

    # --- validators / helpers ---------------------------------------------

    @model_validator(mode="before")
    @classmethod
    def _read_secret_files(cls, data: Any, info: ValidationInfo) -> Any:
        # Resolve `<name>_file` into `<name>` before field validation, so the
        # value goes through the same checks as an inline one. Relative paths
        # are taken from the YAML's directory (`load_workspace` passes it).
        if not isinstance(data, dict):
            return data
        data = dict(data)
        base_dir = (info.context or {}).get("base_dir")
        for name in SECRET_FIELDS:
            file_key = f"{name}_file"
            inline = data.get(name) is not None
            from_file = data.get(file_key) is not None
            if inline == from_file:
                raise ValueError(f"{name}: set exactly one of {name} or {file_key}")
            if not from_file:
                continue
            path = Path(str(data[file_key])).expanduser()
            if not path.is_absolute() and base_dir is not None:
                path = Path(base_dir) / path
            try:
                value = path.read_text(encoding="utf-8").strip()
            except OSError as exc:
                raise ValueError(f"{file_key}: cannot read {path}: {exc.strerror}") from None
            if not value:
                raise ValueError(f"{file_key}: {path} is empty")
            data[name] = value
            data[file_key] = path
        return data

    @field_validator("workspace_slug", mode="before")
    @classmethod
    def _validate_slug(cls, v: object) -> str:
        # Slug becomes the URL path segment (`/<slug>/webhook`) and the prefix
        # of every log/sentinel filename. Reject anything that is not safe in
        # both contexts: lowercase a-z/0-9/-, must start alphanumeric, max 63.
        if not isinstance(v, str):
            raise ValueError("workspace_slug must be a string")
        s = v.strip().lower()
        if not WORKSPACE_SLUG_RE.fullmatch(s):
            raise ValueError(
                "workspace_slug must be 1-63 chars, lowercase a-z/0-9/-, starting with a-z or 0-9"
            )
        return s

    @field_validator("webhook_secret", mode="after")
    @classmethod
    def _validate_webhook_secret(cls, v: SecretStr) -> SecretStr:
        # The HMAC secret is the only thing standing between an attacker who
        # knows the URL and a remote agent spawn. Reject:
        #   - the shipped placeholder string
        #   - anything below 32 chars
        #   - obviously-not-random "secrets" like 64 zeros / 64 fs
        secret = v.get_secret_value().strip()
        if secret == "replace-me-with-openssl-rand-hex-32":
            raise ValueError(
                "webhook_secret is still the example placeholder; replace it "
                "(generate a fresh secret with `openssl rand -hex 32`)"
            )
        if len(secret) < 32:
            raise ValueError(
                "webhook_secret must be at least 32 characters (use "
                "`openssl rand -hex 32` to generate a strong one)"
            )
        if re.fullmatch(r"([0-9a-fA-F])\1{31,}", secret):
            raise ValueError(
                "webhook_secret looks like a monorepeat hex string "
                "(e.g. all zeros) — replace with `openssl rand -hex 32`"
            )
        return SecretStr(secret)

    @model_validator(mode="after")
    def _normalize(self) -> WorkspaceConfig:
        object.__setattr__(self, "plane_base_url", self.plane_base_url.rstrip("/"))
        object.__setattr__(
            self,
            "allowed_nicknames",
            [n.lower().strip() for n in self.allowed_nicknames if n and n.strip()],
        )
        if self.execution.backend == "host" and self.prompts_dir is None:
            raise ValueError("prompts_dir is required when execution.backend is 'host'")
        return self

    @model_validator(mode="after")
    def _ensure_unique_nicknames(self) -> WorkspaceConfig:
        seen: set[str] = set()
        for a in self.agents:
            if a.nickname in seen:
                raise ValueError(f"duplicate nickname in agents: {a.nickname!r}")
            seen.add(a.nickname)
        return self

    def credential_sources(self) -> dict[str, str]:
        """Where each credential came from: `file` or `inline`. Holds no values."""
        return {
            name: "file" if getattr(self, f"{name}_file") is not None else "inline"
            for name in SECRET_FIELDS
        }

    def agents_by_nickname(self) -> dict[str, AgentDef]:
        return {a.nickname: a for a in self.agents}

    def all_labels(self) -> list[LabelDef]:
        return [*self.labels.artifacts, *self.labels.roles, *self.labels.pipelines]

    def all_label_names(self) -> list[str]:
        return [lbl.name for lbl in self.all_labels()]

    @property
    def allowed_nicknames_set(self) -> frozenset[str]:
        return frozenset(self.allowed_nicknames)


def yaml_error_position(exc: yaml.YAMLError) -> str:
    """`` at line L, column C`` of a YAML error, or ``""``.

    Never PyYAML's own message: it quotes the offending line, which may be a credential.
    """
    mark = getattr(exc, "problem_mark", None)
    return f" at line {mark.line + 1}, column {mark.column + 1}" if mark else ""


def load_workspace(path: Path) -> WorkspaceConfig:
    """Load + validate one workspace YAML.

    A YAML syntax error is re-raised with the position only: PyYAML's own
    message quotes the offending line, which may be a credential.
    """
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as exc:
        raise ValueError(f"{path}: invalid YAML{yaml_error_position(exc)}") from None
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: top-level must be a mapping, got {type(raw).__name__}")
    return WorkspaceConfig.model_validate(raw, context={"base_dir": path.parent})


def load_workspaces(directory: Path) -> dict[str, WorkspaceConfig]:
    """Scan a directory for `*.yaml` / `*.yml` workspace configs.

    Returns a slug-keyed dict. Validates that:
      - the directory exists and contains at least one workspace file
      - every file's filename stem matches its `workspace_slug` (catches typos)
      - slugs are unique across files
    """
    if not directory.exists():
        raise FileNotFoundError(f"conductor dir not found: {directory}")
    if not directory.is_dir():
        raise NotADirectoryError(f"conductor dir is not a directory: {directory}")

    files = sorted(
        [p for p in directory.iterdir() if p.suffix in {".yaml", ".yml"} and p.is_file()]
    )
    if not files:
        raise FileNotFoundError(f"no *.yaml workspace configs found in {directory}")

    workspaces: dict[str, WorkspaceConfig] = {}
    for path in files:
        ws = load_workspace(path)
        if ws.workspace_slug != path.stem.lower():
            raise ValueError(
                f"{path}: workspace_slug={ws.workspace_slug!r} does not match filename stem {path.stem!r}"
            )
        if ws.workspace_slug in workspaces:
            raise ValueError(f"duplicate workspace_slug {ws.workspace_slug!r} across files")
        workspaces[ws.workspace_slug] = ws
    return workspaces
