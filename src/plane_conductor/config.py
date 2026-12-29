"""Plane Conductor *runtime* settings — host-wide concerns only.

Per-workspace concerns (Plane creds, project, prompts dir, secrets, agents,
labels) live in the per-workspace YAMLs under `conductor_dir/`. See
`conductor_config.WorkspaceConfig`.
"""

from __future__ import annotations

import os
from pathlib import Path

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

#: environment keys every run's process carries from the conductor (runner.spawn_env):
#: recovery finds a run's survivors by them, so no configured override may replace them
RUN_ENV_KEYS = frozenset({"CONDUCTOR_RUN_ID", "WORKSPACE_SLUG", "WORKBENCH_DRIVER", "TMUX"})
#: the conductor's own settings that describe children's environments (read
#: case-insensitively); spawn_env strips them from every child and CODEX_ENV may not add them
LAUNCHER_ENV_KEYS = frozenset({"CODEX_ENV", "CODEX_WRITABLE_ROOTS"})


def _env_entry_ok(key: str, value: str) -> bool:
    """What ``execve`` accepts: a non-empty key without ``=``, no NUL, encodable as the
    subprocess encodes it (``os.fsencode``; an unpaired surrogate is not)."""
    if not key or "=" in key or "\0" in key or "\0" in value:
        return False
    try:
        os.fsencode(key)
        os.fsencode(value)
    except UnicodeError:
        return False
    return True


class Settings(BaseSettings):
    """Host-wide runtime knobs (port, log dir, capacity caps, claude binary).

    Loaded from `runtime.env` (system) or `.env` (cwd) and process env.
    """

    model_config = SettingsConfigDict(
        # System-wide first; a local file in cwd overrides; process env wins.
        env_file=(
            "/etc/plane-conductor/runtime.env",
            "/etc/plane-conductor/.env",  # legacy filename, still honoured
            "runtime.env",
            ".env",
        ),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
        # an error must not echo the input: CODEX_ENV may hold credentials
        hide_input_in_errors=True,
    )

    # --- Webhook server ---
    webhook_host: str = Field(default="0.0.0.0")
    webhook_port: int = Field(default=8000, ge=1, le=65535)

    # --- Where workspace configs live ---
    conductor_dir: Path = Field(
        default=Path("/etc/plane-conductor/conductor.d"),
        description="Directory of per-workspace YAML configs (one file = one workspace).",
    )

    # --- Agent invocation ---
    codex_binary: str = Field(default="codex", description="Path to the Codex CLI binary")
    agy_binary: str = Field(default="agy", description="Path to the Antigravity (`agy`) CLI binary")
    git_binary: str = Field(
        default="git",
        description="git used to find a `runtime: codex` checkout's git dir for its sandbox",
    )
    claude_binary: str = Field(default="claude", description="Path to the `claude` CLI binary")
    codex_writable_roots: list[Path] = Field(
        default_factory=list,
        description="Absolute paths a `runtime: codex` run may write besides its cwd and git dir "
        "— what the host's task tooling writes outside the checkout (task-stand state dir, the "
        "node version manager's runtime dir). JSON list in the env file.",
    )
    codex_env: dict[str, str] = Field(
        default_factory=dict,
        description="Variables added to a `runtime: codex` run's environment — e.g. "
        "`GIT_SSH_COMMAND` when the sandbox shows the system ssh config as not root-owned and "
        "ssh refuses it. JSON object in the env file. Not for credentials: values are neither "
        "masked nor redacted from run logs.",
    )
    claude_installed_plugins: Path = Field(
        default_factory=lambda: Path.home() / ".claude" / "plugins" / "installed_plugins.json",
        description="Claude Code's installed-plugins index of the service user; `runtime: codex` "
        "roles get their skill paths and Codex overrides from the plugins it lists.",
    )

    # --- Remote / ephemeral Docker workers (optional) ---
    workers_file: Path | None = Field(
        default=None,
        description="Optional YAML file listing plane-worker servers for execution.backend=worker.",
    )
    worker_status_ttl_seconds: float = Field(
        default=5.0,
        ge=0.0,
        description="Cache TTL for worker /status load probes before re-querying.",
    )

    # --- Operations ---
    log_dir: Path = Field(default=Path("./logs"))
    log_level: str = Field(default="INFO")
    log_format: str = Field(default="pretty", description="pretty | json")
    max_concurrent_sessions: int = Field(default=5, ge=1)
    session_timeout_seconds: int = Field(default=3600, ge=10)
    shutdown_grace_seconds: float = Field(default=30.0, ge=0.0)

    # --- Notifications to a workbench instance (Telegram bridge); empty URL = off ---
    workbench_notify_url: str = Field(
        default="",
        description="Base URL of the workbench ingest (any host). Empty = notifications off. "
        "https is required unless the host is a loopback literal (127.0.0.0/8, ::1).",
    )
    workbench_notify_token_file: Path | None = Field(
        default=None, description="File holding the ingest bearer; re-read on every send."
    )
    workbench_notify_timeout: float = Field(
        default=3.0, gt=0, description="Total seconds per call."
    )
    workbench_notify_connect_timeout: float = Field(default=2.0, gt=0)
    workbench_notify_ca_file: Path | None = Field(
        default=None, description="Private CA bundle; empty = system trust store."
    )
    workbench_notify_spool_dir: Path | None = Field(
        default=None, description="Failure spool; default <log_dir>/workbench-notify-spool."
    )
    workbench_notify_spool_max: int = Field(default=200, ge=1)
    workbench_notify_spool_max_age: int = Field(default=24 * 3600, ge=60, description="Seconds.")

    # --- Reliability state (QSALE-55) ---
    state_dir: Path = Field(
        default=Path(),
        description="Directory of conductor.db (SQLite WAL), conductor.lock and run stream "
        "journals. Empty = <LOG_DIR>/state (absolute) — writable under the unit sandbox.",
    )
    start_retries: int = Field(
        default=3, ge=0, description="Retries after the first start attempt."
    )
    start_retry_backoff_seconds: list[float] = Field(default_factory=lambda: [5.0, 15.0, 45.0])
    start_no_tower_timeout_seconds: float = Field(default=180.0, gt=0)
    handoff_ack_seconds: float = Field(default=300.0, gt=0)
    handoff_retry_interval_seconds: float = Field(default=300.0, gt=0)
    handoff_max_retries: int = Field(default=3, ge=0)
    queue_max_age_seconds: float = Field(default=5400.0, gt=0)
    source_wait_seconds: float = Field(default=10.0, ge=0)
    reader_drain_seconds: float = Field(default=10.0, ge=0)
    alert_max_attempts: int = Field(default=20, ge=1)
    retry_after_max_seconds: float = Field(default=30.0, ge=0)
    retry_total_max_seconds: float = Field(default=60.0, ge=0)
    request_deadline_seconds: float = Field(default=90.0, gt=0)
    state_retention_days: int = Field(default=14, ge=1)
    dedupe_retention_days: int = Field(default=365, ge=1)
    usage_retention_days: int = Field(
        default=365,
        ge=1,
        description="Retention of per-run token usage records in conductor.db.",
    )
    dispatcher_tick_seconds: float = Field(default=5.0, gt=0)
    watcher_tick_seconds: float = Field(default=30.0, gt=0)

    @model_validator(mode="after")
    def _default_state_dir(self) -> Settings:
        if self.state_dir == Path():
            self.state_dir = self.log_dir.absolute() / "state"
        else:
            self.state_dir = self.state_dir.absolute()
        return self

    @model_validator(mode="after")
    def _queue_age_exceeds_session(self) -> Settings:
        if self.queue_max_age_seconds <= self.session_timeout_seconds:
            raise ValueError("queue_max_age_seconds must exceed session_timeout_seconds")
        return self

    @field_validator("codex_writable_roots")
    @classmethod
    def _validate_codex_writable_roots(cls, v: list[Path]) -> list[Path]:
        # a relative root would resolve against whatever cwd the run gets
        relative = [str(p) for p in v if not p.is_absolute()]
        if relative:
            raise ValueError(f"codex_writable_roots must be absolute: {relative}")
        return v

    @field_validator("codex_env")
    @classmethod
    def _validate_codex_env(cls, v: dict[str, str]) -> dict[str, str]:
        reserved = sorted(k for k in v if k.upper() in RUN_ENV_KEYS | LAUNCHER_ENV_KEYS)
        if reserved:
            raise ValueError(f"codex_env cannot set {reserved}")
        # what execve would refuse fails here, by name, not as a spawn error on every run
        bad = sorted(k for k, val in v.items() if not _env_entry_ok(k, val))
        if bad:
            raise ValueError(
                f"codex_env has keys or values a process environment cannot hold: {bad}"
            )
        return v

    @field_validator("log_format")
    @classmethod
    def _validate_log_format(cls, v: str) -> str:
        v = v.lower()
        if v not in {"pretty", "json"}:
            raise ValueError("log_format must be 'pretty' or 'json'")
        return v

    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, v: str) -> str:
        upper = v.upper()
        if upper not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"invalid log_level: {v}")
        return upper
