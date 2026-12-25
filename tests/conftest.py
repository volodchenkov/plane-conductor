"""Shared fixtures."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from types import ModuleType
from uuid import UUID

import pytest
import pytest_asyncio

from plane_conductor.conductor_config import (
    AgentDef,
    LabelDef,
    LabelsConfig,
    StateDef,
    WorkspaceConfig,
)
from plane_conductor.config import Settings
from tests.helpers import LogRecorder, TrackedPids, isolated_secrets


@pytest.fixture
def initiator_uuid() -> UUID:
    return UUID("00000000-0000-0000-0000-000000000099")


@pytest.fixture
def project_uuid() -> UUID:
    return UUID("00000000-0000-0000-0000-000000000001")


@pytest.fixture
def webhook_secret() -> str:
    return "test-secret-do-not-use-please-this-is-32-chars-long"


@pytest.fixture
def workspace_config(
    tmp_path: Path,
    initiator_uuid: UUID,
    project_uuid: UUID,
    webhook_secret: str,
) -> WorkspaceConfig:
    """In-memory WorkspaceConfig used by most unit tests."""
    prompts_dir = tmp_path / "prompts"
    prompts_dir.mkdir(exist_ok=True)
    return WorkspaceConfig(
        workspace_slug="testws",
        plane_base_url="https://plane.test",
        plane_api_key="test-key",
        project_id=project_uuid,
        initiator_uuid=initiator_uuid,
        webhook_secret=webhook_secret,
        email_domain="example.io",
        prompts_dir=prompts_dir,
        agent_working_dir=tmp_path,
        agents=[
            AgentDef(nickname="sark", prompt_role="system-analyst", display_name="Sark"),
            AgentDef(nickname="rinzler", prompt_role="python-developer", display_name="Rinzler"),
            AgentDef(nickname="gem", prompt_role="ui-tester", display_name="Gem"),
        ],
        labels=LabelsConfig(
            artifacts=[
                LabelDef(name="artifact:spec", color="#3b82f6"),
                LabelDef(name="artifact:backend", color="#10b981"),
            ],
            roles=[
                LabelDef(name="role:system-analyst", color="#60a5fa"),
            ],
        ),
        states=[
            StateDef(name="Review", group="started", color="#f59e0b"),
        ],
        announce_spawn=False,
        allowed_nicknames=[],
    )


@pytest.fixture
def workspaces(workspace_config: WorkspaceConfig) -> dict[str, WorkspaceConfig]:
    """Single-workspace dict in the same shape the server uses."""
    return {workspace_config.workspace_slug: workspace_config}


@pytest.fixture
def settings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Settings]:
    # Make sure no real env or .env leaks in.
    for var in (
        "WEBHOOK_HOST",
        "WEBHOOK_PORT",
        "CONDUCTOR_DIR",
        "LOG_DIR",
        "LOG_LEVEL",
        "LOG_FORMAT",
        "MAX_CONCURRENT_SESSIONS",
        "SESSION_TIMEOUT_SECONDS",
        "SHUTDOWN_GRACE_SECONDS",
        "CLAUDE_BINARY",
        "CODEX_BINARY",
        "GIT_BINARY",
        "CODEX_WRITABLE_ROOTS",
        "CODEX_ENV",
        "CLAUDE_INSTALLED_PLUGINS",
        "STATE_DIR",
    ):
        monkeypatch.delenv(var, raising=False)

    log_dir = tmp_path / "logs"
    yield Settings(
        webhook_host="127.0.0.1",
        webhook_port=8000,
        conductor_dir=tmp_path / "conductor.d",
        log_dir=log_dir,
        state_dir=tmp_path / "state",
        log_level="WARNING",
        log_format="pretty",
        claude_binary="claude",
        # a test that probes git must inject a fake one; the host git is never used
        git_binary=str(tmp_path / "no-host-git"),
        claude_installed_plugins=tmp_path / "plugins" / "installed_plugins.json",
        _env_file=None,  # type: ignore[call-arg]
    )


@pytest.fixture(autouse=True)
def _default_mcp_allowed_hosts(monkeypatch: pytest.MonkeyPatch) -> None:
    """The MCP HTTP tests assert the default Host allowlist, not the developer's environment."""
    monkeypatch.delenv("MCP_ALLOWED_HOSTS", raising=False)


@pytest.fixture(autouse=True)
def _isolated_secret_registry() -> Iterator[None]:
    """Secrets a test (or a Runner / tower it builds) registers for redaction are gone after
    it: the registry is process-wide, tests must not see each other's values."""
    with isolated_secrets():
        yield


@pytest.fixture
def log_capture(monkeypatch: pytest.MonkeyPatch) -> Callable[[ModuleType], LogRecorder]:
    """``log_capture(module)`` → a recorder that replaces ``module.log`` for this test."""

    def capture(module: ModuleType) -> LogRecorder:
        rec = LogRecorder()
        monkeypatch.setattr(module, "log", rec)
        return rec

    return capture


@pytest.fixture
def kill_after_test() -> Iterator[TrackedPids]:
    """Pids a test started outside the harness; SIGKILLed at teardown whatever the outcome,
    so a failing assertion cannot leak a process that ignores SIGTERM. Only the very process
    that was added: a pid reused since is left alone (:class:`tests.helpers.TrackedPids`)."""
    import contextlib
    import os
    import signal

    pids = TrackedPids()
    yield pids
    for pid in pids:
        if pids.same_process(pid):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, signal.SIGKILL)


@pytest_asyncio.fixture(autouse=True)
async def _kill_leftover_agents() -> AsyncIterator[None]:
    """After every test: no fake-claude group or supervisor task outlives it (QSALE-55 harness)."""
    yield
    from tests.helpers import cleanup_harnesses

    await cleanup_harnesses()
