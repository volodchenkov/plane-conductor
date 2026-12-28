# mypy: disable-error-code="arg-type, dict-item, unused-ignore, attr-defined"
"""Runner: stream reader, start failure (FR-2), outcome (FR-5), process-group release.

End to end through the Dispatcher with a fake ``claude`` that prints scripted ``stream-json``.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any
from uuid import UUID, uuid4

import pytest

from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.config import Settings
from plane_conductor.runner import (
    build_prompt,
    codex_sandbox_args,
    journal_path,
    log_path_for,
    spawn_env,
)
from plane_conductor.stream import replay_journal
from tests.helpers import (
    CODEX_OVERRIDES,
    ISSUE,
    SUB,
    Harness,
    LogRecorder,
    TrackedPids,
    cleanup_harnesses,
    codex_line,
    codex_tower_item,
    codex_workspace,
    fake_agent_cli,
    fake_git,
    fake_plugins,
    good_run,
    handoff_lines,
    init_line,
    invocations,
    proc_stat,
    result_line,
    running,
    tool_result_line,
    tool_use_line,
)


def test_build_prompt_includes_url_and_issue(workspace_config: WorkspaceConfig) -> None:
    prompt = build_prompt(
        nickname="rinzler",
        issue_uuid=UUID(ISSUE),
        plane_base_url=workspace_config.plane_base_url,
        workspace_slug=workspace_config.workspace_slug,
        project_id=workspace_config.project_id,
        triggered_by_email="dmitry@example.io",
    )
    assert "@rinzler" in prompt and ISSUE in prompt and "dmitry@example.io" in prompt
    assert "Implementer:" not in prompt  # the default (claude) adds nothing


def test_build_prompt_names_a_codex_implementer(workspace_config: WorkspaceConfig) -> None:
    prompt = build_prompt(
        nickname="beck",
        issue_uuid=UUID(ISSUE),
        plane_base_url=workspace_config.plane_base_url,
        workspace_slug=workspace_config.workspace_slug,
        project_id=workspace_config.project_id,
        implementer="codex",
    )
    assert "\nImplementer: codex\n" in prompt


def test_log_path_includes_workspace_slug(tmp_path: Path) -> None:
    p = log_path_for(tmp_path / "logs", "qsale", "rinzler", UUID(ISSUE))
    assert p.parent.exists() and "qsale" in p.name and "rinzler" in p.name and p.suffix == ".log"


def test_spawn_env_extra_never_replaces_a_run_marker() -> None:
    env = spawn_env("ws", "abc123", extra={"CONDUCTOR_RUN_ID": "x", "TMUX": "y", "K": "v"})
    assert env["CONDUCTOR_RUN_ID"] == "abc123" and "TMUX" not in env and env["K"] == "v"


def test_spawn_env_owns_exactly_the_reserved_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """``RUN_ENV_KEYS`` (what CODEX_ENV may not set) is what spawn_env sets or drops."""
    from plane_conductor.config import RUN_ENV_KEYS

    assert {"CONDUCTOR_RUN_ID", "WORKSPACE_SLUG", "WORKBENCH_DRIVER", "TMUX"} == RUN_ENV_KEYS
    for key in RUN_ENV_KEYS:
        monkeypatch.setenv(key, "inherited")
    env = spawn_env("ws", "abc123")
    assert {k for k in RUN_ENV_KEYS if env.get(k) != "inherited"} == RUN_ENV_KEYS


def test_spawn_env_drops_the_launcher_only_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("codex_env", '{"A": "b"}')
    monkeypatch.setenv("CODEX_WRITABLE_ROOTS", '["/x"]')
    env = spawn_env("ws", "abc123")
    assert "codex_env" not in env and "CODEX_WRITABLE_ROOTS" not in env


def test_spawn_env_marks_run_and_workspace() -> None:
    env = spawn_env("ws", "abc123")
    assert env["CONDUCTOR_RUN_ID"] == "abc123" and env["WORKSPACE_SLUG"] == "ws"
    assert "TMUX" not in env


async def test_agent_with_handoff_runs_once_and_raises_no_alert(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1"))}],
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 1
    assert h.alert_reasons() == []
    assert h.slots() == 0
    (run,) = h.runs()
    assert run["state"] == "exited" and run["tower_seen"] == 1 and run["outcome_done"] == 1
    # the journal is the replayable record of the stream
    assert journal_path(h.settings.state_dir, run["run_id"]).read_text().count("\n") >= 4


def _registration_never_clean(monkeypatch: pytest.MonkeyPatch, failing: str) -> None:
    """``StreamRegistrar.<failing>`` hits a locked store live, and every journal replay
    stays dirty: the run's registration never becomes clean."""
    import sqlite3

    import plane_conductor.runner as runner_mod
    from plane_conductor.stream import StreamRegistrar

    def boom(self, *_a: Any, **_kw: Any) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(StreamRegistrar, failing, boom)
    real_replay = runner_mod.replay_journal

    def dirty_replay(*args: Any) -> StreamRegistrar:
        reg = real_replay(*args)
        reg.dirty = True
        return reg

    monkeypatch.setattr(runner_mod, "replay_journal", dirty_replay)


def _codex_harness(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    attempts: list[dict[str, Any]],
    *,
    read_stdin: bool = True,
    role_body: str = "# Developer role\n",
    plugins: dict[str, Any] | None = None,
    argv_file: Path | None = None,
    env_file: Path | None = None,
    env_keys: tuple[str, ...] = (),
    stdin_file: Path | None = None,
    prompt_role: str | None = None,
    **overrides: Any,
) -> Harness:
    agent_update = {} if prompt_role is None else {"prompt_role": prompt_role}
    ws = codex_workspace(
        workspace_config, tmp_path / "codex-prompts", role_body=role_body, **agent_update
    )
    fake_plugins(settings.claude_installed_plugins, tmp_path / "plugin-cache", **(plugins or {}))
    binary = fake_agent_cli(
        tmp_path,
        attempts,
        name="fake_codex",
        read_stdin=read_stdin,
        argv_file=argv_file,
        env_file=env_file,
        env_keys=env_keys,
        stdin_file=stdin_file,
    )
    # never the host git: the probe sees "not a repository" unless a test brings its own
    overrides.setdefault("git_binary", fake_git(tmp_path, "sys.exit(128)\n", "no_repo_git"))
    return Harness(tmp_path, settings, ws, codex_binary=binary, **overrides)


async def test_codex_keeps_its_repository_check_without_a_working_dir(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """--skip-git-repo-check only for a configured agent_working_dir: a run in the
    conductor's own cwd keeps Codex's trusted-repository check."""
    argv_copy = tmp_path / "codex-argv.json"
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config.model_copy(update={"agent_working_dir": None}),
        [{"lines": good_run(*handoff_lines("t1", "c-1"))}],
        argv_file=argv_copy,
    )
    h.add_trigger()
    await h.settle()
    assert "--skip-git-repo-check" not in json.loads(argv_copy.read_text())


async def test_codex_plugin_role_runs_the_installed_plugin_agent(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """``sdlc-agents:<name>`` reads ``agents/<name>.md`` of the installed version, as
    ``claude --agent`` does; nothing is read from ``prompts_dir``."""
    prompt_copy = tmp_path / "codex-prompt.txt"
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": []}],
        role_body="# Stale prompts_dir copy\n",
        prompt_role="sdlc-agents:react-developer",
        plugins={
            "agents": {"react-developer": "---\nname: react-developer\n---\n\n# Plugin role\n"}
        },
        stdin_file=prompt_copy,
        start_retries=0,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 1
    prompt = prompt_copy.read_text()
    assert "# Plugin role" in prompt
    assert "name: react-developer" not in prompt and "Stale prompts_dir" not in prompt


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        pytest.param("other:react-developer", "'other' not installed", id="no-plugin"),
        pytest.param("sdlc-agents:react-developer", "react-developer.md", id="no-role-file"),
    ],
)
async def test_codex_plugin_role_that_does_not_resolve_is_a_start_failure(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    role: str,
    expected: str,
) -> None:
    h = _codex_harness(
        tmp_path, settings, workspace_config, [{"lines": []}], prompt_role=role, start_retries=0
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 0
    assert h.alert_reasons() == ["start_failed"]
    facts = h.store.one("SELECT facts FROM alerts")["facts"]
    assert "spawn_error" in facts and expected in facts
    assert h.slots() == 0


async def test_codex_role_runs_directly_and_registers_handoff(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    ws = codex_workspace(
        workspace_config,
        tmp_path / "codex-prompts",
        role_body=(
            "---\nmodel: sonnet\n---\n\n# Developer role\n\n```yaml\nskills_extra:\n"
            '  - "insecure-defaults"   # external\n  - "missing-skill (optional)"\n```\n'
        ),
        model="configured-model",
    )
    roots = fake_plugins(
        settings.claude_installed_plugins,
        tmp_path / "plugin-cache",
        other={"trailofbits": ("insecure-defaults",)},
    )
    item = codex_tower_item("item_0", "request_handoff", sub_uuid=SUB, target_role="initiator")
    lines = [
        codex_line("started", item, status="in_progress"),
        codex_line(
            "completed",
            item,
            result={"structured_content": {"comment_id": "c-codex"}, "content": []},
        ),
    ]
    prompt_copy = tmp_path / "codex-prompt.txt"
    argv_copy = tmp_path / "codex-argv.json"
    binary = fake_agent_cli(
        tmp_path,
        [{"lines": lines}],
        name="fake_codex",
        argv_file=argv_copy,
        stdin_file=prompt_copy,
    )
    common = tmp_path / "repo" / ".git"
    git = fake_git(tmp_path, f"print({str(common)!r})\n")
    h = Harness(tmp_path, settings, ws, codex_binary=binary, git_binary=git)
    h.add_trigger()
    await h.settle()

    assert invocations(tmp_path, "fake_codex") == 1
    assert invocations(tmp_path) == 0
    assert h.alert_reasons() == []
    # network on and the git dir the (fake) git reported writable
    assert json.loads(argv_copy.read_text()) == [
        "exec",
        "--sandbox",
        "workspace-write",
        "-c",
        "sandbox_workspace_write.network_access=true",
        "-c",
        f"sandbox_workspace_write.writable_roots={json.dumps([str(common)])}",
        "-c",
        'mcp_servers.plane-tower.default_tools_approval_mode="approve"',
        "--json",
        "--model",
        "configured-model",
        "--skip-git-repo-check",
        "-",
    ]
    prompt = prompt_copy.read_text()
    assert "\nRuntime: codex\n" in prompt
    assert "model: sonnet" not in prompt
    # role body, then the plugin's Codex overrides, then the skill paths
    assert (
        prompt.index("# Developer role")
        < prompt.index(CODEX_OVERRIDES)
        < prompt.index("\nSkills:\n")
    )
    skills = prompt.split("\nSkills:\n", 1)[1].splitlines()
    sdlc = roots["sdlc-agents"] / "skills"
    assert skills == [
        f"agent-base: {sdlc / 'agent-base' / 'SKILL.md'}",
        f"plane-operations: {sdlc / 'plane-operations' / 'SKILL.md'}",
        f"artifact-templates: {sdlc / 'artifact-templates' / 'SKILL.md'}",
        f"step-execution-discipline: {sdlc / 'step-execution-discipline' / 'SKILL.md'}",
        f"code-review-discipline: {sdlc / 'code-review-discipline' / 'SKILL.md'}",
        f"insecure-defaults: {roots['trailofbits'] / 'skills' / 'insecure-defaults' / 'SKILL.md'}",
    ]
    (run,) = h.runs()
    assert run["tower_seen"] == 1
    log_text = (h.settings.log_dir / next(iter(os.listdir(h.settings.log_dir)))).read_text()
    assert "# skills unresolved: missing-skill" in log_text
    rows = h.store.execute("SELECT state, comment_id, issue_id FROM handoffs").fetchall()
    assert [tuple(row) for row in rows] == [("posted", "c-codex", SUB)]
    # the journal alone rebuilds the same registration (the live row removed first)
    h.store.execute("DELETE FROM handoffs WHERE run_id=?", (run["run_id"],))
    journal = journal_path(h.settings.state_dir, run["run_id"])
    replay = replay_journal(h.store, run["run_id"], {ws.workspace_slug: ws}, journal)
    assert replay.tower_seen and not replay.dirty
    rows = h.store.execute("SELECT state, comment_id, issue_id FROM handoffs").fetchall()
    assert [tuple(row) for row in rows] == [("posted", "c-codex", SUB)]


@pytest.mark.parametrize(
    ("plugins", "remove_index", "expected"),
    [
        pytest.param(
            {"sdlc": False, "other": {"trailofbits": ("insecure-defaults",)}},
            False,
            "sdlc-agents",
            id="no-agent-plugin",
        ),
        pytest.param({"overrides": None}, False, "codex.md", id="no-runtime-overrides"),
        pytest.param({}, True, "installed plugins index", id="no-plugins-index"),
    ],
)
async def test_codex_role_without_a_plugin_input_is_a_start_failure(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    plugins: dict[str, Any],
    remove_index: bool,
    expected: str,
) -> None:
    """Never a run without the Codex overrides: a missing input is a visible start failure."""
    h = _codex_harness(
        tmp_path, settings, workspace_config, [{"lines": []}], plugins=plugins, start_retries=0
    )
    if remove_index:
        settings.claude_installed_plugins.unlink()
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 0
    assert h.alert_reasons() == ["start_failed"]
    facts = h.store.one("SELECT facts FROM alerts")["facts"]
    assert "spawn_error" in facts and expected in facts
    assert h.slots() == 0


async def test_stdin_that_is_never_read_does_not_block_the_start_watchdog(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A prompt larger than the pipe buffer, a child that never reads it: the limit still kills."""
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [], "sleep": 20}],
        read_stdin=False,
        role_body="# Developer role\n" + "x" * (2 * 1024 * 1024) + "\n",
        start_retries=0,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    t0 = time.monotonic()
    await h.settle()
    assert time.monotonic() - t0 < 10  # not the child's 20 s sleep
    assert h.alert_reasons() == ["start_failed"]
    assert "start_hang" in h.runs()[0]["start_failure"]


async def test_codex_first_tower_call_failing_is_a_start_failure(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Tower auth error on the first call: start_failed, not a run that "reached tower"."""
    item = codex_tower_item("item_0", "pickup_issue", issue_uuid=ISSUE)
    lines = [
        codex_line("started", item, status="in_progress"),
        codex_line("completed", item, status="failed", error={"message": "401 Unauthorized"}),
    ]
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": lines, "sleep": 20}],
        start_retries=0,
    )
    h.add_trigger()
    t0 = time.monotonic()
    await h.settle()
    assert time.monotonic() - t0 < 10  # killed at once
    assert h.alert_reasons() == ["start_failed"]
    (run,) = h.runs()
    assert "first call failed: pickup_issue" in run["start_failure"]
    assert run["tower_seen"] == 0


async def test_codex_first_tower_call_that_never_completes_is_a_start_failure(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    item = codex_tower_item(
        "item_0", "request_handoff", status="in_progress", sub_uuid=SUB, target_role="initiator"
    )
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [codex_line("started", item)], "sleep": 20}],
        start_retries=0,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["start_failed"]
    (run,) = h.runs()
    assert "start_hang" in run["start_failure"] and run["tower_seen"] == 0
    # the started call is still journaled: an in-doubt handoff, not a lost one
    rows = h.store.execute("SELECT state, issue_id FROM handoffs").fetchall()
    assert [tuple(row) for row in rows] == [("called", SUB)]


async def test_codex_start_failure_with_a_handoff_in_doubt_is_not_retried(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """The first call was a handoff that may be posted (no result): a retry could post it twice."""
    item = codex_tower_item(
        "item_0", "request_handoff", status="in_progress", sub_uuid=SUB, target_role="initiator"
    )
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [codex_line("started", item)], "sleep": 20}],
        start_retries=2,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 1
    assert h.alert_reasons() == ["start_failed"]
    (run,) = h.runs()
    assert "retry skipped: 1 tool call(s) in doubt" in run["start_failure"]
    facts = json.loads(h.store.one("SELECT facts FROM alerts")["facts"])
    assert facts["in_doubt_tool_calls"] == 1 and facts["attempts"] == 1


async def test_a_handoff_error_tower_never_answered_blocks_the_retry(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A client-side timeout is an error result without ``outcome_unknown``, yet Plane may
    have committed the handoff: it stays in doubt and no new attempt starts."""
    item = codex_tower_item(
        "item_0", "request_handoff", sub_uuid=SUB, target_role="initiator", status="failed"
    )
    lines = [codex_line("completed", item, error={"message": "MCP tool call timed out"})]
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": lines, "sleep": 20}],
        start_retries=2,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 1
    (run,) = h.runs()
    assert "retry skipped: 1 tool call(s) in doubt" in run["start_failure"]


async def test_a_handoff_tower_rejected_is_not_in_doubt(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Tower answered (a result object) with its own error, no ``outcome_unknown`` (Plane
    said 4xx): nothing was written."""
    item = codex_tower_item(
        "item_0", "request_handoff", sub_uuid=SUB, target_role="initiator", status="failed"
    )
    text = "plane_error: op=request_handoff status=404 path=/x body=not found"
    result = {"content": [{"type": "text", "text": text}]}
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [codex_line("completed", item, result=result)]}],
        start_retries=0,
    )
    h.add_trigger()
    await h.settle()
    (run,) = h.runs()
    assert h.store.in_doubt(str(run["run_id"])) == 0
    assert h.store.one("SELECT state FROM handoffs")["state"] == "failed"


async def test_a_codex_error_without_a_result_is_in_doubt_whatever_it_quotes(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """No result object: tower never answered this call, even if the transport error quotes
    a tower prefix. The handoff stays in doubt."""
    item = codex_tower_item(
        "item_0", "request_handoff", sub_uuid=SUB, target_role="initiator", status="failed"
    )
    error = {"message": "transport closed after: plane_error: op=request_handoff status=404"}
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [codex_line("completed", item, error=error)], "sleep": 20}],
        start_retries=0,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.settle()
    (run,) = h.runs()
    assert h.store.in_doubt(str(run["run_id"])) == 1
    assert h.store.one("SELECT state FROM handoffs")["state"] == "called"


async def test_handoff_result_after_the_watchdog_fired_blocks_the_retry(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """The retry decision is made after the stream drained: a handoff whose result arrives
    between the watchdog's kill and EOF is posted, so a new attempt would post it again."""
    item = codex_tower_item(
        "item_0", "request_handoff", status="in_progress", sub_uuid=SUB, target_role="initiator"
    )
    late = codex_line(
        "completed", item, status="completed", result={"structured_content": {"comment_id": "c"}}
    )
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [codex_line("started", item)], "sleep": 20, "on_term": [late]}],
        start_retries=2,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 1
    (run,) = h.runs()
    assert "start_hang" in run["start_failure"]
    assert "retry skipped: 1 handoff(s) already posted" in run["start_failure"]
    rows = h.store.execute("SELECT state, comment_id FROM handoffs").fetchall()
    assert [tuple(r) for r in rows] == [("posted", "c")]
    assert h.alert_reasons() == ["start_failed"]


async def test_readiness_wins_over_a_failure_seen_in_the_same_window(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A call that got no answer and one tower answered, read before the watchdog resumes:
    tower works, the agent is not killed."""
    lost = codex_tower_item("item_0", "list_comments", issue_uuid=ISSUE)
    ok = codex_tower_item("item_1", "pickup_issue", issue_uuid=ISSUE)
    handoff = codex_tower_item("item_2", "request_handoff", sub_uuid=SUB, target_role="initiator")
    same_write = "\n".join(
        [
            codex_line("completed", lost, status="failed", error={"message": "timed out"}),
            codex_line("completed", ok, result={"content": []}),
        ]
    )
    posted = codex_line("completed", handoff, result={"structured_content": {"comment_id": "c"}})
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [same_write, posted], "sleep": 0.5}],
        start_retries=0,
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == []
    (run,) = h.runs()
    assert run["start_failure"] is None and run["exit_code"] == 0


async def test_lost_journal_line_keeps_the_attempt_unresolved(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A handoff that failed its journal append AND its SQLite write leaves no record; a
    replay that finds nothing must not make the attempt look clean."""
    import sqlite3

    import plane_conductor.runner as runner_mod
    from plane_conductor.stream import StreamRegistrar

    def locked(self, *_a: Any) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(StreamRegistrar, "_insert_call", locked)
    monkeypatch.setattr(runner_mod, "journal_path", lambda *_a: Path("/dev/full"))
    real_replay = runner_mod.replay_journal
    monkeypatch.setattr(
        runner_mod,
        "replay_journal",
        lambda store, run_id, ws, _j: real_replay(store, run_id, ws, tmp_path / "none"),
    )
    item = codex_tower_item(
        "item_0", "request_handoff", status="in_progress", sub_uuid=SUB, target_role="initiator"
    )
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [codex_line("started", item)], "sleep": 20}],
        start_retries=2,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 1
    (run,) = h.runs()
    assert "retry skipped: stream registration incomplete" in run["start_failure"]


async def test_codex_start_failure_without_doubt_is_still_retried(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    item = codex_tower_item("item_0", "pickup_issue", status="in_progress", issue_uuid=ISSUE)
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [codex_line("started", item)], "sleep": 20}],
        start_retries=1,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 2
    assert h.alert_reasons() == ["start_failed"]


async def test_codex_failed_first_call_cause_survives_a_fast_exit(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The process exits before the watchdog acts on the failure: the cause is still named."""
    from plane_conductor.runner import Runner

    async def late_watchdog(*_a: Any) -> None:
        await asyncio.Event().wait()  # never acts before the exit (it is cancelled then)

    monkeypatch.setattr(Runner, "_watchdog", late_watchdog)
    item = codex_tower_item("item_0", "pickup_issue", issue_uuid=ISSUE)
    lines = [codex_line("completed", item, status="failed", error={"message": "401 Unauthorized"})]
    h = _codex_harness(
        tmp_path, settings, workspace_config, [{"lines": lines, "exit": 1}], start_retries=0
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["start_failed"]
    (run,) = h.runs()
    assert "first call failed: pickup_issue: 401 Unauthorized" in run["start_failure"]
    assert "401 Unauthorized" in h.store.one("SELECT facts FROM alerts")["facts"]


async def test_shutdown_during_attempt_preparation_spawns_nothing(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shutdown snapshots processes while the sandbox args resolve: no child after the cutoff."""
    import plane_conductor.runner as runner_mod

    h = _codex_harness(tmp_path, settings, workspace_config, [{"lines": []}], start_retries=1)

    async def stop_meanwhile(cwd: Path, **_kw: Any) -> list[str]:
        h.runner.stopping = True
        return []

    monkeypatch.setattr(runner_mod, "codex_sandbox_args", stop_meanwhile)
    h.add_trigger()
    await h.dispatcher.tick()
    while h.runner._tasks:
        await asyncio.sleep(0.03)
    assert invocations(tmp_path, "fake_codex") == 0
    (run,) = h.runs()
    assert run["start_failure"] == "not started: shutting down"
    assert h.slots() == 0


async def test_shutdown_before_the_git_probe_starts_no_probe(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shutdown began while the prompt was built: the git probe is a process too."""
    import plane_conductor.runner as runner_mod

    h = _codex_harness(tmp_path, settings, workspace_config, [{"lines": []}], start_retries=1)
    real_prompt = runner_mod.codex_role_prompt
    probes: list[Path] = []

    def stop_meanwhile(*a: Any) -> Any:
        h.runner.stopping = True
        return real_prompt(*a)

    async def probe(cwd: Path, **_kw: Any) -> list[str]:
        probes.append(cwd)
        return []

    monkeypatch.setattr(runner_mod, "codex_role_prompt", stop_meanwhile)
    monkeypatch.setattr(runner_mod, "codex_sandbox_args", probe)
    h.add_trigger()
    await h.dispatcher.tick()
    while h.runner._tasks:
        await asyncio.sleep(0.03)
    assert probes == [] and invocations(tmp_path, "fake_codex") == 0
    (run,) = h.runs()
    assert run["start_failure"] == "not started: shutting down"


async def test_codex_first_call_rejected_by_tower_is_not_a_start_failure(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Tower answered with a tool error (bad arguments): it is up, the agent goes on."""
    first = codex_tower_item("item_0", "pickup_issue", issue_uuid="not-a-uuid")
    handoff = codex_tower_item("item_1", "request_handoff", sub_uuid=SUB, target_role="initiator")
    rejected = {"content": [{"type": "text", "text": "invalid issue_uuid"}]}
    lines = [
        codex_line("completed", first, status="failed", result=rejected, error=None),
        codex_line("completed", handoff, result={"structured_content": {"comment_id": "c-1"}}),
    ]
    h = _codex_harness(tmp_path, settings, workspace_config, [{"lines": lines, "sleep": 1}])
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 1
    assert h.alert_reasons() == []
    (run,) = h.runs()
    assert run["start_failure"] is None and run["tower_seen"] == 1


async def test_codex_turn_failure_is_the_named_start_failure_cause(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    lines = [
        json.dumps({"type": "thread.started", "thread_id": "t"}),
        json.dumps({"type": "error", "message": "stream disconnected"}),
        json.dumps({"type": "turn.failed", "error": {"message": "401 Unauthorized:\n bad key"}}),
    ]
    h = _codex_harness(
        tmp_path, settings, workspace_config, [{"lines": lines, "exit": 1}], start_retries=0
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["start_failed"]
    (run,) = h.runs()
    assert run["start_failure"].startswith("exit_without_tower")
    assert run["start_failure"].endswith("(codex turn failed: 401 Unauthorized: bad key)")
    log_text = (h.settings.log_dir / os.listdir(h.settings.log_dir)[0]).read_text()
    assert "# codex error: stream disconnected" in log_text
    assert "# codex turn failed: 401 Unauthorized: bad key" in log_text


async def test_codex_error_texts_are_redacted_in_the_journal(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """The journal keeps what replay needs; the CLI's error texts are redacted before the write."""
    key = workspace_config.plane_api_key.get_secret_value()
    item = codex_tower_item("item_0", "request_handoff", sub_uuid=SUB, target_role="initiator")
    lines = [
        codex_line("completed", item, status="failed", error={"message": f"401 for {key}"}),
        json.dumps({"type": "error", "message": "Authorization: Bearer sk-abc123"}),
        json.dumps({"type": "turn.failed", "error": {"message": f"api_key={key}"}}),
    ]
    h = _codex_harness(
        tmp_path, settings, workspace_config, [{"lines": lines, "exit": 1}], start_retries=0
    )
    h.add_trigger()
    await h.settle()
    (run,) = h.runs()
    journal = journal_path(h.settings.state_dir, run["run_id"])
    text = journal.read_text()
    assert key not in text and "sk-abc123" not in text and text.count("[redacted]") == 3
    h.store.execute("DELETE FROM handoffs")
    replay = replay_journal(h.store, run["run_id"], {h.ws.workspace_slug: h.ws}, journal)
    assert not replay.dirty and replay.codex_error == "codex turn failed: [redacted]"
    row = h.store.one("SELECT state, issue_id FROM handoffs")
    # failed without a result object: tower never answered, still in doubt after replay
    assert (row["state"], row["issue_id"]) == ("called", SUB)


async def test_codex_failure_after_tower_answered_reaches_the_alert(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Quota / auth failure after a successful read: no_handoff names the CLI's reason."""
    read = codex_tower_item("item_0", "pickup_issue", issue_uuid=ISSUE)
    handoff = codex_tower_item("item_1", "request_handoff", sub_uuid=SUB, target_role="initiator")
    failed = json.dumps({"type": "turn.failed", "error": {"message": "quota exceeded"}})
    posted = codex_line("completed", handoff, result={"structured_content": {"comment_id": "c"}})
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [
            {"lines": [codex_line("completed", read, result={"content": []}), failed], "exit": 1},
            {"lines": [posted, failed], "exit": 1},
        ],
    )
    h.add_trigger()
    await h.settle()
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["no_handoff", "abnormal_exit"]
    for row in h.store.all("SELECT facts FROM alerts"):
        assert json.loads(row["facts"])["agent_error"] == "codex turn failed: quota exceeded"
    log_text = "".join(f.read_text() for f in h.settings.log_dir.glob("*.log"))
    assert log_text.count("# codex turn failed: quota exceeded") == 2


async def test_codex_error_with_the_plane_key_is_redacted_in_log_and_alert(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    key = workspace_config.plane_api_key.get_secret_value()
    failed = json.dumps({"type": "turn.failed", "error": {"message": f"bad request with {key}"}})
    h = _codex_harness(
        tmp_path, settings, workspace_config, [{"lines": [failed], "exit": 1}], start_retries=0
    )
    h.add_trigger()
    await h.settle()
    facts = h.store.one("SELECT facts FROM alerts")["facts"]
    log_text = "".join(f.read_text() for f in h.settings.log_dir.glob("*.log"))
    assert "codex turn failed: bad request with [redacted]" in facts
    assert key not in facts and key not in log_text


async def test_start_failure_with_incomplete_registration_is_not_retried(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A journal that never registered cleanly may hide a posted handoff: no new attempt."""
    _registration_never_clean(monkeypatch, "_on_init")
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [init_line("failed")]}, {"lines": good_run(*handoff_lines("t1", "c-1"))}],
        start_retries=2,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 1
    assert h.alert_reasons() == ["start_failed"]
    (run,) = h.runs()
    assert "retry skipped: stream registration incomplete" in run["start_failure"]
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]


async def test_stdin_writer_failure_is_logged_not_raised() -> None:
    from plane_conductor.runner import Runner

    class Stdin:
        closed = False

        def write(self, data: bytes) -> None:
            pass

        async def drain(self) -> None:
            raise RuntimeError("transport gone")

        def close(self) -> None:
            self.closed = True

    class Proc:
        pid = 1
        stdin = Stdin()

    await Runner._write_stdin(Proc(), b"prompt")  # does not raise
    assert Proc.stdin.closed


async def test_codex_later_failed_tower_call_does_not_end_the_run(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    ok = codex_tower_item("item_0", "pickup_issue", issue_uuid=ISSUE)
    bad = codex_tower_item("item_1", "list_comments", issue_uuid=ISSUE)
    handoff = codex_tower_item("item_2", "request_handoff", sub_uuid=SUB, target_role="initiator")
    lines = [
        codex_line("completed", ok, result={"content": []}),
        codex_line("completed", bad, status="failed", error={"message": "boom"}),
        codex_line("completed", handoff, result={"structured_content": {"comment_id": "c-1"}}),
    ]
    h = _codex_harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 1
    assert h.alert_reasons() == []


async def test_codex_same_root_trigger_waits_for_the_slot_like_claude(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Slot key is (workspace, nickname, root) whatever the runtime: one run, then one rerun."""
    handoff = codex_tower_item("item_0", "request_handoff", sub_uuid=SUB, target_role="initiator")
    lines = [
        codex_line("completed", handoff, result={"structured_content": {"comment_id": "c-@N@"}}),
    ]
    h = _codex_harness(tmp_path, settings, workspace_config, [{"lines": lines, "sleep": 0.5}])
    h.add_trigger()
    await h.dispatcher.tick()
    h.add_trigger(issue=SUB, root=ISSUE)
    await h.dispatcher.tick()
    assert h.slots() == 1 and h.trigger_states() == ["running", "deferred"]
    await h.settle()
    assert invocations(tmp_path, "fake_codex") == 2
    assert [r["issue_id"] for r in h.runs()] == [ISSUE, SUB]
    assert h.alert_reasons() == []


# --- FR-2: start failure ------------------------------------------------------------


async def test_fr2_exit_zero_without_tower_is_retried_then_one_alert(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Given a run that exits 0 in seconds with no tower call; Then 1+retries attempts, 1 alert."""
    h = Harness(tmp_path, settings, workspace_config, [{"lines": [], "exit": 0}], start_retries=2)
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 3  # first attempt + 2 retries
    assert h.alert_reasons() == ["start_failed"]
    alert = h.store.one("SELECT facts FROM alerts")
    assert '"attempts": 3' in alert["facts"] and "exit_without_tower" in alert["facts"]
    assert h.slots() == 0


async def test_fr2_first_attempt_fails_second_succeeds_no_alert(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": []}, {"lines": good_run(*handoff_lines("t1", "c-1"))}],
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 2
    assert h.alert_reasons() == []
    assert [r["attempt"] for r in h.runs()] == [0, 1]
    assert h.runs()[0]["start_failure"].startswith("exit_without_tower")


async def test_fr2_tower_failed_in_init_kills_and_retries(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [
            {"lines": [init_line("failed")], "sleep": 20},
            {"lines": good_run(*handoff_lines("t", "c"))},
        ],
    )
    h.add_trigger()
    t0 = time.monotonic()
    await h.settle()
    assert time.monotonic() - t0 < 10  # killed at once, not after the 20 s sleep
    assert invocations(tmp_path) == 2 and h.alert_reasons() == []
    assert "tower failed" in h.runs()[0]["start_failure"]


async def test_fr2_hang_before_tower_is_killed_by_the_limit(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Given a start that never reaches tower; Then it is killed at the limit and handled as a failed start."""
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [init_line("pending")], "sleep": 30}],
        start_retries=0,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["start_failed"]
    assert "start_hang" in h.runs()[0]["start_failure"]


async def test_fr2_unknown_init_status_waits_for_first_tower_call(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    lines = [init_line("pending"), *handoff_lines("t1", "c-1"), result_line()]
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 1 and h.alert_reasons() == []


async def test_fr2_spawn_error_is_a_start_failure(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path, settings, workspace_config, claude_binary="/no/such/claude", start_retries=1
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["start_failed"]
    assert "spawn_error" in h.store.one("SELECT facts FROM alerts")["facts"]
    assert h.slots() == 0


async def test_fr2_log_dir_failure_is_a_start_failure_not_a_leaked_slot(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    blocker = tmp_path / "file-not-dir"
    blocker.write_text("x")
    h = Harness(tmp_path, settings, workspace_config, log_dir=blocker / "logs", start_retries=0)
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["start_failed"] and h.slots() == 0


# --- FR-5: outcome ---------------------------------------------------------------------


async def test_claude_role_passes_its_model_to_the_cli(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    agents = [
        a.model_copy(update={"model": "configured-model"}) if a.nickname == "rinzler" else a
        for a in workspace_config.agents
    ]
    ws = workspace_config.model_copy(update={"agents": agents})
    argv = tmp_path / "claude-argv.json"
    binary = fake_agent_cli(
        tmp_path,
        [{"lines": good_run(*handoff_lines("t1", "c-1"))}],
        name="fake_claude_model",
        argv_file=argv,
    )
    h = Harness(tmp_path, settings, ws, claude_binary=binary)
    h.add_trigger()
    await h.settle()
    assert json.loads(argv.read_text()) == [
        "--agent",
        "python-developer",
        "--permission-mode",
        "auto",
        "--print",
        "--output-format",
        "stream-json",
        "--verbose",
        "--model",
        "configured-model",
    ]


async def test_unparseable_stream_line_keeps_a_failed_start_unresolved(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A line that is not JSON may have been a write event: like a dropped line, no retry."""
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [
            {"lines": ['{"type": "assistant", "message": {"content": [{"type": "tool_use"']},
            {"lines": good_run(*handoff_lines("t1", "c-1"))},
        ],
        start_retries=2,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 1
    (run,) = h.runs()
    assert "retry skipped: stream registration incomplete" in run["start_failure"]


async def test_fr5_exit_zero_without_handoff_or_message_alerts_once_no_retry(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """COINEX-184: the role posted a plain comment and ended — nobody was told."""
    lines = good_run(
        tool_use_line("t1", "post_comment", work_item_uuid=SUB, comment_html="<p>done</p>"),
        tool_result_line("t1", {"id": "c9"}),
    )
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 1  # no auto retry
    assert h.alert_reasons() == ["no_handoff"]
    assert "exit_code" in h.store.one("SELECT facts FROM alerts")["facts"]


async def test_fr5_no_output_at_all_after_tower_up_alerts(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config, [{"lines": [init_line()]}])
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["no_handoff"]


async def test_fr5_message_to_initiator_on_a_sub_issue_counts(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    lines = good_run(
        tool_use_line("t1", "post_review", sub_uuid=SUB, verdict="APPROVED", body_html="x"),
        tool_result_line("t1", {"comment_id": "c-r"}),
    )
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == []


async def test_fr5_nonzero_exit_with_handoff_is_abnormal_exit(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1")), "exit": 3}],
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["abnormal_exit"]


async def test_fr5_nonzero_exit_without_message_is_no_handoff_with_exit_in_facts(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config, [{"lines": [init_line()], "exit": 2}])
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["no_handoff"]
    assert '"exit_code": 2' in h.store.one("SELECT facts FROM alerts")["facts"]


async def test_fr5_timeout_with_handoff_is_abnormal_exit(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1")), "sleep": 30}],
        session_timeout_seconds=1,
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["abnormal_exit"]
    assert h.runs()[0]["timed_out"] == 1


async def test_fr5_failed_start_gets_one_comment_not_two(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config, [{"lines": [], "exit": 1}])
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["start_failed"]  # not also no_handoff


async def test_late_final_tool_result_is_registered_before_the_outcome(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """The last tool result is buffered in the pipe when the process exits: still seen (reader barrier)."""
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [init_line(), *handoff_lines("t1", "c-last")], "exit": 0}],
    )
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == []
    assert h.store.one("SELECT state FROM handoffs")["state"] == "posted"


async def test_oversized_line_is_discarded_and_later_handoff_still_registered(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    import plane_conductor.runner as runner_mod

    big = "x" * (200 * 1024)
    lines = [init_line(), big, *handoff_lines("t1", "c-after-big")]
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    orig = runner_mod.STREAM_LIMIT
    runner_mod.STREAM_LIMIT = 64 * 1024  # a "40 MiB line" scaled down for the test
    try:
        h.add_trigger()
        await h.settle()
    finally:
        runner_mod.STREAM_LIMIT = orig
    assert h.store.one("SELECT comment_id FROM handoffs")["comment_id"] == "c-after-big"
    # the dropped line was never parsed: the outcome says so instead of staying silent
    assert h.alert_reasons() == ["abnormal_exit"]
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]


async def test_dropped_oversized_line_keeps_a_failed_start_unresolved(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The dropped line may have been a handoff: no retry, as for a lost journal line."""
    import plane_conductor.runner as runner_mod

    monkeypatch.setattr(runner_mod, "STREAM_LIMIT", 64 * 1024)
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": ["x" * (200 * 1024)]}, {"lines": good_run(*handoff_lines("t1", "c-1"))}],
        start_retries=2,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 1
    (run,) = h.runs()
    assert "retry skipped: stream registration incomplete" in run["start_failure"]


async def test_agent_stderr_reaches_the_run_log_redacted(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    key = workspace_config.plane_api_key.get_secret_value()
    stderr = f"auth failed: Authorization: Bearer sk-abc123 with {key}\nplain line"
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1")), "stderr": stderr}],
    )
    h.add_trigger()
    await h.settle()
    log_text = "".join(f.read_text() for f in h.settings.log_dir.glob("*.log"))
    assert "auth failed: [redacted] with [redacted]" in log_text and "plain line" in log_text
    assert "sk-abc123" not in log_text and key not in log_text


@pytest.mark.parametrize("failure", ["drain_timeout", "reader_crash"])
async def test_incomplete_stdout_drain_keeps_a_failed_start_unresolved(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig, monkeypatch, failure: str
) -> None:
    """Unread stdout may hold a write event: no retry."""
    from plane_conductor.runner import Runner

    async def stuck_reader(*_a: Any) -> None:
        await asyncio.Event().wait()

    async def crashing_reader(*_a: Any) -> None:
        raise RuntimeError("parser bug")

    monkeypatch.setattr(
        Runner, "_read", stuck_reader if failure == "drain_timeout" else crashing_reader
    )
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": []}, {"lines": good_run(*handoff_lines("t1", "c-1"))}],
        start_retries=2,
        reader_drain_seconds=0.2,
    )
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 1
    (run,) = h.runs()
    assert "retry skipped: stream registration incomplete" in run["start_failure"]


async def test_doubt_after_a_posted_handoff_still_alerts(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A clean exit with one handoff posted and a later one without a result: tell someone."""
    lines = good_run(
        *handoff_lines("t1", "c-1"),
        tool_use_line("t2", "request_handoff", sub_uuid=SUB, target_role="initiator"),
    )
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["abnormal_exit"]
    facts = json.loads(h.store.one("SELECT facts FROM alerts")["facts"])
    assert facts["in_doubt_tool_calls"] == 1 and facts["exit_code"] == 0


async def test_finalized_in_doubt_is_not_counted_twice(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """runs.in_doubt keeps only outcome_unknown results; called handoffs are derived."""
    lines = good_run(
        *handoff_lines("t1", "c-1"),
        tool_use_line("t2", "request_handoff", sub_uuid=SUB, target_role="initiator"),
    )
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    (run,) = h.runs()
    assert run["in_doubt"] == 0 and h.store.in_doubt(run["run_id"]) == 1
    # a later replay resolves the call: nothing stays inflated
    h.store.execute("UPDATE handoffs SET state='posted', comment_id='c-2' WHERE tool_use_id='t2'")
    assert h.store.in_doubt(run["run_id"]) == 0


async def test_stream_gap_is_recorded_on_the_run_when_it_happens(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Durable before the outcome: a crash after the gap still finds it (recovery)."""
    import plane_conductor.runner as runner_mod

    monkeypatch.setattr(runner_mod, "STREAM_LIMIT", 64 * 1024)
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": [init_line(), "x" * (200 * 1024), "not json"], "sleep": 3}],
        start_retries=0,
    )
    h.add_trigger()
    await h.dispatcher.tick()
    seen = False
    for _ in range(100):
        row = h.store.one("SELECT registration_dirty, state FROM runs")
        if row is not None and row["registration_dirty"] == 1:
            seen = row["state"] == "running"
            break
        await asyncio.sleep(0.05)
    assert seen
    await h.settle()


async def test_agent_result_text_is_redacted_in_the_run_log(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    key = workspace_config.plane_api_key.get_secret_value()
    message = json.dumps(
        {
            "type": "item.completed",
            "item": {"id": "m", "type": "agent_message", "text": f"done; used token={key}"},
        }
    )
    h = _codex_harness(
        tmp_path, settings, workspace_config, [{"lines": [message]}], start_retries=0
    )
    h.add_trigger()
    await h.settle()
    log_text = "".join(f.read_text() for f in h.settings.log_dir.glob("*.log"))
    assert "# result: done; used [redacted]" in log_text and key not in log_text


async def test_lost_journal_line_with_a_failed_registration_survives_a_crash(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Journal write and live registration both failed: recorded at once, so recovery after
    a crash (no outcome) still reports the registration as incomplete."""
    import sqlite3

    import plane_conductor.runner as runner_mod
    from plane_conductor.recovery import recover
    from plane_conductor.stream import StreamRegistrar

    def locked(self: Any, *_a: Any) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(StreamRegistrar, "_insert_call", locked)
    monkeypatch.setattr(runner_mod, "journal_path", lambda *_a: Path("/dev/full"))
    lines = [init_line(), tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="x")]
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines, "sleep": 30}])
    h.add_trigger()
    await h.dispatcher.tick()
    for _ in range(100):
        row = h.store.one("SELECT registration_dirty FROM runs")
        if row is not None and row["registration_dirty"]:
            break
        await asyncio.sleep(0.05)
    await cleanup_harnesses()  # the conductor "crashes": no outcome is written
    monkeypatch.undo()
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]


async def test_journal_loss_and_a_registration_failure_on_different_lines_are_no_gap(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Line 1 misses the journal but needs no registration; line 2 is journaled but its
    registration hits a transient lock. The replay repairs line 2 from the journal: no event
    was lost, so no permanent stream gap."""
    import sqlite3

    import plane_conductor.runner as runner_mod
    from plane_conductor.stream import StreamRegistrar

    real_journal = runner_mod.journal_line
    journaled: list[int] = []

    def lose_first(line: bytes, calls: Any) -> bytes:
        journaled.append(1)
        return b"" if len(journaled) == 1 else real_journal(line, calls)

    real_insert = StreamRegistrar._insert_call
    inserts: list[int] = []

    def lock_once(self: Any, *a: Any) -> None:
        inserts.append(1)
        if len(inserts) == 1:
            raise sqlite3.OperationalError("database is locked")
        real_insert(self, *a)

    monkeypatch.setattr(runner_mod, "journal_line", lose_first)
    monkeypatch.setattr(StreamRegistrar, "_insert_call", lock_once)
    h = Harness(
        tmp_path, settings, workspace_config, [{"lines": good_run(*handoff_lines("t1", "c-1"))}]
    )
    h.add_trigger()
    await h.settle()
    (run,) = h.runs()
    assert run["registration_dirty"] == 0
    assert h.store.one("SELECT state FROM handoffs")["state"] == "posted"


async def test_a_parser_failure_is_a_gap_on_the_normal_outcome_path(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The parser bug on a line breaks every replay of it the same way: a gap, not a store
    error to retry. The attempt ends normally with its registration incomplete and its
    journal left for recovery — never the emergency release."""
    from plane_conductor.stream import StreamRegistrar

    def crash(self: Any, *_a: Any) -> None:
        raise RuntimeError("parser bug")

    monkeypatch.setattr(StreamRegistrar, "_insert_call", crash)
    h = Harness(
        tmp_path, settings, workspace_config, [{"lines": good_run(*handoff_lines("t1", "c-1"))}]
    )
    h.add_trigger()
    await h.settle()
    (run,) = h.runs()
    assert run["registration_dirty"] == 1 and run["replayed"] == 0
    assert run["outcome_done"] == 1 and h.slots() == 0
    facts = h.store.one("SELECT facts FROM alerts")["facts"]
    assert '"registration_incomplete": true' in facts


async def test_event_labels_are_redacted_in_the_run_log(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """An event type is agent output: a credential in it never reaches the run log."""
    lines = [*good_run(), json.dumps({"type": "diag", "subtype": "token=lbl-secret-55"})]
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    log_text = "".join(f.read_text() for f in h.settings.log_dir.glob("*.log"))
    assert "lbl-secret-55" not in log_text and "# event diag" in log_text


async def test_lone_surrogate_in_an_agent_message_does_not_stop_the_reader(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Valid JSON (an escaped lone surrogate) that is not encodable UTF-8: logged escaped,
    and the handoff after it still registers."""
    message = json.dumps(
        {"type": "item.completed", "item": {"id": "m", "type": "agent_message", "text": "x\ud800y"}}
    )
    handoff = codex_tower_item("item_1", "request_handoff", sub_uuid=SUB, target_role="initiator")
    lines = [
        message,
        codex_line("completed", handoff, result={"structured_content": {"comment_id": "c-1"}}),
    ]
    h = _codex_harness(tmp_path, settings, workspace_config, [{"lines": lines}], start_retries=0)
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == []
    assert h.store.one("SELECT state FROM handoffs")["state"] == "posted"
    log_text = "".join(f.read_text() for f in h.settings.log_dir.glob("*.log"))
    assert "# result: x\\ud800y" in log_text
    (run,) = h.runs()
    journal = journal_path(h.settings.state_dir, run["run_id"]).read_bytes()
    assert journal.count(b"\n") == 2


def test_a_failed_journal_write_never_joins_the_next_record_to_its_fragment() -> None:
    """A write that failed half-way leaves a fragment: the next record starts a new line, so
    replay sees the fragment alone and the next record intact."""
    from plane_conductor.runner import RunFileWriter

    class Flaky:
        def __init__(self) -> None:
            self.data, self.calls = b"", 0

        def write(self, data: Any) -> int:
            self.calls += 1
            if self.calls == 1:
                self.data += bytes(data[:5])
                return 5
            if self.calls == 2:
                raise OSError("disk full")
            self.data += bytes(data)
            return len(data)

    fp = Flaky()
    w = RunFileWriter(fp, "R1")
    assert not w.write(b'{"type":"a"}\n', stream="journal")
    assert w.write(b'{"type":"b"}\n', stream="journal")
    assert w.write(b'{"type":"c"}\n', stream="journal")
    assert fp.data.split(b"\n") == [b'{"typ', b'{"type":"b"}', b'{"type":"c"}', b""]


async def test_shutdown_kills_a_group_registered_after_its_first_sweep(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A spawn pending when the grace expired registers after the sweep: a later pass of the
    sweep kills it, shutdown does not wait for it."""
    import subprocess

    from plane_conductor.runner import launch_run_process

    h = Harness(tmp_path, settings, workspace_config, [{"lines": []}])
    runner = h.runner
    sleeper = tmp_path / "late.sh"
    sleeper.write_text("#!/bin/sh\nexec /bin/sleep 30\n")
    sleeper.chmod(0o755)

    async def late_spawn() -> None:
        await asyncio.sleep(0.3)  # after the 0.1 s grace and the first sweep
        proc = await launch_run_process(
            [str(sleeper)], env=RUN_ENV, owned=runner._procs, stdout=subprocess.DEVNULL
        )
        try:
            await proc.wait()
        finally:
            runner._procs.pop(proc.pid, None)

    task = asyncio.create_task(late_spawn())
    runner._tasks.add(task)
    task.add_done_callback(runner._tasks.discard)
    t0 = time.monotonic()
    await runner.wait_idle(grace_seconds=0.1)
    assert task.done() and not task.cancelled()
    assert time.monotonic() - t0 < 3  # not the 10 s post-kill drain


def test_run_file_writer_completes_short_writes_and_reports_a_stall(
    log_capture: Callable[[ModuleType], LogRecorder],
) -> None:
    import plane_conductor.runner as runner_mod
    from plane_conductor.runner import RunFileWriter

    logs = log_capture(runner_mod)

    class Short:
        def __init__(self, step: int) -> None:
            self.step, self.data = step, b""

        def write(self, data: Any) -> int:
            chunk = bytes(data[: self.step])
            self.data += chunk
            return len(chunk)

    short = Short(3)
    assert RunFileWriter(short, "R1").write(b"0123456789", stream="journal")
    assert short.data == b"0123456789"
    stalled = Short(0)
    assert not RunFileWriter(stalled, "R1").write(b"abc", stream="journal")
    assert [r["event"] for r in logs.records] == ["run_log_write_failed"]
    assert RunFileWriter(short, "R1").write("text \ud800", stream="stdout")
    assert short.data.endswith(b"text \\ud800")


async def test_unparseable_journal_line_is_reported_while_the_replay_keeps_retrying(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The store stays locked: the replay retries to its limit (the gap does not stop it),
    and the attempt ends with its registration incomplete."""
    import sqlite3

    import plane_conductor.runner as runner_mod
    from plane_conductor.stream import StreamRegistrar

    calls = 0
    real_replay = runner_mod.replay_journal

    def counted(*args: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_replay(*args)

    def locked(self: Any, *_a: Any) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(runner_mod, "replay_journal", counted)
    monkeypatch.setattr(StreamRegistrar, "_insert_call", locked)
    lines = good_run(*handoff_lines("t1", "c-1"), "not json at all")
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    assert calls == 60
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]


async def test_live_replay_retries_a_transient_failure_despite_a_malformed_line(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Live insert and the first replay hit a locked store; the second replay registers the
    handoff even though the journal also holds a line that is not JSON."""
    import sqlite3

    from plane_conductor.stream import StreamRegistrar

    real_insert = StreamRegistrar._insert_call
    failures = [2]

    def flaky(self: StreamRegistrar, *args: Any) -> None:
        if failures[0]:
            failures[0] -= 1
            raise sqlite3.OperationalError("database is locked")
        real_insert(self, *args)

    monkeypatch.setattr(StreamRegistrar, "_insert_call", flaky)
    lines = good_run("not json", *handoff_lines("t1", "c-1"))
    h = Harness(tmp_path, settings, workspace_config, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    assert h.store.one("SELECT state FROM handoffs")["state"] == "posted"
    # the posted handoff counts; the permanent gap is still reported
    assert h.alert_reasons() == ["abnormal_exit"]
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]


async def test_unwritable_journal_does_not_stop_the_drain(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing journal write is logged once and parsing continues (no stalled pipe)."""
    import io

    class Boom(io.RawIOBase):
        def writable(self) -> bool:
            return True

        def write(self, b):  # type: ignore[no-untyped-def]
            raise OSError("disk full")

    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1"))}],
    )
    real_path = journal_path

    def fake_journal_path(state_dir: Path, run_id: str) -> Path:
        return real_path(state_dir, run_id)

    # make the journal file read-only after creation: open("ab") on a read-only file fails →
    # that is a start failure; instead make writes fail by pointing at /dev/full
    import plane_conductor.runner as runner_mod

    monkeypatch.setattr(runner_mod, "journal_path", lambda *_a: Path("/dev/full"))
    h.add_trigger()
    await h.settle()
    # handoff still registered from the live stream although every journal write failed
    assert h.store.one("SELECT state FROM handoffs")["state"] == "posted"
    assert h.alert_reasons() == []


# --- process group ------------------------------------------------------------------------


async def test_slot_is_held_until_the_whole_group_is_gone(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A grandchild outliving the leader keeps the role 'running' (FR-3)."""
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1")), "bg": 2}],
    )
    h.add_trigger()
    await h.dispatcher.tick()
    await asyncio.sleep(1.0)  # leader long gone, grandchild alive
    assert h.slots() == 1
    t0 = time.monotonic()
    await h.settle()
    assert h.slots() == 0
    assert time.monotonic() - t0 < 6


async def test_exit_is_seen_while_a_descendant_holds_stderr(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The agent exited; a background child keeps its stderr open. The slot follows the group
    rules (TERM / KILL of leftovers), not the session timeout."""
    import plane_conductor.runner as runner_mod

    monkeypatch.setattr(runner_mod, "GROUP_TERM_AFTER", 0.5)
    monkeypatch.setattr(runner_mod, "GROUP_KILL_AFTER", 1.0)
    pid_file = tmp_path / "bg.pid"
    attempt = {"lines": good_run(*handoff_lines("t1", "c-1")), "bg": 30, "bg_stderr_only": True}
    attempt["bg_pid_file"] = str(pid_file)  # the child also ignores TERM: only KILL ends it
    h = Harness(tmp_path, settings, workspace_config, [attempt], session_timeout_seconds=20)
    h.add_trigger()
    t0 = time.monotonic()
    await h.settle()
    assert time.monotonic() - t0 < 10
    (run,) = h.runs()
    assert run["timed_out"] == 0 and run["exit_code"] == 0
    assert h.alert_reasons() == [] and h.slots() == 0
    assert not running(int(pid_file.read_text()))  # the stderr holder itself is gone


async def test_timeout_kills_descendants(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1")), "sleep": 30, "bg": 30}],
        session_timeout_seconds=1,
    )
    h.add_trigger()
    t0 = time.monotonic()
    await h.settle()
    assert time.monotonic() - t0 < 12
    assert h.slots() == 0


# --- announce -------------------------------------------------------------------------------


async def test_announce_posts_and_updates_without_delaying_start(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    ws = workspace_config.model_copy(update={"announce_spawn": True})
    h = Harness(tmp_path, settings, ws, [{"lines": good_run(*handoff_lines("t1", "c-1"))}])
    h.add_trigger()
    await h.settle()
    assert len(h.plane.created) == 1 and "picking up" in h.plane.created[0]["html"]
    assert h.plane.updated and "done" in h.plane.updated[0][1]


async def test_announce_update_says_failed_to_start(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    ws = workspace_config.model_copy(update={"announce_spawn": True})
    h = Harness(tmp_path, settings, ws, [{"lines": []}], start_retries=0)
    h.add_trigger()
    await h.settle()
    assert "failed to start" in h.plane.updated[0][1]


async def test_announce_does_not_say_done_when_the_outcome_raised_an_alert(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Exit 0, but a handoff is still in doubt: the pickup comment matches the alert."""
    ws = workspace_config.model_copy(update={"announce_spawn": True})
    lines = good_run(
        *handoff_lines("t1", "c-1"),
        tool_use_line("t2", "request_handoff", sub_uuid=SUB, target_role="initiator"),
    )
    h = Harness(tmp_path, settings, ws, [{"lines": lines}])
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == ["abnormal_exit"]
    body = h.plane.updated[0][1]
    assert "done" not in body and "needs attention" in body and "abnormal_exit" in body


async def test_announce_says_done_for_a_clean_run(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    ws = workspace_config.model_copy(update={"announce_spawn": True})
    h = Harness(tmp_path, settings, ws, [{"lines": good_run(*handoff_lines("t1", "c-1"))}])
    h.add_trigger()
    await h.settle()
    assert h.alert_reasons() == [] and " done.</strong>" in h.plane.updated[0][1]


async def test_git_probe_carries_the_run_marker_and_not_codex_env(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Recovery finds every process a run started by CONDUCTOR_RUN_ID: the probe too.
    CODEX_ENV is the agent's: a GIT_DIR there must not redirect the sandbox's git dir."""
    seen = tmp_path / "git-env.json"
    git = fake_git(
        tmp_path,
        f"json.dump({{k: os.environ.get(k) for k in ('CONDUCTOR_RUN_ID', 'GIT_DIR')}},"
        f" open({str(seen)!r}, 'w'))\n",
    )
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": []}],
        start_retries=0,
        git_binary=git,
        codex_env={"GIT_DIR": "/elsewhere/.git"},
    )
    h.add_trigger()
    await h.settle()
    (run,) = h.runs()
    assert json.loads(seen.read_text()) == {
        "CONDUCTOR_RUN_ID": run["run_id"],
        "GIT_DIR": os.environ.get("GIT_DIR"),
    }


# --- codex-review findings --------------------------------------------------------------------


async def test_grace_expiry_kills_the_agent_group_instead_of_leaking_it(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """wait_idle(grace) must SIGKILL the running group; cancelling the supervisors first would
    drop the process handles before the kill step and let the agent survive shutdown."""
    import os
    import signal as _signal

    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1")), "sleep": 60, "bg": 60}],
    )
    h.add_trigger()
    await h.dispatcher.tick()
    for _ in range(100):  # wait for the process to exist
        row = h.store.one("SELECT pid FROM runs")
        if row is not None and row["pid"]:
            break
        await asyncio.sleep(0.05)
    pid = h.store.one("SELECT pid FROM runs")["pid"]
    await h.runner.wait_idle(grace_seconds=0.5)
    time.sleep(0.2)
    with __import__("contextlib").suppress(ProcessLookupError):
        os.killpg(pid, _signal.SIGKILL)  # cleanup if the test is about to fail
        raise AssertionError("agent process group survived wait_idle")


async def test_start_retry_is_not_attempted_during_shutdown(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """After shutdown began, a failed start must not spawn another attempt (codex-review P2)."""
    h = Harness(tmp_path, settings, workspace_config, [{"lines": []}], start_retries=3)
    real_sleep = h.runner._sleep

    async def stopping_sleep(delay: float) -> None:
        h.runner.stopping = True  # shutdown begins during the backoff
        await real_sleep(delay)

    h.runner._sleep = stopping_sleep
    h.add_trigger()
    await h.settle()
    assert invocations(tmp_path) == 1  # no second attempt after the stop flag


async def test_cancelled_supervisor_still_kills_its_process_group(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    import os
    import signal as _signal

    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1")), "sleep": 60, "bg": 60}],
    )
    h.add_trigger()
    await h.dispatcher.tick()
    for _ in range(100):
        row = h.store.one("SELECT pid FROM runs")
        if row is not None and row["pid"]:
            break
        await asyncio.sleep(0.05)
    pid = h.store.one("SELECT pid FROM runs")["pid"]
    for t in list(h.runner._tasks):
        t.cancel()
    await asyncio.gather(*list(h.runner._tasks), return_exceptions=True)
    # SIGKILL is sent at once, but the group leader stays a zombie until the loop reaps
    # it, and kill(0) counts zombies: wait (without blocking the loop) for no LIVE member.
    for _ in range(50):
        if not _live_group_members(pid):
            return
        await asyncio.sleep(0.1)
    with __import__("contextlib").suppress(ProcessLookupError):
        os.killpg(pid, _signal.SIGKILL)
    raise AssertionError("cancelling the supervisor left the agent group running")


def _live_group_members(pgid: int) -> list[int]:
    """PIDs of processes in group ``pgid`` that are not zombies (Linux /proc)."""
    live = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        st = proc_stat(entry.name)
        if st is not None and st.state != "Z" and st.pgrp == pgid:
            live.append(int(entry.name))
    return live


async def test_incomplete_registration_keeps_replayed_zero_for_the_next_start(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Journal registration that never became clean must be retried at startup (codex-review P2)."""
    _registration_never_clean(monkeypatch, "_on_tool_result")
    h = Harness(
        tmp_path, settings, workspace_config, [{"lines": good_run(*handoff_lines("t1", "c-1"))}]
    )
    h.add_trigger()
    await h.settle()
    assert h.store.one("SELECT replayed FROM runs")["replayed"] == 0


async def test_all_attempts_of_a_group_are_closed_when_the_group_completes(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": []}, {"lines": good_run(*handoff_lines("t1", "c-1"))}],
    )
    h.add_trigger()
    await h.settle()
    rows = h.store.all("SELECT attempt, state, outcome_done FROM runs ORDER BY attempt")
    assert [(r["attempt"], r["outcome_done"]) for r in rows] == [(0, 1), (1, 1)]


async def test_failed_attempt_stays_open_until_the_group_completes(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config, [{"lines": []}], start_retries=1)
    seen: list[int] = []
    real_sleep = h.runner._sleep

    async def spying_sleep(delay: float) -> None:
        row = h.store.one("SELECT outcome_done FROM runs WHERE attempt=0")
        seen.append(int(row["outcome_done"]))
        await real_sleep(delay)

    h.runner._sleep = spying_sleep
    h.add_trigger()
    await h.settle()
    assert seen == [0]  # open during the backoff, closed at completion
    assert h.store.one("SELECT outcome_done FROM runs WHERE attempt=0")["outcome_done"] == 1


#: environment of a run-owned helper (the probe refuses to start without the run marker);
#: a per-session id, so a recovery test of another session never takes it for its own
RUN_ENV = spawn_env("testws", f"run-{uuid4().hex}")


async def test_codex_sandbox_opens_the_git_common_dir_git_reports(tmp_path: Path) -> None:
    common = tmp_path / "repo" / ".git"
    git = fake_git(tmp_path, f"print({str(common)!r})\n")
    cwd = tmp_path / "repo" / ".claude" / "worktrees" / "task"
    assert await codex_sandbox_args(cwd, env=RUN_ENV, git=git) == [
        "-c",
        "sandbox_workspace_write.network_access=true",
        "-c",
        f"sandbox_workspace_write.writable_roots={json.dumps([str(common)])}",
    ]
    assert json.loads((tmp_path / "fake_git-argv.json").read_text()) == [
        "-C",
        str(cwd),
        "rev-parse",
        "--path-format=absolute",
        "--git-common-dir",
    ]


@pytest.mark.parametrize(
    "path",
    [
        "/work/repo/.git",
        "/work/repo-📦/.git",
        '/work/a"b\\c/.git',
        "/work/del\x7fx/.git",
        "/work/store/git-data ",
    ],
    ids=["ascii", "emoji", "quote", "del", "trailing-space"],
)
async def test_codex_sandbox_writable_root_is_a_toml_array_of_the_path(
    tmp_path: Path, path: str
) -> None:
    """Codex parses ``-c`` values as TOML: the value must load back as the one-path array."""
    import tomllib

    git = fake_git(tmp_path, f"print({path!r})\n")
    args = await codex_sandbox_args(tmp_path, env=RUN_ENV, git=git)
    key, value = args[-1].split("=", 1)
    assert key == "sandbox_workspace_write.writable_roots"
    assert tomllib.loads(f"v = {value}")["v"] == [path]


async def test_codex_sandbox_without_a_repository_or_git_opens_nothing(tmp_path: Path) -> None:
    network_only = ["-c", "sandbox_workspace_write.network_access=true"]
    not_a_repo = fake_git(tmp_path, "sys.exit(128)\n")
    assert await codex_sandbox_args(tmp_path, env=RUN_ENV, git=not_a_repo) == network_only
    assert (
        await codex_sandbox_args(tmp_path, env=RUN_ENV, git=str(tmp_path / "no-git"))
        == network_only
    )


async def test_codex_sandbox_adds_the_configured_roots_after_the_git_dir(tmp_path: Path) -> None:
    import tomllib

    common = tmp_path / "repo" / ".git"
    git = fake_git(tmp_path, f"print({str(common)!r})\n")
    extra = [Path("/home/u/e2e-stands"), Path("/run/user/1000/fnm_multishells")]
    args = await codex_sandbox_args(tmp_path, env=RUN_ENV, git=git, extra_roots=extra)
    key, value = args[-1].split("=", 1)
    assert key == "sandbox_workspace_write.writable_roots"
    assert tomllib.loads(f"v = {value}")["v"] == [str(common), *map(str, extra)]


async def test_codex_sandbox_outside_a_repository_still_opens_the_configured_roots(
    tmp_path: Path,
) -> None:
    not_a_repo = fake_git(tmp_path, "sys.exit(128)\n")
    args = await codex_sandbox_args(
        tmp_path, env=RUN_ENV, git=not_a_repo, extra_roots=[Path("/srv/stands")]
    )
    assert args == [
        "-c",
        "sandbox_workspace_write.network_access=true",
        "-c",
        f"sandbox_workspace_write.writable_roots={json.dumps(['/srv/stands'])}",
    ]


async def test_codex_run_gets_the_configured_roots_and_env_a_claude_run_does_not(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    argv_copy = tmp_path / "codex-argv.json"
    env_copy = tmp_path / "codex-env.json"
    claude_env = tmp_path / "claude-env.json"
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [{"lines": good_run(*handoff_lines("t1", "c-1"))}],
        argv_file=argv_copy,
        env_file=env_copy,
        env_keys=("GIT_SSH_COMMAND", "CONDUCTOR_RUN_ID", "WORKSPACE_SLUG"),
        codex_writable_roots=[Path("/srv/stands")],
        codex_env={"GIT_SSH_COMMAND": "ssh -F /home/u/.ssh/config"},
    )
    h.add_trigger()
    await h.settle()
    assert f"sandbox_workspace_write.writable_roots={json.dumps(['/srv/stands'])}" in json.loads(
        argv_copy.read_text()
    )
    env = json.loads(env_copy.read_text())
    assert env["GIT_SSH_COMMAND"] == "ssh -F /home/u/.ssh/config"
    assert env["CONDUCTOR_RUN_ID"] and env["WORKSPACE_SLUG"]

    claude_bin = fake_agent_cli(
        tmp_path,
        [{"lines": good_run(*handoff_lines("t1", "c-1"))}],
        name="fake_claude_env",
        env_file=claude_env,
        env_keys=("GIT_SSH_COMMAND",),
    )
    (tmp_path / "claude").mkdir()
    h2 = Harness(
        tmp_path / "claude",
        settings,
        workspace_config,
        claude_binary=claude_bin,
        codex_env={"GIT_SSH_COMMAND": "ssh -F /home/u/.ssh/config"},
    )
    h2.add_trigger()
    await h2.settle()
    # a Claude run's environment is the conductor's own: codex_env never reaches it
    assert json.loads(claude_env.read_text()).get("GIT_SSH_COMMAND") == os.environ.get(
        "GIT_SSH_COMMAND"
    )


async def test_git_probe_timeout_and_cancel_kill_its_whole_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kill_after_test: TrackedPids
) -> None:
    import plane_conductor.runner as runner_mod

    pid_file = tmp_path / "bg.pid"
    hang = fake_git(
        tmp_path,
        # the child ignores SIGTERM and writes its pid once that is in place
        "subprocess.Popen([sys.executable, '-I', '-c', 'import os, signal, sys, time;"
        " signal.signal(signal.SIGTERM, signal.SIG_IGN);"
        ' open(sys.argv[1], "w").write(str(os.getpid())); time.sleep(30)\','
        f" {str(pid_file)!r}], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        f"while not os.path.exists({str(pid_file)!r}): time.sleep(0.01)\n"
        "time.sleep(30)\n",
    )

    async def launched() -> int:
        """The descendant's pid, registered for cleanup as soon as it exists."""
        for _ in range(200):
            if pid_file.exists() and pid_file.read_text():
                break
            await asyncio.sleep(0.02)
        kill_after_test.append(int(pid_file.read_text()))
        return kill_after_test[-1]

    monkeypatch.setattr(runner_mod, "GIT_PROBE_TIMEOUT", 1.0)
    t0 = time.monotonic()
    task = asyncio.create_task(codex_sandbox_args(tmp_path, env=RUN_ENV, git=hang))
    child = await launched()
    assert await task == ["-c", "sandbox_workspace_write.network_access=true"]
    # probe timeout + the 5 s TERM→KILL grace for the TERM-proof child, not the 30 s sleep
    assert time.monotonic() - t0 < runner_mod.TERM_GRACE_SECONDS + 5
    await _assert_gone(child)

    pid_file.unlink()
    monkeypatch.setattr(runner_mod, "GIT_PROBE_TIMEOUT", 30.0)
    task = asyncio.create_task(codex_sandbox_args(tmp_path, env=RUN_ENV, git=hang))
    await launched()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await _assert_gone(kill_after_test[-1])


async def test_bounded_helper_is_reaped_on_timeout_and_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A torn-down helper leaves with its exit code collected: an unreaped one is still
    "running" to asyncio, and its ``Popen`` warns when garbage-collected."""
    import plane_conductor.runner as runner_mod

    started: list[asyncio.subprocess.Process] = []
    real_launch = runner_mod.launch_run_process

    async def recording_launch(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        started.append(await real_launch(*args, **kwargs))
        return started[-1]

    monkeypatch.setattr(runner_mod, "launch_run_process", recording_launch)
    script = tmp_path / "sleeper.sh"
    script.write_text("#!/bin/sh\nexec /bin/sleep 30\n")
    script.chmod(0o755)
    sleeper = [str(script)]

    assert await runner_mod.run_bounded(sleeper, env=RUN_ENV, timeout=0.3) is None
    assert started[-1].returncode is not None

    task = asyncio.create_task(runner_mod.run_bounded(sleeper, env=RUN_ENV, timeout=30))
    while not started or len(started) < 2:
        await asyncio.sleep(0.02)
    await asyncio.sleep(0.2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert started[-1].returncode is not None


async def test_bounded_helper_keeps_its_group_owned_until_the_kill_lands(
    tmp_path: Path, kill_after_test: TrackedPids
) -> None:
    """The helper exits at once, leaving a TERM-proof child (stdout closed, so communicate()
    returns). A cancel during the teardown must neither stop the SIGKILL nor drop the group
    from the registry shutdown kills while the child still runs."""
    import plane_conductor.runner as runner_mod

    pid_file = tmp_path / "child.pid"
    helper = fake_git(
        tmp_path,
        # the child ignores SIGTERM, holds no pipe of the helper, and writes its pid
        "subprocess.Popen([sys.executable, '-I', '-c', 'import os, signal, sys, time;"
        " signal.signal(signal.SIGTERM, signal.SIG_IGN);"
        ' open(sys.argv[1], "w").write(str(os.getpid())); time.sleep(60)\','
        f" {str(pid_file)!r}], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        f"while not os.path.exists({str(pid_file)!r}): time.sleep(0.01)\n",
        "helper",
    )
    owned: dict[int, asyncio.subprocess.Process] = {}
    task = asyncio.create_task(
        runner_mod.run_bounded([helper], env=RUN_ENV, timeout=30, owned=owned)
    )
    for _ in range(300):
        if pid_file.exists() and pid_file.read_text().strip():
            break
        await asyncio.sleep(0.01)
    child = int(pid_file.read_text())
    kill_after_test.append(child)
    await asyncio.sleep(0.3)  # the helper has exited: the teardown is waiting on the child
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert running(child) and len(owned) == 1  # still owned while it runs
    t0 = time.monotonic()
    while owned and time.monotonic() - t0 < runner_mod.TERM_GRACE_SECONDS + 3:
        await asyncio.sleep(0.05)
    assert owned == {} and not running(child)


async def test_shutdown_tears_down_a_running_git_probe(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
    kill_after_test: TrackedPids,
) -> None:
    """The probe's group is a run-owned group like the agent's: shutdown kills it at once."""
    import plane_conductor.runner as runner_mod

    started = tmp_path / "git.pid"
    git = fake_git(
        tmp_path, f"open({str(started)!r}, 'w').write(str(os.getpid()))\ntime.sleep(60)\n"
    )
    monkeypatch.setattr(runner_mod, "GIT_PROBE_TIMEOUT", 60.0)
    h = _codex_harness(
        tmp_path, settings, workspace_config, [{"lines": []}], start_retries=0, git_binary=git
    )
    h.add_trigger()
    await h.dispatcher.tick()
    for _ in range(200):
        if started.exists() and started.read_text():
            break
        await asyncio.sleep(0.05)
    kill_after_test.append(int(started.read_text()))
    t0 = time.monotonic()
    await h.runner.wait_idle(grace_seconds=0.3)
    assert time.monotonic() - t0 < 5
    await _assert_gone(kill_after_test[-1])
    assert invocations(tmp_path, "fake_codex") == 0


def test_kill_after_test_holds_the_process_not_its_pid(
    tmp_path: Path, kill_after_test: TrackedPids, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The start time is taken when the pid is added: a process already gone, or a pid now
    held by another process, is never signalled at teardown."""
    import subprocess

    import tests.helpers as helpers_mod

    sleeper = tmp_path / "sleeper.sh"
    sleeper.write_text("#!/bin/sh\nexec /bin/sleep 30\n")  # exec: the pid stays the sleeper's
    sleeper.chmod(0o755)
    live = subprocess.Popen([str(sleeper)])
    gone = subprocess.Popen(["/bin/true"])
    gone.wait()
    kill_after_test.append(live.pid)
    kill_after_test.append(gone.pid)
    assert kill_after_test.same_process(live.pid)
    assert not kill_after_test.same_process(gone.pid)
    real = helpers_mod.proc_stat

    def reused(pid: int | str) -> helpers_mod.ProcStat | None:
        st = real(pid)
        return None if st is None else helpers_mod.ProcStat(st.state, st.pgrp, "another")

    monkeypatch.setattr(helpers_mod, "proc_stat", reused)
    assert not kill_after_test.same_process(live.pid)  # the pid now held by another process
    monkeypatch.undo()
    live.kill()
    live.wait()


async def _assert_gone(pid: int) -> None:
    """The probe returned only after its whole group was gone (a TERM-proof child too):
    stopped at once — a zombie awaiting its reaper counts as stopped."""
    for _ in range(20):
        if not running(pid):
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"process {pid} survived")


async def test_a_term_proof_descendant_is_killed_five_seconds_after_the_first_term(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    kill_after_test: TrackedPids,
) -> None:
    """The watchdog TERMs the group; the agent exits, its child ignores TERM. The child gets
    SIGKILL on the 5 s grace counted from that first TERM — not on a fresh cleanup timer."""
    import plane_conductor.runner as runner_mod

    pid_file = tmp_path / "bg.pid"
    attempt = {"lines": [], "sleep": 30, "bg": 60, "bg_stderr_only": True}
    attempt["bg_pid_file"] = str(pid_file)
    h = _codex_harness(
        tmp_path,
        settings,
        workspace_config,
        [attempt],
        start_retries=0,
        start_no_tower_timeout_seconds=0.5,
    )
    h.add_trigger()
    await h.dispatcher.tick()
    for _ in range(200):
        if pid_file.exists() and pid_file.read_text():
            break
        await asyncio.sleep(0.02)
    child = int(pid_file.read_text())
    kill_after_test.append(child)
    term_file = Path(f"{pid_file}.term")
    for _ in range(300):  # the watchdog's TERM (0.5 s)
        if term_file.exists() and term_file.read_text():
            break
        await asyncio.sleep(0.02)
    first_term = float(term_file.read_text())
    grace = runner_mod.TERM_GRACE_SECONDS
    # no SIGKILL before the grace is up …
    await asyncio.sleep(max(0.0, first_term + grace - 1.0 - time.time()))
    assert running(child)
    await h.settle()
    # … and the KILL lands right after it (polling), far below the 15 s cleanup timer
    assert not running(child)
    assert time.time() - first_term < grace + 2.0
    assert h.slots() == 0


async def test_stderr_copier_reports_a_log_write_failure_once_and_keeps_draining(
    log_capture: Callable[[ModuleType], LogRecorder],
) -> None:
    import plane_conductor.runner as runner_mod
    from plane_conductor.runner import RunFileWriter, Runner

    logs = log_capture(runner_mod)
    reader = asyncio.StreamReader()
    reader.feed_data(b"one\ntwo\nthree\n")
    reader.feed_eof()

    class Proc:
        stderr = reader

    class Full:
        def write(self, _data: bytes) -> None:
            raise OSError(28, "No space left on device")

    await asyncio.wait_for(Runner._copy_stderr(Proc(), RunFileWriter(Full(), "R1")), timeout=5)
    assert reader.at_eof()
    assert logs.records == [
        {"event": "run_log_write_failed", "run_id": "R1", "stream": "stderr", "error": "OSError"}
    ]


def test_run_file_writer_reports_the_first_failure_per_stream(
    log_capture: Callable[[ModuleType], LogRecorder],
) -> None:
    """One writer for the run log and the journal: stdout and stderr failures are each
    reported once, and every write after a failure still tries (and reports nothing)."""
    import plane_conductor.runner as runner_mod
    from plane_conductor.runner import RunFileWriter

    logs = log_capture(runner_mod)

    class Full:
        def write(self, _data: bytes) -> None:
            raise OSError(28, "No space left on device")

    writer = RunFileWriter(Full(), "R1")
    results = [writer.write(b"x", stream=s) for s in ("stdout", "stdout", "stderr", "stdout")]
    assert results == [False] * 4
    assert [r["stream"] for r in logs.records] == ["stdout", "stderr"]
