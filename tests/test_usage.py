# mypy: disable-error-code="arg-type, dict-item, unused-ignore, attr-defined"
"""Token usage tracking across Claude, Codex, and Antigravity (``agy``) runtimes."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
from typer.testing import CliRunner

from plane_conductor.cli import app as cli_app
from plane_conductor.conductor_config import AgentDef, WorkspaceConfig
from plane_conductor.config import Settings
from plane_conductor.exceptions import PlaneAPIError
from plane_conductor.recovery import recover
from plane_conductor.runner import journal_path
from plane_conductor.store import Store, record_run_usage
from plane_conductor.stream import (
    EV_AGENT_ERROR,
    EV_TOWER_CALL,
    StreamRegistrar,
    journal_line,
    replay_journal,
)
from plane_conductor.usage_sync import MARKER_PREFIX, format_tokens
from plane_conductor.webhook import build_router
from tests.helpers import (
    ISSUE,
    ROOT,
    SUB,
    Harness,
    fake_agent_cli,
    good_run,
    handoff_lines,
    init_line,
)

FIXTURES = Path(__file__).parent / "fixtures"


def _reg(
    tmp_path: Path, ws: WorkspaceConfig, run_id: str = "R1", *, default_model: str = ""
) -> tuple[Store, StreamRegistrar]:
    store = Store(tmp_path / "c.db")
    store.execute(
        "INSERT INTO runs(run_id, group_id, workspace, plane_base_url, project_id, nickname,"
        " root_id, issue_id, state, started_at) VALUES(?,?,?,?,?,?,?,?, 'running', 1)",
        (
            run_id,
            "g",
            ws.workspace_slug,
            ws.plane_base_url,
            str(ws.project_id),
            "rinzler",
            ROOT,
            ISSUE,
        ),
    )
    return store, StreamRegistrar(
        store, run_id, {ws.workspace_slug: ws}, default_model=default_model
    )


# ---------------------------------------------------------------------------
# Stream usage parsing: Claude, Codex, Antigravity (agy)
# ---------------------------------------------------------------------------


def test_claude_fixture_extracts_model_and_tokens(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _, reg = _reg(tmp_path, workspace_config)
    for line in (FIXTURES / "claude_stream_2.1.317.ndjson").read_text().splitlines():
        reg.feed(line)
    u = reg.usage
    assert u.has_usage is True
    assert u.model == "claude-opus-5-5"
    assert u.input_tokens == 2
    assert u.output_tokens == 4
    assert u.cache_read_tokens == 11382
    assert u.cache_write_tokens == 26070
    assert u.total_tokens == 2 + 4 + 11382 + 26070


def test_claude_dedupes_assistant_message_id_and_prefers_result_model_usage(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _, reg = _reg(tmp_path, workspace_config)
    reg.feed(init_line())
    # Same message.id emitted twice (e.g. text block then tool_use block): counted once.
    msg1_a = json.dumps(
        {
            "type": "assistant",
            "message": {
                "id": "msg_1",
                "model": "claude-sonnet-4-6",
                "usage": {"input_tokens": 100, "output_tokens": 10, "cache_read_input_tokens": 500},
                "content": [],
            },
        }
    )
    msg1_b = json.dumps(
        {
            "type": "assistant",
            "message": {
                "id": "msg_1",
                "model": "claude-sonnet-4-6",
                "usage": {"input_tokens": 100, "output_tokens": 40, "cache_read_input_tokens": 500},
                "content": [],
            },
        }
    )
    reg.feed(msg1_a)
    reg.feed(msg1_b)
    partial = reg.usage
    assert partial.input_tokens == 100
    assert partial.output_tokens == 40
    assert partial.cache_read_tokens == 500

    # Authoritative final result with modelUsage (main + subagent model) overrides assistant sum.
    res = json.dumps(
        {
            "type": "result",
            "subtype": "success",
            "is_error": False,
            "result": "ok",
            "modelUsage": {
                "claude-sonnet-4-6": {
                    "inputTokens": 200,
                    "outputTokens": 80,
                    "cacheReadInputTokens": 1000,
                    "cacheCreationInputTokens": 300,
                    "thinkingTokens": 15,
                },
                "claude-haiku-4-5": {
                    "inputTokens": 50,
                    "outputTokens": 20,
                    "cacheReadInputTokens": 0,
                    "cacheCreationInputTokens": 0,
                },
            },
        }
    )
    reg.feed(res)
    final = reg.usage
    assert final.input_tokens == 250
    assert final.output_tokens == 100
    assert final.cache_read_tokens == 1000
    assert final.cache_write_tokens == 300
    assert final.thinking_tokens == 15
    assert final.model == "claude-sonnet-4-6"
    assert set(final.by_model) == {"claude-sonnet-4-6", "claude-haiku-4-5"}


def test_codex_fixture_subtracts_cached_input_and_registers_handoff(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config, default_model="gpt-5.4")
    for line in (FIXTURES / "codex_stream.ndjson").read_text().splitlines():
        reg.feed(line)
    assert reg.tower_seen
    row = store.one("SELECT state, comment_id FROM handoffs")
    assert row["state"] == "posted" and row["comment_id"] == "c-codex-1"
    u = reg.usage
    assert u.has_usage is True
    assert u.model == "gpt-5.4"
    # Codex raw input_tokens (15371) includes cached_input_tokens (5888).
    assert u.input_tokens == 15371 - 5888
    assert u.cache_read_tokens == 5888
    assert u.cache_write_tokens == 0
    assert u.output_tokens == 5
    assert u.total_tokens == 15371 + 5


def test_agy_fixture_parses_usage_and_mcp_handoff(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config, default_model="gemini-neon")
    events = [
        ev
        for line in (FIXTURES / "agy_stream.ndjson").read_text().splitlines()
        for ev in reg.feed(line)
    ]
    assert (EV_TOWER_CALL, "request_handoff") in events
    assert reg.tower_seen
    row = store.one("SELECT state, comment_id FROM handoffs")
    assert row["state"] == "posted" and row["comment_id"] == "c-agy-1"
    u = reg.usage
    assert u.has_usage is True
    assert u.model == "gemini-neon"
    assert u.input_tokens == 18817
    assert u.output_tokens == 771
    assert u.cache_read_tokens == 12687
    assert u.thinking_tokens == 693


def test_agy_partial_stream_without_result_sums_steps_and_error_sets_agent_error(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _, reg = _reg(tmp_path, workspace_config)
    lines = (FIXTURES / "agy_stream.ndjson").read_text().splitlines()
    for line in lines[:-1]:  # drop final result
        reg.feed(line)
    u = reg.usage
    assert u.has_usage is True
    assert u.input_tokens == 14884 + 3933
    assert u.output_tokens == 689 + 82
    assert u.cache_read_tokens == 12687

    events = reg.feed(
        json.dumps(
            {
                "event": "result",
                "result": {"status": "ERROR", "error": "quota exceeded", "usage": {}},
            }
        )
    )
    assert any(k == EV_AGENT_ERROR and "quota exceeded" in d for k, d in events)
    assert reg.codex_error is not None and "quota exceeded" in reg.codex_error


def test_journal_line_preserves_usage_and_agy_tower_while_redacting_secrets(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """Nested usage dicts like ``output_tokens_details`` must survive journal redaction."""
    claude_result = json.dumps(
        {
            "type": "result",
            "subtype": "success",
            "result": "Bearer secret_token_value_12345",
            "usage": {
                "input_tokens": 2,
                "output_tokens": 4,
                "cache_read_input_tokens": 100,
                "cache_creation_input_tokens": 200,
                "output_tokens_details": {"thinking_tokens": 3},
            },
            "modelUsage": {
                "claude-opus-5-6": {
                    "inputTokens": 2,
                    "outputTokens": 4,
                    "cacheReadInputTokens": 100,
                    "cacheCreationInputTokens": 200,
                    "thinkingTokens": 3,
                }
            },
        }
    ).encode()
    cleaned = json.loads(journal_line(claude_result))
    assert "secret_token_value_12345" not in cleaned["result"]
    assert cleaned["usage"]["output_tokens_details"] == {"thinking_tokens": 3}
    assert cleaned["modelUsage"]["claude-opus-5-6"]["thinkingTokens"] == 3

    # Replay journaled agy fixture: handoff and usage both survive redaction intact.
    j = tmp_path / "agy.ndjson"
    raw_lines = (FIXTURES / "agy_stream.ndjson").read_bytes().splitlines()
    j.write_bytes(b"".join(journal_line(line) for line in raw_lines))
    store, _ = _reg(tmp_path, workspace_config, run_id="R-AGY")
    replayed = replay_journal(
        store, "R-AGY", {workspace_config.workspace_slug: workspace_config}, j
    )
    assert replayed.tower_seen
    assert replayed.usage.input_tokens == 18817
    assert replayed.usage.cache_read_tokens == 12687
    assert (
        store.one("SELECT comment_id FROM handoffs WHERE run_id='R-AGY'")["comment_id"] == "c-agy-1"
    )


# ---------------------------------------------------------------------------
# Config + Runner end-to-end (agy runtime + per-run announce + DB persistence)
# ---------------------------------------------------------------------------


def test_agent_def_accepts_agy_and_rejects_codex_implementer() -> None:
    a = AgentDef(nickname="gem", prompt_role="reviewer", runtime="agy", model="gemini-neon")
    assert a.runtime == "agy" and a.model == "gemini-neon"
    with pytest.raises(ValidationError):
        AgentDef(nickname="gem", prompt_role="reviewer", runtime="agy", implementer="codex")


async def test_agy_runtime_launch_persists_usage_and_updates_announce(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    argv_file = tmp_path / "agy-argv.json"
    agy_lines = (FIXTURES / "agy_stream.ndjson").read_text().splitlines()
    fake_agy = fake_agent_cli(
        tmp_path,
        [{"lines": agy_lines}],
        name="fake_agy",
        read_stdin=False,
        argv_file=argv_file,
    )
    agents = [
        a.model_copy(update={"runtime": "agy", "model": "gemini-neon"})
        if a.nickname == "rinzler"
        else a
        for a in workspace_config.agents
    ]
    ws = workspace_config.model_copy(update={"agents": agents, "announce_spawn": True})
    h = Harness(tmp_path, settings, ws, agy_binary=fake_agy)
    h.plane.parents[SUB] = ROOT
    h.add_trigger("rinzler", issue=SUB, root=ROOT)
    await h.settle()

    argv = json.loads(argv_file.read_text())
    assert argv[:5] == [
        "--agent",
        "python-developer",
        "--dangerously-skip-permissions",
        "--output-format",
        "stream-json",
    ]
    assert "--model" in argv and "gemini-neon" in argv
    assert argv[-2] == "--print" and "Runtime: agy" in argv[-1]

    # Per-run announce comment includes runtime, model, and tokens.
    assert h.plane.updated
    announce_html = h.plane.updated[0][1]
    assert "done.</strong>" in announce_html
    assert "agy (gemini-neon)" in announce_html
    assert "18.8k" in announce_html and "12.7k" in announce_html

    # SQLite run_usage and root_usage_sync populated.
    u_row = h.store.one("SELECT * FROM run_usage")
    assert u_row is not None
    assert u_row["runtime"] == "agy"
    assert u_row["model"] == "gemini-neon"
    assert u_row["role"] == "python-developer"
    assert u_row["status"] == "ok"
    assert u_row["input_tokens"] == 18817
    assert u_row["cache_read_tokens"] == 12687
    assert u_row["output_tokens"] == 771

    sync_row = h.store.one("SELECT * FROM root_usage_sync WHERE root_id=?", (ROOT,))
    assert sync_row is not None and sync_row["dirty"] == 1


async def test_agy_runtime_injects_role_overlay_and_skills_when_plugin_installed(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """When installed_plugins.json exists, runtime: agy injects role body + runtimes/agy.md + Skills:."""
    plugin_root = tmp_path / "plugin-cache" / "sdlc-agents"
    (plugin_root / "agents").mkdir(parents=True)
    (plugin_root / "runtimes").mkdir(parents=True)
    for skill in (
        "agent-base",
        "plane-operations",
        "artifact-templates",
        "step-execution-discipline",
        "code-review-discipline",
    ):
        sdir = plugin_root / "skills" / skill
        sdir.mkdir(parents=True)
        (sdir / "SKILL.md").write_text(f"# {skill}\n", encoding="utf-8")
    (plugin_root / "agents" / "python-developer.md").write_text(
        "---\nname: python-developer\ndescription: Python coder\n---\n\n# Python Coder Role\n",
        encoding="utf-8",
    )
    (plugin_root / "runtimes" / "agy.md").write_text(
        "# Runtime: Antigravity (`agy`)\nUse read_file and invoke_subagent.\n",
        encoding="utf-8",
    )
    settings.claude_installed_plugins.parent.mkdir(parents=True, exist_ok=True)
    settings.claude_installed_plugins.write_text(
        json.dumps(
            {
                "version": 2,
                "plugins": {
                    "sdlc-agents@sdlc-agents-marketplace": [
                        {"scope": "user", "installPath": str(plugin_root), "version": "0.8.1"}
                    ]
                },
            }
        ),
        encoding="utf-8",
    )

    argv_file = tmp_path / "agy-overlay-argv.json"
    agy_lines = (FIXTURES / "agy_stream.ndjson").read_text().splitlines()
    fake_agy = fake_agent_cli(
        tmp_path,
        [{"lines": agy_lines}],
        name="fake_agy",
        read_stdin=False,
        argv_file=argv_file,
    )
    agents = [
        a.model_copy(
            update={
                "prompt_role": "sdlc-agents:python-developer",
                "runtime": "agy",
                "model": "gemini-neon",
            }
        )
        if a.nickname == "rinzler"
        else a
        for a in workspace_config.agents
    ]
    ws = workspace_config.model_copy(update={"agents": agents})
    h = Harness(tmp_path, settings, ws, agy_binary=fake_agy)
    h.plane.parents[SUB] = ROOT
    h.add_trigger("rinzler", issue=SUB, root=ROOT)
    await h.settle()

    argv = json.loads(argv_file.read_text())
    assert "--agent" not in argv
    assert argv[:3] == ["--dangerously-skip-permissions", "--output-format", "stream-json"]
    assert argv[-2] == "--print"
    injected = argv[-1]
    assert "Runtime: agy" in injected
    assert "# Python Coder Role" in injected
    assert "# Runtime: Antigravity (`agy`)" in injected
    assert "Skills:\n" in injected
    assert f"agent-base: {plugin_root / 'skills' / 'agent-base' / 'SKILL.md'}" in injected


async def test_agy_runtime_falls_back_to_native_agent_when_overlay_missing_and_avoids_e2big(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Unrelated Claude plugins fall back to `agy --agent`; >64 KiB roles pass paths, not inline."""
    # Case 1: installed_plugins.json exists with an unrelated plugin (no sdlc-agents/agy.md).
    other_root = tmp_path / "plugin-cache" / "other-plugin"
    other_root.mkdir(parents=True)
    settings.claude_installed_plugins.parent.mkdir(parents=True, exist_ok=True)
    settings.claude_installed_plugins.write_text(
        json.dumps(
            {
                "version": 2,
                "plugins": {
                    "other@mkt": [
                        {"scope": "user", "installPath": str(other_root), "version": "1.0.0"}
                    ]
                },
            }
        ),
        encoding="utf-8",
    )

    argv_file = tmp_path / "agy-native-argv.json"
    agy_lines = (FIXTURES / "agy_stream.ndjson").read_text().splitlines()
    fake_agy = fake_agent_cli(
        tmp_path,
        [{"lines": agy_lines}],
        name="fake_agy",
        read_stdin=False,
        argv_file=argv_file,
    )
    agents = [
        a.model_copy(update={"prompt_role": "sdlc-agents:reviewer", "runtime": "agy"})
        if a.nickname == "rinzler"
        else a
        for a in workspace_config.agents
    ]
    ws = workspace_config.model_copy(update={"agents": agents})
    h = Harness(tmp_path, settings, ws, agy_binary=fake_agy)
    h.plane.parents[SUB] = ROOT
    h.add_trigger("rinzler", issue=SUB, root=ROOT)
    await h.settle()

    native_argv = json.loads(argv_file.read_text())
    assert native_argv[:2] == ["--agent", "reviewer"]

    # Case 2: oversized (>128 KiB) role with runtimes/agy.md uses path references (<64 KiB argv).
    plugin_root = tmp_path / "plugin-cache" / "sdlc-agents"
    (plugin_root / "agents").mkdir(parents=True)
    (plugin_root / "runtimes").mkdir(parents=True)
    huge_role = plugin_root / "agents" / "reviewer.md"
    huge_role.write_text(
        "---\nname: reviewer\ndescription: Huge role\n---\n\n" + ("X" * 140_000) + "\n",
        encoding="utf-8",
    )
    (plugin_root / "runtimes" / "agy.md").write_text("# AGY overlay\n", encoding="utf-8")
    settings.claude_installed_plugins.write_text(
        json.dumps(
            {
                "version": 2,
                "plugins": {
                    "sdlc-agents@mkt": [
                        {"scope": "user", "installPath": str(plugin_root), "version": "0.8.1"}
                    ]
                },
            }
        ),
        encoding="utf-8",
    )
    argv_file2 = tmp_path / "agy-huge-argv.json"
    fake_agy2 = fake_agent_cli(
        tmp_path,
        [{"lines": agy_lines}],
        name="fake_agy2",
        read_stdin=False,
        argv_file=argv_file2,
    )
    h2 = Harness(tmp_path, settings, ws, agy_binary=fake_agy2)
    h2.plane.parents[SUB] = ROOT
    h2.add_trigger("rinzler", issue=SUB, root=ROOT, comment_id="cm2")
    await h2.settle()

    huge_argv = json.loads(argv_file2.read_text())
    assert "--agent" not in huge_argv
    assert len(huge_argv[-1].encode("utf-8")) < 8_192
    assert f"Role prompt: {huge_role}" in huge_argv[-1]
    assert f"Runtime overrides: {plugin_root / 'runtimes' / 'agy.md'}" in huge_argv[-1]


# ---------------------------------------------------------------------------
# Recovery preserves partial usage
# ---------------------------------------------------------------------------


def test_recovery_records_lost_run_usage_from_journal(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    h.store.execute(
        "INSERT INTO runs(run_id, group_id, workspace, plane_base_url, project_id, nickname,"
        " root_id, issue_id, state, started_at) VALUES(?,?,?,?,?,?,?,?, 'running', 100.0)",
        (
            "R-LOST",
            "g-lost",
            "testws",
            h.ws.plane_base_url,
            str(h.ws.project_id),
            "rinzler",
            ROOT,
            SUB,
        ),
    )
    j = journal_path(h.settings.state_dir, "R-LOST")
    j.parent.mkdir(parents=True)
    j.write_text((FIXTURES / "claude_stream_2.1.317.ndjson").read_text())

    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    row = h.store.one("SELECT * FROM run_usage WHERE run_id='R-LOST'")
    assert row is not None
    assert row["status"] == "lost"
    assert row["model"] == "claude-opus-5-5"
    assert row["cache_write_tokens"] == 26070
    assert h.store.one("SELECT dirty FROM root_usage_sync WHERE root_id=?", (ROOT,))["dirty"] == 1


# ---------------------------------------------------------------------------
# Root summary sync in Plane + webhook loop guard
# ---------------------------------------------------------------------------


async def test_root_usage_summary_creates_once_and_updates_in_place(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    with h.store.tx() as c:
        record_run_usage(
            c,
            run_id="r1",
            group_id="g1",
            attempt=0,
            workspace="testws",
            plane_base_url=h.ws.plane_base_url,
            project_id=str(h.ws.project_id),
            root_id=ROOT,
            issue_id=SUB,
            nickname="sark",
            role="system-analyst",
            runtime="claude",
            model="claude-opus-4-6",
            input_tokens=12_300,
            output_tokens=8_100,
            cache_read_tokens=410_000,
            cache_write_tokens=52_000,
            thinking_tokens=0,
            model_breakdown={},
            duration_s=125.0,
            status="ok",
            started_at=1000.0,
            ended_at=1125.0,
        )
    await h.watcher.sync_usage_summaries()
    assert len(h.plane.created) == 1
    first = h.plane.created[0]
    assert first["issue"] == ROOT
    assert first["external_id"] == f"usage:{ROOT}"
    assert f"{MARKER_PREFIX}{ROOT}" in first["html"]
    assert "@sark" in first["html"] and "1 run" in first["html"]
    assert "410k" in first["html"] and "claude-opus-4-6" in first["html"]
    assert h.store.one("SELECT dirty, comment_id FROM root_usage_sync")["dirty"] == 0

    # Second run on same root updates the SAME comment in-place (no new comment).
    with h.store.tx() as c:
        record_run_usage(
            c,
            run_id="r2",
            group_id="g2",
            attempt=0,
            workspace="testws",
            plane_base_url=h.ws.plane_base_url,
            project_id=str(h.ws.project_id),
            root_id=ROOT,
            issue_id=SUB,
            nickname="rinzler",
            role="python-developer",
            runtime="codex",
            model="gpt-5.4",
            input_tokens=18_500,
            output_tokens=9_400,
            cache_read_tokens=520_000,
            cache_write_tokens=0,
            thinking_tokens=0,
            model_breakdown={},
            duration_s=200.0,
            status="ok",
            started_at=1200.0,
            ended_at=1400.0,
        )
    await h.watcher.sync_usage_summaries()
    assert len(h.plane.created) == 1  # still only 1 comment created
    assert len(h.plane.updated) == 1
    cid, updated_html = h.plane.updated[0]
    assert cid == first["id"]
    assert "2 runs" in updated_html
    assert "@rinzler" in updated_html and "codex" in updated_html
    assert "By runtime:" in updated_html


async def test_root_usage_sync_recovers_from_409_and_transient_errors(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    with h.store.tx() as c:
        record_run_usage(
            c,
            run_id="r1",
            group_id="g1",
            attempt=0,
            workspace="testws",
            plane_base_url=h.ws.plane_base_url,
            project_id=str(h.ws.project_id),
            root_id=ROOT,
            issue_id=SUB,
            nickname="rinzler",
            role="python-developer",
            runtime="claude",
            model="claude-sonnet-4-6",
            input_tokens=1000,
            output_tokens=200,
            cache_read_tokens=5000,
            cache_write_tokens=0,
            thinking_tokens=0,
            model_breakdown={},
            duration_s=30.0,
            status="ok",
            started_at=100.0,
            ended_at=130.0,
        )
    h.plane.create_failures.append(PlaneAPIError(503, "unavailable", method="POST"))
    await h.watcher.sync_usage_summaries()
    row = h.store.one("SELECT dirty, attempts FROM root_usage_sync")
    assert row["dirty"] == 1 and row["attempts"] == 1

    # Advance past backoff and pre-seed existing comment (simulating 409 after lost response).
    h.clock.advance(60)
    h.plane.seen_external_ids[f"usage:{ROOT}"] = "c-existing"
    h.plane.issue_comments[ROOT] = [
        {"id": "c-existing", "comment_html": f"<p>old</p><p>{MARKER_PREFIX}{ROOT}</p>"}
    ]
    await h.watcher.sync_usage_summaries()
    assert h.plane.updated and h.plane.updated[-1][0] == "c-existing"
    assert (
        h.store.one("SELECT dirty, comment_id FROM root_usage_sync")["comment_id"] == "c-existing"
    )


def test_webhook_ignores_usage_summary_comments_even_from_initiator(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    import hashlib
    import hmac

    store = Store(tmp_path / "wh.db")
    kicks = 0

    def kick() -> None:
        nonlocal kicks
        kicks += 1

    app = FastAPI()
    app.include_router(
        build_router(
            settings,
            {workspace_config.workspace_slug: (workspace_config, object())},  # type: ignore[dict-item]
            store,
            kick,
        )
    )
    client = TestClient(app)
    payload = {
        "event": "issue_comment",
        "action": "updated",
        "data": {
            "id": "cm-usage-1",
            "issue": ROOT,
            "actor": str(workspace_config.initiator_uuid),
            "comment_html": f"<p>Token usage</p><p>{MARKER_PREFIX}{ROOT}</p>",
        },
    }
    body = json.dumps(payload).encode()
    sig = hmac.new(
        workspace_config.webhook_secret.get_secret_value().encode(), body, hashlib.sha256
    ).hexdigest()
    resp = client.post(
        f"/{workspace_config.workspace_slug}/webhook",
        content=body,
        headers={workspace_config.webhook_signature_header: sig},
    )
    assert resp.status_code == 200 and resp.json()["ignored"] == "usage_summary"
    assert store.all("SELECT * FROM triggers") == [] and kicks == 0


# ---------------------------------------------------------------------------
# Store purge keeps run_usage longer than operational runs
# ---------------------------------------------------------------------------


def test_purge_respects_separate_usage_retention(tmp_path: Path) -> None:
    store = Store(tmp_path / "p.db")
    with store.tx() as c:
        record_run_usage(
            c,
            run_id="r-old",
            group_id="g1",
            attempt=0,
            workspace="ws",
            plane_base_url="https://p",
            project_id="proj",
            root_id=ROOT,
            issue_id=SUB,
            nickname="rinzler",
            role="python-developer",
            runtime="claude",
            model="m",
            input_tokens=10,
            output_tokens=5,
            cache_read_tokens=0,
            cache_write_tokens=0,
            thinking_tokens=0,
            model_breakdown={},
            duration_s=1.0,
            status="ok",
            started_at=100.0,
            ended_at=101.0,
        )
    # Operational state retention = 50s, usage retention = 500s -> usage row survives at now=200.
    store.purge(
        now=200.0, state_retention_s=50.0, dedupe_retention_s=500.0, usage_retention_s=500.0
    )
    assert store.scalar("SELECT count(*) FROM run_usage") == 1
    # Past usage_retention_s -> purged.
    store.purge(
        now=700.0, state_retention_s=50.0, dedupe_retention_s=500.0, usage_retention_s=500.0
    )
    assert store.scalar("SELECT count(*) FROM run_usage") == 0


# ---------------------------------------------------------------------------
# CLI: plane-conductor usage
# ---------------------------------------------------------------------------


def test_cli_usage_groups_and_json_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    state_dir = tmp_path / "state"
    store = Store(state_dir / "conductor.db")
    with store.tx() as c:
        for rid, nick, role, rt, inp, cr, out, status in [
            ("r1", "sark", "system-analyst", "claude", 10_000, 200_000, 4_000, "ok"),
            ("r2", "rinzler", "python-developer", "codex", 15_000, 300_000, 6_000, "ok"),
            ("r3", "rinzler", "python-developer", "codex", 1_000, 0, 100, "start_failed"),
            ("r4", "dumont", "reviewer", "agy", 8_000, 50_000, 2_000, "ok"),
        ]:
            record_run_usage(
                c,
                run_id=rid,
                group_id=f"g-{rid}",
                attempt=0,
                workspace="qsale",
                plane_base_url="https://p",
                project_id="proj-1",
                root_id=ROOT,
                issue_id=SUB,
                nickname=nick,
                role=role,
                runtime=rt,
                model="m",
                input_tokens=inp,
                output_tokens=out,
                cache_read_tokens=cr,
                cache_write_tokens=0,
                thinking_tokens=0,
                model_breakdown={},
                duration_s=60.0,
                status=status,
                started_at=1_700_000_000.0,
                ended_at=1_700_000_060.0,
            )
    store.close()
    monkeypatch.setenv("STATE_DIR", str(state_dir))
    runner = CliRunner()

    res = runner.invoke(cli_app, ["usage", "--by", "runtime"])
    assert res.exit_code == 0, res.output
    assert "codex" in res.output and "claude" in res.output and "agy" in res.output
    assert "TOTAL" in res.output and "1 err" in res.output

    res_json = runner.invoke(cli_app, ["usage", "--by", "agent", "--json"])
    assert res_json.exit_code == 0, res_json.output
    data: list[dict[str, Any]] = json.loads(res_json.output)
    assert len(data) == 3
    assert data[0]["key"].startswith("@rinzler") and data[0]["runs"] == 2

    res_bad = runner.invoke(cli_app, ["usage", "--by", "bogus"])
    assert res_bad.exit_code != 0

    assert format_tokens(999) == "999"
    assert format_tokens(12_300) == "12.3k"
    assert format_tokens(1_420_000) == "1.42M"


async def test_failed_attempt_and_retry_both_recorded_in_run_usage(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(
        tmp_path,
        settings,
        workspace_config,
        [
            {"lines": [], "exit": 1},
            {"lines": good_run(*handoff_lines("t1", "c-1"))},
        ],
        start_retries=1,
    )
    h.add_trigger()
    await h.settle()
    rows = h.store.all("SELECT attempt, status FROM run_usage ORDER BY attempt")
    assert [(r["attempt"], r["status"]) for r in rows] == [(0, "start_failed"), (1, "ok")]


# ---------------------------------------------------------------------------
# Regression tests for CodeRabbit PR #54 findings
# ---------------------------------------------------------------------------


def test_recovery_preserves_existing_usage_for_already_replayed_failed_attempt(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Crash during retry backoff: attempt 0 has replayed=1, outcome_done=0, and recorded usage."""
    h = Harness(tmp_path, settings, workspace_config)
    h.store.execute(
        "INSERT INTO runs(run_id, group_id, attempt, workspace, plane_base_url, project_id,"
        " nickname, root_id, issue_id, state, replayed, outcome_done, started_at, ended_at)"
        " VALUES('R-FAIL', 'g1', 0, 'testws', ?, ?, 'rinzler', ?, ?, 'exited', 1, 0, 100.0, 110.0)",
        (h.ws.plane_base_url, str(h.ws.project_id), ROOT, SUB),
    )
    with h.store.tx() as c:
        record_run_usage(
            c,
            run_id="R-FAIL",
            group_id="g1",
            attempt=0,
            workspace="testws",
            plane_base_url=h.ws.plane_base_url,
            project_id=str(h.ws.project_id),
            root_id=ROOT,
            issue_id=SUB,
            nickname="rinzler",
            role="python-developer",
            runtime="claude",
            model="claude-opus-5-5",
            input_tokens=123,
            output_tokens=45,
            cache_read_tokens=0,
            cache_write_tokens=0,
            thinking_tokens=0,
            model_breakdown={},
            duration_s=10.0,
            status="start_failed",
            started_at=100.0,
            ended_at=110.0,
        )

    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    row = h.store.one(
        "SELECT input_tokens, output_tokens, status FROM run_usage WHERE run_id='R-FAIL'"
    )
    assert (row["input_tokens"], row["output_tokens"], row["status"]) == (123, 45, "start_failed")


def test_journal_line_still_masks_credential_fields_inside_usage() -> None:
    raw = json.dumps(
        {
            "type": "diag",
            "usage": {
                "api_key": "opaque-unregistered-secret",
                "input_tokens": 5,
                "output_tokens_details": {"thinking_tokens": 2},
            },
        }
    ).encode()
    cleaned = json.loads(journal_line(raw))
    assert cleaned["usage"]["api_key"] == "[redacted]"
    assert cleaned["usage"]["input_tokens"] == 5
    assert cleaned["usage"]["output_tokens_details"] == {"thinking_tokens": 2}


async def test_usage_sync_keeps_dirty_when_new_run_arrives_mid_http_call(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    with h.store.tx() as c:
        record_run_usage(
            c,
            run_id="r1",
            group_id="g1",
            attempt=0,
            workspace="testws",
            plane_base_url=h.ws.plane_base_url,
            project_id=str(h.ws.project_id),
            root_id=ROOT,
            issue_id=SUB,
            nickname="sark",
            role="system-analyst",
            runtime="claude",
            model="claude-opus-4-6",
            input_tokens=1000,
            output_tokens=100,
            cache_read_tokens=0,
            cache_write_tokens=0,
            thinking_tokens=0,
            model_breakdown={},
            duration_s=10.0,
            status="ok",
            started_at=100.0,
            ended_at=110.0,
        )

    orig_create = h.plane.create_issue_comment

    async def create_with_concurrent_run(*args: Any, **kwargs: Any) -> dict[str, Any]:
        # Simulate another run finishing while POST is in flight.
        with h.store.tx() as c:
            record_run_usage(
                c,
                run_id="r2",
                group_id="g2",
                attempt=0,
                workspace="testws",
                plane_base_url=h.ws.plane_base_url,
                project_id=str(h.ws.project_id),
                root_id=ROOT,
                issue_id=SUB,
                nickname="rinzler",
                role="python-developer",
                runtime="codex",
                model="gpt-5.4",
                input_tokens=2000,
                output_tokens=200,
                cache_read_tokens=0,
                cache_write_tokens=0,
                thinking_tokens=0,
                model_breakdown={},
                duration_s=20.0,
                status="ok",
                started_at=110.0,
                ended_at=110.0,  # same timestamp proves snapshot doesn't rely only on clock
            )
        return await orig_create(*args, **kwargs)

    h.plane.create_issue_comment = create_with_concurrent_run  # type: ignore[method-assign]
    await h.watcher.sync_usage_summaries()
    row = h.store.one("SELECT dirty, comment_id FROM root_usage_sync WHERE root_id=?", (ROOT,))
    assert row["comment_id"] is not None
    assert row["dirty"] == 1  # not cleared: r2 still needs to be published!

    # Second sync publishes r1 + r2 in-place and clears dirty.
    h.plane.create_issue_comment = orig_create  # type: ignore[method-assign]
    await h.watcher.sync_usage_summaries()
    assert h.store.one("SELECT dirty FROM root_usage_sync WHERE root_id=?", (ROOT,))["dirty"] == 0
    assert h.plane.updated and "2 runs" in h.plane.updated[-1][1]


def test_query_usage_handles_uri_reserved_characters_in_state_dir(tmp_path: Path) -> None:
    from plane_conductor.usage_sync import query_usage

    weird_dir = tmp_path / "state#copy?v=1"
    store = Store(weird_dir / "conductor.db")
    with store.tx() as c:
        record_run_usage(
            c,
            run_id="r1",
            group_id="g1",
            attempt=0,
            workspace="qsale",
            plane_base_url="https://p",
            project_id="proj-1",
            root_id=ROOT,
            issue_id=SUB,
            nickname="sark",
            role="system-analyst",
            runtime="claude",
            model="m",
            input_tokens=500,
            output_tokens=50,
            cache_read_tokens=0,
            cache_write_tokens=0,
            thinking_tokens=0,
            model_breakdown={},
            duration_s=5.0,
            status="ok",
            started_at=1000.0,
            ended_at=1005.0,
        )
    store.close()
    rows = query_usage(weird_dir / "conductor.db", group_by="runtime")
    assert len(rows) == 1 and rows[0]["total_tokens"] == 550


def test_webhook_preserves_human_comments_quoting_usage_marker(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    import hashlib
    import hmac

    from tests.helpers import SARK_M

    store = Store(tmp_path / "wh2.db")
    kicks = 0

    def kick() -> None:
        nonlocal kicks
        kicks += 1

    app = FastAPI()
    app.include_router(
        build_router(
            settings,
            {workspace_config.workspace_slug: (workspace_config, object())},  # type: ignore[dict-item]
            store,
            kick,
        )
    )
    client = TestClient(app)

    def send(payload: dict[str, Any]) -> Any:
        body = json.dumps(payload).encode()
        sig = hmac.new(
            workspace_config.webhook_secret.get_secret_value().encode(), body, hashlib.sha256
        ).hexdigest()
        return client.post(
            f"/{workspace_config.workspace_slug}/webhook",
            content=body,
            headers={workspace_config.webhook_signature_header: sig},
        )

    # Human mentions @sark and quotes "conductor-usage:" in prose -> MUST trigger @sark.
    r1 = send(
        {
            "event": "issue_comment",
            "action": "created",
            "data": {
                "id": "cm-human-1",
                "issue": ROOT,
                "actor": str(workspace_config.initiator_uuid),
                "comment_html": (
                    f'<p><mention-component entity_identifier="{SARK_M}" '
                    f'entity_name="user_mention"></mention-component> '
                    f"investigate the {MARKER_PREFIX} summary</p>"
                ),
            },
        }
    )
    assert r1.status_code == 200 and r1.json()["accepted"] == [SARK_M]

    # Initiator replies without mention quoting "conductor-usage:" in prose -> MUST auto_resume.
    r2 = send(
        {
            "event": "issue_comment",
            "action": "created",
            "data": {
                "id": "cm-human-2",
                "issue": ROOT,
                "actor": str(workspace_config.initiator_uuid),
                "comment_html": f"<p>please check the {MARKER_PREFIX} numbers</p>",
            },
        }
    )
    assert r2.status_code == 200 and r2.json()["accepted"] == ["auto_resume"]
    assert kicks == 2
