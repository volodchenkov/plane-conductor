# mypy: disable-error-code="arg-type, dict-item, unused-ignore, attr-defined"
"""Stream reader against the captured Claude Code 2.1.317 fixture and edge shapes (SPEC §3.1)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.store import Store
from plane_conductor.stream import (
    EV_AGENT_ERROR,
    EV_TOWER_BAD,
    EV_TOWER_CALL,
    EV_TOWER_UP,
    StreamRegistrar,
    replay_journal,
    role_to_nickname,
)
from tests.helpers import (
    SUB,
    codex_line,
    codex_tower_item,
    handoff_lines,
    init_line,
    tool_result_line,
    tool_use_line,
)

FIXTURE = Path(__file__).parent / "fixtures" / "claude_stream_2.1.317.ndjson"


def _reg(tmp_path: Path, ws: WorkspaceConfig, run_id: str = "R1") -> tuple[Store, StreamRegistrar]:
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
            "r",
            "i",
        ),
    )
    return store, StreamRegistrar(store, run_id, {ws.workspace_slug: ws})


def test_v1_fixture_replay_registers_tower_up_and_the_handoff(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """V-1: the committed 2.1.317 fixture still parses into tower_up + a posted handoff."""
    store, reg = _reg(tmp_path, workspace_config)
    events = [e for line in FIXTURE.read_text().splitlines() for e in reg.feed(line)]
    kinds = [k for k, _ in events]
    assert EV_TOWER_UP in kinds and EV_TOWER_CALL in kinds and EV_TOWER_BAD not in kinds
    row = store.one("SELECT * FROM handoffs")
    assert row["state"] == "posted" and row["comment_id"] == "c-fixture-1"
    assert row["target_nickname"] is None  # initiator
    assert reg.result is not None and reg.tower_seen


def test_init_statuses(tmp_path: Path, workspace_config: WorkspaceConfig) -> None:
    for status, expected in [
        ("connected", EV_TOWER_UP),
        ("failed", EV_TOWER_BAD),
        ("needs-auth", EV_TOWER_BAD),
        ("disconnected", EV_TOWER_BAD),
    ]:
        _, reg = _reg(tmp_path / status, workspace_config)
        assert [k for k, _ in reg.feed(init_line(status))] == [expected]


def test_unknown_init_status_waits_and_missing_tower_is_bad(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _, reg = _reg(tmp_path / "a", workspace_config)
    assert reg.feed(init_line("pending")) == [] and not reg.tower_seen
    _, reg2 = _reg(tmp_path / "b", workspace_config)
    assert [k for k, _ in reg2.feed(init_line(None))] == [EV_TOWER_BAD]
    _, reg3 = _reg(tmp_path / "c", workspace_config)  # older CLI without mcp_servers
    assert reg3.feed(json.dumps({"type": "system", "subtype": "init"})) == []


def test_agent_handoff_resolves_role_to_nickname(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    for line in handoff_lines("t1", "c1", role="system-analyst"):
        reg.feed(line)
    assert store.one("SELECT target_nickname FROM handoffs")["target_nickname"] == "sark"
    assert role_to_nickname(workspace_config, "sdlc-agents:system-analyst") == "sark"


def test_unknown_role_registers_nothing(tmp_path: Path, workspace_config: WorkspaceConfig) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    for line in handoff_lines("t1", "c1", role="no-such-role"):
        reg.feed(line)
    assert store.all("SELECT * FROM handoffs") == []


def test_post_review_with_next_role_is_message_plus_handoff(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    reg.feed(tool_use_line("t1", "post_review", sub_uuid=SUB, next_role="ui-tester"))
    reg.feed(tool_result_line("t1", {"comment_id": "c1"}))
    row = store.one("SELECT * FROM handoffs")
    assert row["state"] == "posted" and row["target_nickname"] == "gem"


def test_escalate_without_role_is_message_to_initiator_only(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    reg.feed(tool_use_line("t1", "escalate_upstream_gap", my_sub_uuid=SUB))
    reg.feed(tool_result_line("t1", {"comment_id": "c1"}))
    row = store.one("SELECT * FROM handoffs")
    assert row["state"] == "posted" and row["target_nickname"] is None


def test_workspace_override_must_be_configured(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    reg.feed(
        tool_use_line(
            "t1", "request_handoff", sub_uuid=SUB, target_role="reviewer", workspace="ghost"
        )
    )
    assert store.all("SELECT * FROM handoffs") == []


def test_error_result_is_failed_and_outcome_unknown_counts_in_doubt(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    reg.feed(tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="initiator"))
    reg.feed(tool_result_line("t1", "plane_error: ... outcome_unknown: may exist", is_error=True))
    reg.feed(tool_use_line("t2", "request_handoff", sub_uuid=SUB, target_role="initiator"))
    reg.feed(tool_result_line("t2", "plane_error: status=400", is_error=True))
    assert [r["state"] for r in store.all("SELECT state FROM handoffs ORDER BY id")] == [
        "failed",
        "failed",
    ]
    assert store.one("SELECT in_doubt FROM runs")["in_doubt"] == 1


def test_call_without_result_stays_called_in_doubt(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    reg.feed(tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="initiator"))
    assert store.one("SELECT state FROM handoffs")["state"] == "called"


def test_agent_retry_of_the_same_call_is_one_row(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    for _ in range(2):
        for line in handoff_lines("t1", "c1"):
            reg.feed(line)
    assert len(store.all("SELECT * FROM handoffs")) == 1


def test_non_tower_tools_and_garbage_are_ignored(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _, reg = _reg(tmp_path, workspace_config)
    assert reg.feed(b"not json at all") == []
    assert reg.feed("[1,2]") == []
    assert reg.feed(json.dumps({"type": "assistant", "message": {"content": "str"}})) == []
    line = json.dumps(
        {
            "type": "assistant",
            "message": {"content": [{"type": "tool_use", "id": "x", "name": "Bash", "input": {}}]},
        }
    )
    assert reg.feed(line) == [] and not reg.tower_seen


def test_store_failure_marks_dirty_and_journal_replay_recovers(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    journal = tmp_path / "j.ndjson"
    lines = [init_line(), *handoff_lines("t1", "c1")]
    journal.write_text("\n".join(lines) + "\n")
    store.conn.execute("PRAGMA query_only=ON")
    for line in lines:
        reg.feed(line)
    assert reg.dirty
    store.conn.execute("PRAGMA query_only=OFF")
    replay = replay_journal(
        store, "R1", {workspace_config.workspace_slug: workspace_config}, journal
    )
    assert not replay.dirty
    assert store.one("SELECT state FROM handoffs")["state"] == "posted"
    # replay twice = still one row (idempotent by tool_use_id)
    replay_journal(store, "R1", {workspace_config.workspace_slug: workspace_config}, journal)
    assert len(store.all("SELECT * FROM handoffs")) == 1


def test_replay_of_missing_journal_is_a_noop(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, _ = _reg(tmp_path, workspace_config)
    r = replay_journal(store, "R1", {}, tmp_path / "nope.ndjson")
    assert not r.dirty


# --- codex exec --json ------------------------------------------------------------------


def test_codex_started_call_is_registered_but_tower_waits_for_completion(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    item = codex_tower_item("item_0", "request_handoff", sub_uuid=SUB, target_role="initiator")
    assert reg.feed(codex_line("started", item, status="in_progress")) == []
    assert not reg.tower_seen
    row = store.one("SELECT state, issue_id, tool_use_id FROM handoffs")
    assert (row["state"], row["issue_id"]) == ("called", SUB)
    assert row["tool_use_id"] == "codex:R1:item_0"
    events = reg.feed(
        codex_line("completed", item, result={"structured_content": {"comment_id": "c-1"}})
    )
    assert events == [(EV_TOWER_CALL, "request_handoff")] and reg.tower_seen
    assert store.one("SELECT state FROM handoffs")["state"] == "posted"


def test_codex_failed_first_call_is_tower_bad_and_later_failures_are_not(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    store, reg = _reg(tmp_path, workspace_config)
    first = codex_tower_item("item_0", "request_handoff", sub_uuid=SUB, target_role="initiator")
    events = reg.feed(codex_line("completed", first, status="failed", error={"message": "401"}))
    assert events == [(EV_TOWER_BAD, "first call failed: request_handoff: 401")]
    assert not reg.tower_seen
    # no result object: tower never answered, the handoff may exist — in doubt
    assert store.one("SELECT state FROM handoffs")["state"] == "called"
    ok = codex_tower_item("item_1", "pickup_issue")
    assert reg.feed(codex_line("completed", ok, result={"content": []})) == [
        (EV_TOWER_CALL, "pickup_issue")
    ]
    later = codex_tower_item("item_2", "list_comments")
    assert reg.feed(codex_line("completed", later, status="failed", error={"m": "x"})) == []


def test_codex_escalate_without_upstream_role_is_message_to_initiator(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """Tower mentions only the initiator when ``upstream_role`` is absent or empty."""
    store, reg = _reg(tmp_path, workspace_config)
    for n, extra in enumerate([{}, {"upstream_role": ""}, {"upstream_role": "system-analyst"}]):
        item = codex_tower_item(f"e{n}", "escalate_upstream_gap", my_sub_uuid=SUB, **extra)
        reg.feed(
            codex_line("completed", item, result={"structured_content": {"comment_id": f"c{n}"}})
        )
    rows = store.all("SELECT target_nickname, state, issue_id FROM handoffs ORDER BY id")
    assert [tuple(r) for r in rows] == [
        (None, "posted", SUB),
        (None, "posted", SUB),
        ("sark", "posted", SUB),
    ]


def test_claude_tool_use_still_marks_tower_on_the_call(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _store, reg = _reg(tmp_path, workspace_config)
    assert reg.feed(tool_use_line("t1", "pickup_issue")) == [(EV_TOWER_CALL, "pickup_issue")]
    assert reg.tower_seen


def test_tower_readiness_reaches_the_runner_when_the_store_write_fails(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """A store error must not hide tower from the watchdog (a healthy run would be killed)."""
    store, reg = _reg(tmp_path, workspace_config)
    store.conn.execute("PRAGMA query_only=ON")
    assert reg.feed(init_line()) == [(EV_TOWER_UP, "connected")]
    assert reg.dirty and reg.tower_seen
    for name, line in [
        ("claude", tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="initiator")),
        (
            "codex",
            codex_line(
                "completed",
                codex_tower_item("i1", "request_handoff", sub_uuid=SUB, target_role="initiator"),
                result={"structured_content": {"comment_id": "c1"}},
            ),
        ),
    ]:
        reg2 = StreamRegistrar(store, "R1", {workspace_config.workspace_slug: workspace_config})
        assert reg2.feed(line) == [(EV_TOWER_CALL, "request_handoff")], name
        assert reg2.dirty and reg2.tower_seen, name


def test_codex_failed_first_call_carries_a_short_single_line_error(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _store, reg = _reg(tmp_path, workspace_config)
    item = codex_tower_item("i0", "pickup_issue")
    message = "401 Unauthorized\n  session expired " + "x" * 500
    ((kind, detail),) = reg.feed(
        codex_line("completed", item, status="failed", error={"message": message})
    )
    assert kind == EV_TOWER_BAD
    assert detail.startswith("first call failed: pickup_issue: 401 Unauthorized session expired x")
    assert "\n" not in detail and len(detail) <= len("first call failed: pickup_issue: ") + 200


def test_codex_tool_error_from_tower_confirms_tower_but_fails_the_handoff(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """codex 0.164/0.172: a tool error is status=failed WITH a result; tower answered."""
    store, reg = _reg(tmp_path, workspace_config)
    item = codex_tower_item("i0", "request_handoff", sub_uuid=SUB, target_role="initiator")
    rejected = {"content": [{"type": "text", "text": "plane_error: outcome_unknown"}]}
    events = reg.feed(codex_line("completed", item, status="failed", result=rejected, error=None))
    assert events == [(EV_TOWER_CALL, "request_handoff")] and reg.tower_seen
    assert store.one("SELECT state FROM handoffs")["state"] == "failed"
    assert store.one("SELECT in_doubt FROM runs")["in_doubt"] == 1


def test_codex_turn_failed_and_error_events_keep_a_short_cause(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _store, reg = _reg(tmp_path, workspace_config)
    assert reg.feed(json.dumps({"type": "error", "message": "quota\nexceeded"})) == [
        (EV_AGENT_ERROR, "codex error: quota exceeded")
    ]
    assert reg.codex_error == "codex error: quota exceeded"
    reg.feed(json.dumps({"type": "error", "message": "later"}))
    assert reg.codex_error == "codex error: quota exceeded"  # the first critical error stays
    reg.feed(json.dumps({"type": "turn.failed", "error": {"message": "x" * 500}}))
    assert reg.codex_error is not None and reg.codex_error.startswith("codex turn failed: x")
    assert len(reg.codex_error) == len("codex turn failed: ") + 200


def test_codex_error_texts_are_redacted(tmp_path: Path, workspace_config: WorkspaceConfig) -> None:
    from plane_conductor.redaction import register_secrets

    register_secrets(["registered-plane-key-123"])
    _store, reg = _reg(tmp_path, workspace_config)
    leak = "401: Authorization: Bearer sk-live-abc123 failed; key registered-plane-key-123"
    ((_kind, detail),) = reg.feed(
        codex_line(
            "completed",
            codex_tower_item("i0", "pickup_issue"),
            status="failed",
            error={"message": leak},
        )
    )
    reg.feed(json.dumps({"type": "turn.failed", "error": {"message": f"api_key=s3cr3t {leak}"}}))
    for text in (detail, reg.codex_error or ""):
        assert "[redacted]" in text
        assert "sk-live-abc123" not in text and "registered-plane-key-123" not in text
        assert "s3cr3t" not in text


def test_journal_line_redacts_codex_error_texts_and_keeps_other_lines() -> None:
    from plane_conductor.stream import journal_line

    plain = b'{"type":"item.completed","item":{"type":"agent_message","text":"all good"}}'
    assert journal_line(plain) == plain + b"\n"  # nothing to redact: byte for byte
    failed = journal_line(
        json.dumps(
            {
                "type": "item.completed",
                "item": {
                    "id": "i",
                    "tool": "t",
                    "status": "failed",
                    "error": {"message": "Bearer abc123"},
                    "result": None,
                },
            }
        ).encode()
    )
    event = json.loads(failed)
    assert event["item"]["error"] == {"message": "[redacted]"}
    assert event["item"]["status"] == "failed" and event["item"]["id"] == "i"
    assert b"abc123" not in journal_line(b'{"type":"error","message":"api_key=abc123"}')
    assert b"abc123" not in journal_line(
        b'{"type":"turn.failed","error":{"message":"token: abc123"}}'
    )


def test_a_result_whose_call_row_never_got_stored_is_not_registered(
    tmp_path: Path, workspace_config: WorkspaceConfig, monkeypatch: Any
) -> None:
    """The call's insert failed; its successful result matches no row: the line is reported
    unregistered (the runner pairs it with the journal) and a replay is due."""
    import sqlite3

    from plane_conductor.stream import StreamRegistrar

    store, reg = _reg(tmp_path, workspace_config)
    real = StreamRegistrar._insert_call

    def locked(self: StreamRegistrar, *a: Any) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(StreamRegistrar, "_insert_call", locked)
    call, result = handoff_lines("t1", "c1")
    reg.feed(call)
    monkeypatch.setattr(StreamRegistrar, "_insert_call", real)
    reg.dirty = False
    reg.feed(result)
    assert reg.line_failed and reg.dirty
    assert store.all("SELECT 1 FROM handoffs") == []


def test_json_nested_past_the_parser_depth_is_a_gap_not_a_crash(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    _store, reg = _reg(tmp_path, workspace_config)
    assert reg.feed('{"a":' * 100_000 + "1" + "}" * 100_000) == []
    assert reg.unparsed and reg.line_failed


def test_a_handoff_error_is_final_only_when_tower_answered_it(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """Claude tool_result: tower's own error fails the handoff; a client-side error (no tower
    prefix) leaves it 'called' — in doubt, the write may have happened."""
    store, reg = _reg(tmp_path, workspace_config)
    for tid, text in (
        ("t1", "tower_error: unknown role 'x'"),
        ("t2", "MCP error -32001: Request timed out"),
        ("t3", "MCP error -32001: transport closed after plane_error: op=x status=404"),
    ):
        reg.feed(tool_use_line(tid, "request_handoff", sub_uuid=SUB, target_role="initiator"))
        reg.feed(tool_result_line(tid, text, is_error=True))
    rows = store.all("SELECT tool_use_id, state FROM handoffs ORDER BY id")
    assert [tuple(r) for r in rows] == [("t1", "failed"), ("t2", "called"), ("t3", "called")]


def test_the_result_of_a_call_skipped_on_purpose_is_no_registration_failure(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """A handoff to an unknown role is not registered (tower refuses it too): its error
    result must not look like a failed insert."""
    store, reg = _reg(tmp_path, workspace_config)
    reg.feed(tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="no-such-role"))
    reg.feed(tool_result_line("t1", "tower_error: unknown role 'no-such-role'", is_error=True))
    assert not reg.line_failed and not reg.dirty
    assert store.all("SELECT 1 FROM handoffs") == []


def test_journal_redacts_a_secret_used_as_a_tower_argument_key() -> None:
    from plane_conductor.redaction import register_secrets
    from plane_conductor.stream import journal_line

    key = "tower-arg-key-secret-19"
    register_secrets([key])
    line = tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="initiator", **{key: 1})
    out = journal_line(line.encode()).decode()
    assert key not in out and SUB in out and "initiator" in out


def test_journal_masks_credential_named_fields_of_any_payload() -> None:
    """An unregistered key under a credential field name is masked, nested too."""
    from plane_conductor.stream import journal_line

    item = {
        "id": "i",
        "type": "mcp_tool_call",
        "server": "other",
        "tool": "fetch",
        "status": "completed",
        "arguments": {
            "headers": {"X-API-KEY": "kq7Zr2", "Accept": "json"},
            "password": "pw9x",
            "credentials": {"user": "u", "pass": "zz81"},
            "tokens": ["t0k3n-a"],
            "max_tokens": 50,
        },
    }
    event = json.loads(journal_line(codex_line("completed", item).encode()))
    args = event["item"]["arguments"]
    assert args["headers"] == {"X-API-KEY": "[redacted]", "Accept": "json"}
    assert args["password"] == "[redacted]"
    # a container under a credential name goes whole; a count stays
    assert args["credentials"] == "[redacted]" and args["tokens"] == "[redacted]"
    assert args["max_tokens"] == 50
    assert event["item"]["tool"] == "fetch" and event["item"]["id"] == "i"


def test_journal_redacts_a_secret_used_as_a_payload_key() -> None:
    from plane_conductor.redaction import register_secrets
    from plane_conductor.stream import journal_line

    key = "secret-as-a-key-73"
    register_secrets([key])
    block = {"type": "tool_use", "id": "t9", "name": "Write", "input": {key: 1, "path": "a"}}
    line = json.dumps({"type": "assistant", "message": {"content": [block]}})
    out = journal_line(line.encode()).decode()
    assert key not in out and '"path": "a"' in out


def test_replay_whose_call_lookup_fails_is_retryable_and_still_reads_the_journal(
    tmp_path: Path, workspace_config: WorkspaceConfig, monkeypatch: Any
) -> None:
    import sqlite3

    from plane_conductor.stream import StreamRegistrar, replay_result

    store, _reg0 = _reg(tmp_path, workspace_config)

    def locked(self: StreamRegistrar) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(StreamRegistrar, "seed_calls", locked)
    journal = tmp_path / "j.ndjson"
    journal.write_text("\n".join([init_line(), *handoff_lines("t1", "c1")]) + "\n")
    reg = replay_journal(store, "R1", {workspace_config.workspace_slug: workspace_config}, journal)
    assert replay_result(reg).retryable
    assert store.one("SELECT state FROM handoffs")["state"] == "posted"


def test_journal_redacts_a_secret_in_a_label_or_a_bare_json_value() -> None:
    """Labels stay exact unless they carry a secret; a line that is JSON but no event
    object (a string, an array) is redacted as text."""
    from plane_conductor.redaction import register_secrets
    from plane_conductor.stream import journal_line

    key = "label-or-array-secret-58"
    register_secrets([key])
    out = journal_line(json.dumps({"type": "diag", "subtype": key}).encode()).decode()
    assert key not in out and '"type": "diag"' in out
    plain = json.dumps({"type": "item.completed", "item": {"id": "i", "type": "agent_message"}})
    assert journal_line(plain.encode()) == plain.encode() + b"\n"  # untouched labels
    for bare in (json.dumps([key]), json.dumps(key)):
        assert key.encode() not in journal_line(bare.encode())


def test_journal_keeps_tower_labels_exact_and_scrubs_the_rest_of_its_result_blocks(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """A registered secret that happens to sit inside a tower tool name does not break the
    replay of the handoff; metadata next to a result text is still redacted."""
    from plane_conductor.redaction import register_secrets
    from plane_conductor.stream import journal_line

    register_secrets(["plane-tower__request", "metadata-secret-58"])
    call, _ = handoff_lines("t1", "c1")
    result = json.dumps(
        {
            "type": "user",
            "message": {
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "t1",
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps({"comment_id": "c1"}),
                                "_meta": {"note": "metadata-secret-58"},
                            }
                        ],
                    }
                ]
            },
        }
    )
    journaled_call = journal_line(call.encode(), frozenset())
    journaled_result = journal_line(result.encode(), frozenset({"t1"}))
    assert b"metadata-secret-58" not in journaled_result
    store, _reg0 = _reg(tmp_path, workspace_config)
    journal = tmp_path / "j.ndjson"
    journal.write_bytes(init_line().encode() + b"\n" + journaled_call + journaled_result)
    replay_journal(store, "R1", {workspace_config.workspace_slug: workspace_config}, journal)
    assert tuple(store.one("SELECT state, comment_id FROM handoffs")) == ("posted", "c1")


def test_journal_keeps_labels_only_where_replay_reads_them() -> None:
    """``name`` names the tool on a tool_use block; inside a tool's arguments it is free text."""
    from plane_conductor.redaction import register_secrets
    from plane_conductor.stream import journal_line

    key = "name-field-secret-31"
    register_secrets([key])
    block = {"type": "tool_use", "id": "t9", "name": "Write", "input": {"name": key, "status": key}}
    line = json.dumps({"type": "assistant", "message": {"content": [block]}})
    event = json.loads(journal_line(line.encode()))
    block = event["message"]["content"][0]
    assert block["name"] == "Write" and block["id"] == "t9"
    assert key not in json.dumps(event)


def test_journal_keeps_the_outcome_unknown_marker_of_a_redacted_error() -> None:
    """A credential shape right before the marker must not swallow it: replay counts the
    write as in doubt only by the marker."""
    from plane_conductor.stream import journal_line

    error = "Plane 502 for token= outcome_unknown: the comment may have been created"
    line = tool_result_line("t1", error, is_error=True)
    out = journal_line(line.encode(), tower_calls={"t1"}).decode()
    assert "outcome_unknown" in out
    event = json.loads(
        journal_line(
            codex_line(
                "completed",
                {
                    "id": "i1",
                    "type": "mcp_tool_call",
                    "server": "plane-tower",
                    "tool": "post_comment",
                    "status": "failed",
                    "error": {"message": error},
                },
            ).encode(),
            tower_calls={"i1"},
        )
    )
    assert "outcome_unknown" in event["item"]["error"]["message"]


def test_journal_redacts_free_text_and_keeps_what_replay_reads(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    """A registered key in an agent message and in a non-tower tool's output is redacted;
    tower calls (ids, tool names, arguments, results) stay exact and still replay."""
    from plane_conductor.redaction import register_secrets
    from plane_conductor.stream import journal_line

    key = "journal-registered-key-42"
    register_secrets([key])
    store, reg = _reg(tmp_path, workspace_config)
    tower = codex_tower_item("i0", "request_handoff", sub_uuid=SUB, target_role="initiator")
    raw = [
        json.dumps(
            {
                "type": "item.completed",
                "item": {"id": "m", "type": "agent_message", "text": f"using {key}"},
            }
        ),
        json.dumps(
            {
                "type": "item.completed",
                "item": {
                    "id": "x",
                    "type": "mcp_tool_call",
                    "server": "other",
                    "tool": "fetch",
                    "arguments": {"q": key},
                    "status": "completed",
                    "result": {"content": [{"type": "text", "text": f"echo {key}"}]},
                },
            }
        ),
        codex_line(
            "completed", tower, result={"structured_content": {"comment_id": "c-1"}, "content": []}
        ),
        tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="initiator"),
        json.dumps(
            {
                "type": "assistant",
                "message": {
                    "content": [
                        {"type": "text", "text": f"the key is {key}"},
                        {
                            "type": "tool_use",
                            "id": "b1",
                            "name": "Bash",
                            "input": {"command": f"x {key}"},
                        },
                    ]
                },
            }
        ),
    ]
    written = [journal_line(line.encode(), reg.tower_call_ids) for line in raw[:2]]
    for line in raw[2:]:
        written.append(journal_line(line.encode(), reg.tower_call_ids))
        reg.feed(line)
    text = b"".join(written).decode()
    assert key not in text and text.count("[redacted]") == 5
    assert written[2] == raw[2].encode() + b"\n"  # tower call: byte for byte
    assert written[3] == raw[3].encode() + b"\n"
    journal = tmp_path / "j.ndjson"
    journal.write_bytes(b"".join(written))
    store.execute("DELETE FROM handoffs")
    replay_journal(store, "R1", {workspace_config.workspace_slug: workspace_config}, journal)
    rows = store.all("SELECT tool_use_id, state FROM handoffs ORDER BY id")
    assert [tuple(r) for r in rows] == [("codex:R1:i0", "posted"), ("t1", "called")]


def test_journal_redacts_secrets_inside_tower_calls_but_keeps_what_replay_reads(
    tmp_path: Path, workspace_config: WorkspaceConfig
) -> None:
    from plane_conductor.redaction import register_secrets
    from plane_conductor.stream import journal_line

    key = "tower-secret-value-77"
    register_secrets([key])
    store, reg = _reg(tmp_path, workspace_config)
    claude_call = tool_use_line(
        "t1", "post_review", sub_uuid=SUB, next_role="ui-tester", body=f"see {key}"
    )
    claude_result = tool_result_line("t1", {"comment_id": "c-1", "echo": f"x {key}"})
    codex_item = codex_tower_item(
        "i0", "request_handoff", sub_uuid=SUB, target_role="initiator", comment_html=key
    )
    codex_done = codex_line(
        "completed",
        codex_item,
        result={
            "structured_content": {"comment_id": "c-2", "note": f"token={key}"},
            "content": [{"type": "text", "text": f"posted with {key}"}],
        },
    )
    written = b""
    for line in (claude_call, claude_result, codex_done):
        written += journal_line(line.encode(), reg.tower_call_ids)
        reg.feed(line)
    assert key.encode() not in written and written.count(b"[redacted]") == 5
    journal = tmp_path / "j.ndjson"
    journal.write_bytes(written)
    store.execute("DELETE FROM handoffs")
    replay_journal(store, "R1", {workspace_config.workspace_slug: workspace_config}, journal)
    rows = store.all(
        "SELECT tool_use_id, state, comment_id, issue_id, target_nickname FROM handoffs ORDER BY id"
    )
    assert [tuple(r) for r in rows] == [
        ("t1", "posted", "c-1", SUB, "gem"),
        ("codex:R1:i0", "posted", "c-2", SUB, None),
    ]
