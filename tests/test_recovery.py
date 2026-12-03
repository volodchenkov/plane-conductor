# mypy: disable-error-code="arg-type, dict-item, unused-ignore, attr-defined"
"""Startup recovery (SPEC §4.5): survivors killed, slots cleared, journals replayed, alerts."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import pytest

from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.config import Settings
from plane_conductor.recovery import recover
from plane_conductor.runner import journal_path
from tests.helpers import SUB, Harness, handoff_lines, init_line, tool_use_line


def _run(h: Harness, run_id: str, state: str = "running", **kw: object) -> None:
    h.store.execute(
        "INSERT INTO runs(run_id, group_id, workspace, plane_base_url, project_id, nickname,"
        " root_id, issue_id, state, started_at) VALUES(?,?,?,?,?,?,?,?,?, 1)",
        (
            run_id,
            f"g-{run_id}",
            "testws",
            h.ws.plane_base_url,
            str(h.ws.project_id),
            "rinzler",
            "root-1",
            "issue-1",
            state,
        ),
    )
    h.store.execute(
        "INSERT INTO slots(workspace, nickname, root_id, group_id, run_id, issue_id)"
        " VALUES('testws','rinzler','root-1',?,?, 'issue-1')",
        (f"g-{run_id}", run_id),
    )


def test_crash_between_claim_and_spawn_frees_the_key_and_alerts_once(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1", "starting")
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.slots() == 0
    assert h.store.one("SELECT state FROM runs")["state"] == "lost"
    assert h.alert_reasons() == ["conductor_restart"]
    # a second start finds nothing to repair, no second alert
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.alert_reasons() == ["conductor_restart"]


def test_running_trigger_of_a_lost_run_is_done_not_replayed(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    tid = h.add_trigger(state="running")
    h.store.execute("UPDATE triggers SET run_id='R1' WHERE id=?", (tid,))
    waiting = h.add_trigger("sark", state="queued")
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    states = {r["id"]: r["state"] for r in h.store.all("SELECT id, state FROM triggers")}
    assert states[tid] == "done" and states[waiting] == "queued"  # the queue survives


def test_journal_replay_registers_a_comment_committed_before_the_crash(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Comment committed, registration lost, webhook lost: the journal still shows it (FR-4)."""
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text(
        "\n".join(
            [
                init_line(),
                *handoff_lines("t1", "c-committed", role="system-analyst"),
                tool_use_line("t2", "request_handoff", sub_uuid=SUB, target_role="initiator"),
            ]
        )
        + "\n"
    )
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    row = h.store.one("SELECT * FROM handoffs WHERE tool_use_id='t1'")
    assert row["state"] == "posted" and row["target_nickname"] == "sark"
    # the call without a result stays in doubt and is counted in the alert
    assert '"in_doubt_tool_calls": 1' in h.store.one("SELECT facts FROM alerts")["facts"]


def test_sending_alert_becomes_unknown(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    h.store.execute(
        "INSERT INTO alerts(dedupe_key, workspace, plane_base_url, project_id, issue_id, reason,"
        " state, next_try_at, created_at) VALUES('k','testws','x','p','i','no_handoff','sending',0,0)"
    )
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.store.one("SELECT state FROM alerts WHERE dedupe_key='k'")["state"] == "unknown"


def test_legacy_sentinels_are_ignored_and_not_published(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    legacy = h.settings.log_dir / ".active"
    legacy.mkdir(parents=True)
    (legacy / "testws-rinzler-x.json").write_text("{}")
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert (legacy / "testws-rinzler-x.json").exists()  # untouched
    assert h.alert_reasons() == [] and h.plane.created == []


def test_surviving_child_of_the_previous_conductor_is_killed_on_start(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """V-3 behaviour: marked by CONDUCTOR_RUN_ID, found via /proc, killed before slots go."""
    h = Harness(tmp_path, settings, workspace_config)
    # recover() scans the whole machine's /proc: a fixed id would match the survivor of
    # another test session running at the same time, and kill it or keep the slot
    run_id = f"RUN-ALIVE-{uuid4().hex}"
    _run(h, run_id)
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        env={**os.environ, "CONDUCTOR_RUN_ID": run_id},
        start_new_session=True,
    )
    try:
        recover(h.settings, h.store, {"testws": workspace_config})
        deadline = time.monotonic() + 5
        while child.poll() is None and time.monotonic() < deadline:
            time.sleep(0.05)
        assert child.poll() is not None, "survivor still alive"
        assert h.slots() == 0
    finally:
        if child.poll() is None:
            child.kill()
        child.wait()


def test_unmarked_process_is_not_touched(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, f"RUN-X-{uuid4().hex}")
    # long enough to outlive recover() on a loaded machine; killed in `finally`
    other = subprocess.Popen(
        ["sleep", "60"],
        env={**os.environ, "CONDUCTOR_RUN_ID": f"UNKNOWN-RUN-{uuid4().hex}"},
        start_new_session=True,
    )
    try:
        recover(h.settings, h.store, {"testws": workspace_config})
        assert other.poll() is None
    finally:
        other.kill()
        other.wait()


def test_failed_journal_replay_is_not_marked_replayed_and_is_retried_next_start(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig, monkeypatch
) -> None:
    """A replay that hit a store error must leave `replayed=0` (codex-review P2)."""
    import plane_conductor.recovery as rec
    from plane_conductor.stream import StreamRegistrar

    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text("\n".join([init_line(), *handoff_lines("t1", "c1")]) + "\n")

    real = rec.replay_journal

    def dirty(store, run_id, workspaces, journal):  # type: ignore[no-untyped-def]
        reg = StreamRegistrar(store, run_id, workspaces)
        reg.dirty = True
        return reg

    monkeypatch.setattr(rec, "replay_journal", dirty)
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.store.one("SELECT replayed FROM runs")["replayed"] == 0

    monkeypatch.setattr(rec, "replay_journal", real)
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.store.one("SELECT replayed FROM runs")["replayed"] == 1
    assert h.store.one("SELECT state FROM handoffs")["state"] == "posted"


def test_crash_during_start_retry_backoff_alerts_instead_of_losing_the_work(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """The failed attempt is closed but the group is not: a crash in the backoff must not make
    the trigger silently `done` (codex-review P2)."""
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1", "exited")
    h.store.execute(
        "UPDATE runs SET outcome_done=0, start_failure='exit_without_tower' WHERE run_id='R1'"
    )
    tid = h.add_trigger(state="running")
    h.store.execute("UPDATE triggers SET run_id='R1' WHERE id=?", (tid,))
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.alert_reasons() == ["conductor_restart"]


def test_stream_gap_of_an_interrupted_run_reaches_the_restart_alert(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A dropped / unparsed line was recorded on the run before the crash: the journal
    replay cannot be complete, and the restart alert says so."""
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    h.store.execute("UPDATE runs SET registration_dirty=1 WHERE run_id='R1'")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text(init_line() + "\n")
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]


def test_recovery_keeps_the_in_doubt_counter_and_the_derived_total_apart(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text(
        init_line()
        + "\n"
        + tool_use_line("t2", "request_handoff", sub_uuid=SUB, target_role="initiator")
        + "\n"
    )
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.store.one("SELECT in_doubt FROM runs")["in_doubt"] == 0  # no outcome_unknown
    assert h.store.in_doubt("R1") == 1


def test_malformed_journal_line_makes_recovery_report_an_incomplete_registration(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """A journal line that is not JSON cannot be replayed: not 'fully replayed'."""
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text(init_line() + "\n" + '{"type": "assistant", "message": {"cont' + "\n")
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]
    assert h.store.one("SELECT registration_dirty FROM runs")["registration_dirty"] == 1


def test_a_gap_sqlite_cannot_save_still_reaches_the_restart_alert(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The malformed line is seen but its mark fails to write: the alert says so anyway, and
    the run stays unreplayed for the next start."""
    import sqlite3

    from plane_conductor.store import Store

    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text(init_line() + "\n" + '{"type": "assistant", "message": {"cont' + "\n")

    def locked(self: Store, run_id: str) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(Store, "record_incomplete_registration", locked)
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]
    assert h.store.one("SELECT replayed FROM runs")["replayed"] == 0


def test_a_line_the_parser_fails_on_is_a_gap_and_later_handoffs_still_register(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A line that always breaks the parser is reported as a gap; it does not stop the
    replay, so a handoff after it is still registered (and watched)."""
    from plane_conductor.stream import StreamRegistrar

    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text("\n".join([init_line(), *handoff_lines("t1", "c1"), *handoff_lines("t2", "c2")]))
    real = StreamRegistrar._insert_call

    def crash_on_t1(self: StreamRegistrar, tool: str, tool_use_id: str, args: dict) -> None:
        if tool_use_id == "t1":
            raise RuntimeError("parser bug")
        real(self, tool, tool_use_id, args)

    monkeypatch.setattr(StreamRegistrar, "_insert_call", crash_on_t1)
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]
    rows = h.store.all("SELECT tool_use_id, state FROM handoffs")
    assert [tuple(r) for r in rows] == [("t2", "posted")]


def test_replay_resolves_a_result_whose_call_line_never_reached_the_journal(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """The call was registered live but missed the journal; its result was journaled but not
    stored. The replay knows the call from the store and posts the handoff."""
    from plane_conductor.stream import replay_journal

    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    call, result = handoff_lines("t1", "c1")
    from plane_conductor.stream import StreamRegistrar

    StreamRegistrar(h.store, "R1", {"testws": workspace_config}).feed(call)  # live, no journal
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text(init_line() + "\n" + result + "\n")
    replay_journal(h.store, "R1", {"testws": workspace_config}, j)
    assert h.store.one("SELECT state, comment_id FROM handoffs")[:] == ("posted", "c1")


def test_restart_alert_aggregates_every_attempt_of_the_group(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    """Crash during a start retry: the doubt of the first attempt and the stream gap of the
    second reach the one alert of the group."""
    h = Harness(tmp_path, settings, workspace_config)
    for run_id, attempt, state, dirty in (("A0", 0, "exited", 0), ("A1", 1, "running", 1)):
        h.store.execute(
            "INSERT INTO runs(run_id, group_id, attempt, workspace, plane_base_url, project_id,"
            " nickname, root_id, issue_id, state, registration_dirty, started_at)"
            " VALUES(?, 'G', ?, 'testws', ?, ?, 'rinzler', 'root-1', 'issue-1', ?, ?, ?)",
            (run_id, attempt, h.ws.plane_base_url, str(h.ws.project_id), state, dirty, attempt),
        )
    j = journal_path(h.settings.state_dir, "A0")
    j.parent.mkdir(parents=True)
    j.write_text(
        tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="initiator") + "\n"
    )
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    (row,) = h.store.all("SELECT facts FROM alerts")
    facts = row["facts"]
    assert '"in_doubt_tool_calls": 1' in facts and '"registration_incomplete": true' in facts


def test_journal_replay_that_keeps_failing_marks_the_registration_incomplete(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import plane_conductor.recovery as recovery_mod

    real = recovery_mod.replay_journal

    def always_dirty(*args: object) -> object:
        reg = real(*args)  # type: ignore[arg-type]
        reg.dirty = True
        return reg

    monkeypatch.setattr(recovery_mod, "replay_journal", always_dirty)
    monkeypatch.setattr(recovery_mod.time, "sleep", lambda _s: None)
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert '"registration_incomplete": true' in h.store.one("SELECT facts FROM alerts")["facts"]


def test_recovery_retries_a_transient_failure_despite_a_malformed_line(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed line is a permanent gap; a store error on another line is retryable.
    The retry still recovers the handoff, and the gap is still reported."""
    import sqlite3

    import plane_conductor.recovery as recovery_mod
    from plane_conductor.stream import StreamRegistrar

    real_insert = StreamRegistrar._insert_call
    failures = [1]

    def flaky(self: StreamRegistrar, *args: object) -> None:
        if failures[0]:
            failures[0] -= 1
            raise sqlite3.OperationalError("database is locked")
        real_insert(self, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(StreamRegistrar, "_insert_call", flaky)
    monkeypatch.setattr(recovery_mod.time, "sleep", lambda _s: None)
    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text(
        "not json\n"
        + tool_use_line("t1", "request_handoff", sub_uuid=SUB, target_role="initiator")
        + "\n"
    )
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.store.one("SELECT tool_use_id FROM handoffs")["tool_use_id"] == "t1"
    facts = h.store.one("SELECT facts FROM alerts")["facts"]
    assert '"registration_incomplete": true' in facts and '"in_doubt_tool_calls": 1' in facts


def test_gap_flag_and_replayed_mark_commit_together(
    tmp_path: Path,
    settings: Settings,
    workspace_config: WorkspaceConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recording the gap fails: the journal is not marked replayed (the next start retries)."""
    import sqlite3

    from plane_conductor.store import Store

    def broken(self: Store, run_id: str) -> None:
        raise sqlite3.OperationalError("disk I/O error")

    h = Harness(tmp_path, settings, workspace_config)
    _run(h, "R1")
    j = journal_path(h.settings.state_dir, "R1")
    j.parent.mkdir(parents=True)
    j.write_text("not json\n")
    monkeypatch.setattr(Store, "record_incomplete_registration", broken)
    recover(h.settings, h.store, {"testws": workspace_config}, proc_root=tmp_path / "noproc")
    assert h.store.one("SELECT replayed FROM runs WHERE run_id='R1'")["replayed"] == 0
