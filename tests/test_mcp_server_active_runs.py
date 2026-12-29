"""The MCP server reads agent runs from the conductor's own state (``conductor.db``).

The conductor records every run in the ``runs`` table; the MCP server must show what that
table says — an open run (``starting`` / ``running``) is active, an exited one is not — and
take the workspace slugs it needs for log names from the same table.
"""

from __future__ import annotations

import contextlib
import os
import signal
import sqlite3
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from pydantic_settings import SettingsError

from plane_conductor import mcp_server
from plane_conductor.config import Settings
from plane_conductor.store import Store, db_path

_SLEEP = "import time; time.sleep(60)"
#: An agent with a child: the child inherits the run marker, as the agent's tools do.
_AGENT = (
    "import subprocess, sys, time; "
    f"subprocess.Popen([sys.executable, '-c', {_SLEEP!r}]); time.sleep(60)"
)
_LOG = "20261228T185311946373Z-coinex-sark-b2895190.log"
#: The run marker is read from /proc/<pid>/environ; elsewhere only the recorded PID is checked.
needs_proc = pytest.mark.skipif(not Path("/proc").is_dir(), reason="needs /proc")


@pytest.fixture
def log_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    d = tmp_path / "plane-conductor-logs"
    d.mkdir()
    monkeypatch.setenv("LOG_DIR", str(d))
    monkeypatch.delenv("STATE_DIR", raising=False)
    # the host's runtime.env must not point the reader at a real database
    monkeypatch.setattr(mcp_server, "Settings", lambda: Settings(_env_file=None))  # type: ignore[call-arg]
    return d


@pytest.fixture
def run_id() -> str:
    """A marker no other process on the host carries."""
    return f"r-{uuid.uuid4()}"


def _sleeper(env: dict[str, str]) -> subprocess.Popen[bytes]:
    return subprocess.Popen([sys.executable, "-c", _SLEEP], env={**os.environ, **env})


@pytest.fixture
def agent(run_id: str) -> Iterator[subprocess.Popen[bytes]]:
    """A live run ``run_id`` started the way the runner starts one: its own session, the
    ``CONDUCTOR_RUN_ID`` marker in the environment, a child carrying the marker too."""
    proc = subprocess.Popen(
        [sys.executable, "-c", _AGENT],
        env={**os.environ, "CONDUCTOR_RUN_ID": run_id},
        start_new_session=True,
    )
    deadline = time.monotonic() + 10
    while len(mcp_server.marked_pids({run_id})) < 2 and time.monotonic() < deadline:
        time.sleep(0.05)
    yield proc
    with contextlib.suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)
    proc.wait()


def _store(log_dir: Path) -> Store:
    return Store(db_path(log_dir / "state"))


def _add_run(
    store: Store,
    *,
    run_id: str,
    state: str,
    workspace: str = "coinex",
    nickname: str = "rinzler",
    pid: int | None = None,
) -> None:
    store.execute(
        "INSERT INTO runs(run_id, group_id, workspace, plane_base_url, project_id, nickname,"
        " root_id, issue_id, state, pid, started_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (
            run_id,
            "g-" + run_id,
            workspace,
            "https://plane.example",
            "proj",
            nickname,
            "root-1",
            "97526462-6a02-4a6f-9b94-2c734f9e3ed5",
            state,
            pid,
            time.time(),
        ),
    )


@needs_proc
def test_running_run_is_listed_and_exited_is_not(
    log_dir: Path, run_id: str, agent: subprocess.Popen[bytes]
) -> None:
    store = _store(log_dir)
    _add_run(store, run_id=run_id, state="running", pid=agent.pid)
    _add_run(store, run_id="r-done", state="exited", nickname="flynn", pid=1)

    active = mcp_server.list_active_agents()

    assert [a["run_id"] for a in active] == [run_id]
    assert active[0]["nickname"] == "rinzler"
    assert active[0]["workspace"] == "coinex"
    assert active[0]["issue_id"] == "97526462-6a02-4a6f-9b94-2c734f9e3ed5"
    assert active[0]["pid"] == agent.pid
    assert active[0]["pid_alive"] is True


@needs_proc
def test_reused_pid_without_the_run_marker_is_not_alive(log_dir: Path, run_id: str) -> None:
    other = _sleeper({"CONDUCTOR_RUN_ID": f"r-{uuid.uuid4()}"})
    try:
        _add_run(_store(log_dir), run_id=run_id, state="running", pid=other.pid)

        active = mcp_server.list_active_agents()
    finally:
        other.kill()
        other.wait()

    assert [(a["run_id"], a["pid_alive"]) for a in active] == [(run_id, False)]


@needs_proc
def test_recorded_pid_is_kept_although_its_child_carries_the_marker(
    log_dir: Path, run_id: str, agent: subprocess.Popen[bytes]
) -> None:
    assert len(mcp_server.marked_pids({run_id})) == 2
    _add_run(_store(log_dir), run_id=run_id, state="running", pid=agent.pid)

    active = mcp_server.list_active_agents()

    assert [(a["pid"], a["pid_alive"]) for a in active] == [(agent.pid, True)]


@needs_proc
def test_live_agent_without_a_recorded_pid_is_alive(
    log_dir: Path, run_id: str, agent: subprocess.Popen[bytes]
) -> None:
    _add_run(_store(log_dir), run_id=run_id, state="starting", pid=None)

    active = mcp_server.list_active_agents()

    assert [(a["run_id"], a["pid"], a["pid_alive"]) for a in active] == [(run_id, agent.pid, True)]


def test_without_proc_liveness_is_the_recorded_pid(
    log_dir: Path, run_id: str, agent: subprocess.Popen[bytes], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mcp_server, "_PROC", log_dir / "no-proc")
    store = _store(log_dir)
    _add_run(store, run_id=run_id, state="running", pid=agent.pid)
    _add_run(store, run_id="r-gone", state="running", pid=None)

    active = mcp_server.list_active_agents()

    assert {a["run_id"]: a["pid_alive"] for a in active} == {run_id: True, "r-gone": False}


def test_starting_run_without_pid_is_listed_as_not_alive(log_dir: Path) -> None:
    _add_run(_store(log_dir), run_id="r-start", state="starting")

    active = mcp_server.list_active_agents()

    assert [(a["run_id"], a["pid"], a["pid_alive"]) for a in active] == [("r-start", None, False)]


def test_no_state_db_means_no_active_runs(log_dir: Path) -> None:
    assert mcp_server.list_active_agents() == []
    assert not (log_dir / "state").exists()


def test_recent_runs_takes_hyphenated_slugs_from_runs(log_dir: Path) -> None:
    _add_run(
        _store(log_dir), run_id="r-old", state="exited", workspace="acme-corp", nickname="sark"
    )
    (log_dir / "20261228T185311946373Z-acme-corp-sark-b2895190.log").write_text("x")

    runs = mcp_server.recent_runs()

    assert [(r["workspace"], r["nickname"]) for r in runs] == [("acme-corp", "sark")]


def test_unreadable_state_db_leaves_recent_runs_working(log_dir: Path) -> None:
    state = log_dir / "state"
    state.mkdir()
    db_path(state).write_text("not a database")
    (log_dir / _LOG).write_text("x")

    runs = mcp_server.recent_runs()

    assert [(r["workspace"], r["nickname"]) for r in runs] == [("coinex", "sark")]


def test_settings_error_leaves_recent_runs_working(
    log_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WEBHOOK_PORT", "not-a-port")
    (log_dir / _LOG).write_text("x")

    assert [r["nickname"] for r in mcp_server.recent_runs()] == ["sark"]


def test_settings_source_error_leaves_recent_runs_working(
    log_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken() -> Settings:
        raise SettingsError("error parsing value for field")

    monkeypatch.setattr(mcp_server, "Settings", broken)
    (log_dir / _LOG).write_text("x")

    assert [r["nickname"] for r in mcp_server.recent_runs()] == ["sark"]


def test_running_conductor_db_is_read_from_a_read_only_dir(log_dir: Path) -> None:
    """While the conductor writes, the reader opens the live WAL database read-only."""
    store = _store(log_dir)
    _add_run(store, run_id="r-start", state="starting")
    state = log_dir / "state"
    assert (state / "conductor.db-shm").exists()
    state.chmod(0o500)
    try:
        active = mcp_server.list_active_agents()
    finally:
        state.chmod(0o700)
        store.close()

    assert [a["run_id"] for a in active] == ["r-start"]
    with contextlib.closing(sqlite3.connect(state / "conductor.db")) as conn:
        assert conn.execute("SELECT count(*) FROM runs").fetchone() == (1,)


def test_stopped_conductor_in_a_read_only_dir_means_no_runs(log_dir: Path) -> None:
    """A clean stop removed the WAL sidecars, so a read-only reader cannot open the database:
    the conductor is stopped and runs nothing."""
    store = _store(log_dir)
    _add_run(store, run_id="r-old", state="running", pid=None)
    store.close()
    state = log_dir / "state"
    assert not (state / "conductor.db-shm").exists()
    state.chmod(0o500)
    try:
        active = mcp_server.list_active_agents()
    finally:
        state.chmod(0o700)

    assert active == []


def test_only_cannot_open_reads_as_a_stopped_conductor(log_dir: Path) -> None:
    """No sidecars, but the database opens and the query fails for another reason (here: no
    ``runs`` table): the error is raised, not taken for "conductor stopped"."""
    state = log_dir / "state"
    state.mkdir()
    with contextlib.closing(sqlite3.connect(db_path(state))) as conn:
        conn.execute("CREATE TABLE other(x)")  # rollback journal: opens read-only, no -shm
    state.chmod(0o500)
    try:
        with pytest.raises(sqlite3.OperationalError, match="no such table"):
            mcp_server.list_active_agents()
    finally:
        state.chmod(0o700)


def test_wal_left_without_shm_is_an_error_not_an_empty_list(log_dir: Path) -> None:
    """A ``-wal`` still holds committed rows: the conductor is not cleanly stopped."""
    store = _store(log_dir)
    store.execute("PRAGMA wal_autocheckpoint=0")
    _add_run(store, run_id="r-wal", state="running", pid=None)
    state = log_dir / "state"
    wal = (state / "conductor.db-wal").read_bytes()
    store.close()
    (state / "conductor.db-wal").write_bytes(wal)
    assert not (state / "conductor.db-shm").exists()
    state.chmod(0o500)
    try:
        with pytest.raises(sqlite3.OperationalError):
            mcp_server.list_active_agents()
    finally:
        state.chmod(0o700)
