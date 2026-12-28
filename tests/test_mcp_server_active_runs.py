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
from collections.abc import Iterator
from pathlib import Path

import pytest

from plane_conductor import mcp_server
from plane_conductor import store as store_module
from plane_conductor.store import Store, db_path


@pytest.fixture
def log_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    d = tmp_path / "plane-conductor-logs"
    d.mkdir()
    monkeypatch.setenv("LOG_DIR", str(d))
    monkeypatch.delenv("STATE_DIR", raising=False)
    return d


_SLEEP = "import time; time.sleep(60)"
#: An agent with a child: the child inherits the run marker, as the agent's tools do.
_AGENT = (
    "import subprocess, sys, time; "
    f"subprocess.Popen([sys.executable, '-c', {_SLEEP!r}]); time.sleep(60)"
)


def _sleeper(env: dict[str, str]) -> subprocess.Popen[bytes]:
    return subprocess.Popen([sys.executable, "-c", _SLEEP], env={**os.environ, **env})


@pytest.fixture
def agent() -> Iterator[subprocess.Popen[bytes]]:
    """A live run ``r-live`` started the way the runner starts one: its own session, the
    ``CONDUCTOR_RUN_ID`` marker in the environment, a child carrying the marker too."""
    proc = subprocess.Popen(
        [sys.executable, "-c", _AGENT],
        env={**os.environ, "CONDUCTOR_RUN_ID": "r-live"},
        start_new_session=True,
    )
    deadline = time.monotonic() + 10
    while len(mcp_server.marked_pids({"r-live"})) < 2 and time.monotonic() < deadline:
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


def test_running_run_is_listed_and_exited_is_not(
    log_dir: Path, agent: subprocess.Popen[bytes]
) -> None:
    store = _store(log_dir)
    _add_run(store, run_id="r-live", state="running", pid=agent.pid)
    _add_run(store, run_id="r-done", state="exited", nickname="flynn", pid=1)

    active = mcp_server.list_active_agents()

    assert [a["run_id"] for a in active] == ["r-live"]
    assert active[0]["nickname"] == "rinzler"
    assert active[0]["workspace"] == "coinex"
    assert active[0]["issue_id"] == "97526462-6a02-4a6f-9b94-2c734f9e3ed5"
    assert active[0]["pid"] == agent.pid
    assert active[0]["pid_alive"] is True


def test_reused_pid_without_the_run_marker_is_not_alive(log_dir: Path) -> None:
    other = _sleeper({"CONDUCTOR_RUN_ID": "someone-else"})
    try:
        _add_run(_store(log_dir), run_id="r-live", state="running", pid=other.pid)

        active = mcp_server.list_active_agents()
    finally:
        other.kill()
        other.wait()

    assert [(a["run_id"], a["pid_alive"]) for a in active] == [("r-live", False)]


def test_recorded_pid_is_kept_although_its_child_carries_the_marker(
    log_dir: Path, agent: subprocess.Popen[bytes]
) -> None:
    assert len(mcp_server.marked_pids({"r-live"})) == 2
    _add_run(_store(log_dir), run_id="r-live", state="running", pid=agent.pid)

    active = mcp_server.list_active_agents()

    assert [(a["pid"], a["pid_alive"]) for a in active] == [(agent.pid, True)]


def test_live_agent_without_a_recorded_pid_is_alive(
    log_dir: Path, agent: subprocess.Popen[bytes]
) -> None:
    _add_run(_store(log_dir), run_id="r-live", state="starting", pid=None)

    active = mcp_server.list_active_agents()

    assert [(a["run_id"], a["pid"], a["pid_alive"]) for a in active] == [
        ("r-live", agent.pid, True)
    ]


def test_unreadable_state_db_leaves_recent_runs_working(log_dir: Path) -> None:
    state = log_dir / "state"
    state.mkdir()
    db_path(state).write_text("not a database")
    (log_dir / "20261228T185311946373Z-coinex-sark-b2895190.log").write_text("x")

    runs = mcp_server.recent_runs()

    assert [(r["workspace"], r["nickname"]) for r in runs] == [("coinex", "sark")]


def test_starting_run_without_pid_is_listed_as_not_alive(log_dir: Path) -> None:
    store = _store(log_dir)
    _add_run(store, run_id="r-start", state="starting")

    active = mcp_server.list_active_agents()

    assert [(a["run_id"], a["pid"], a["pid_alive"]) for a in active] == [("r-start", None, False)]


def test_no_state_db_means_no_active_runs(log_dir: Path) -> None:
    assert mcp_server.list_active_agents() == []
    assert not (log_dir / "state").exists()


def test_recent_runs_takes_hyphenated_slugs_from_runs(log_dir: Path) -> None:
    store = _store(log_dir)
    _add_run(store, run_id="r-old", state="exited", workspace="acme-corp", nickname="sark")
    (log_dir / "20261228T185311946373Z-acme-corp-sark-b2895190.log").write_text("x")

    runs = mcp_server.recent_runs()

    assert [(r["workspace"], r["nickname"]) for r in runs] == [("acme-corp", "sark")]


def test_stopped_conductor_db_is_read_from_a_read_only_dir(log_dir: Path) -> None:
    """A clean conductor stop removes the WAL sidecars; the read-only reader still opens it."""
    store = _store(log_dir)
    _add_run(store, run_id="r-lost", state="running", pid=None)
    store.close()
    state = log_dir / "state"
    assert not (state / "conductor.db-shm").exists()
    state.chmod(0o500)
    try:
        active = mcp_server.list_active_agents()
    finally:
        state.chmod(0o700)

    assert [(a["run_id"], a["pid_alive"]) for a in active] == [("r-lost", False)]


def test_conductor_stopping_between_check_and_read_is_read_again(
    log_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sidecars vanish after the reader saw them: the read is retried immutable."""
    store = _store(log_dir)
    _add_run(store, run_id="r-lost", state="running", pid=None)
    store.close()
    state = log_dir / "state"
    shm = state / "conductor.db-shm"
    shm.write_bytes(b"")  # what the reader sees before the conductor finishes stopping
    real_connect = sqlite3.connect

    def connect_after_stop(*args: object, **kwargs: object) -> sqlite3.Connection:
        if shm.exists():
            state.chmod(0o700)
            shm.unlink()
            state.chmod(0o500)
        return real_connect(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(store_module.sqlite3, "connect", connect_after_stop)
    state.chmod(0o500)
    try:
        active = mcp_server.list_active_agents()
    finally:
        state.chmod(0o700)

    assert [a["run_id"] for a in active] == ["r-lost"]


def test_wal_left_without_shm_is_not_read_immutable(log_dir: Path) -> None:
    """Rows still in a ``-wal`` would be invisible to an immutable read: the error is raised."""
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


def test_settings_error_leaves_recent_runs_working(
    log_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WEBHOOK_PORT", "not-a-port")
    (log_dir / "20261228T185311946373Z-coinex-sark-b2895190.log").write_text("x")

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
