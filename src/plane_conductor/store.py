"""Durable conductor state — one SQLite (WAL) file (QSALE-55, ADR-4).

Everything the conductor must not lose across a restart lives here: accepted
webhook triggers, the per-key run slots, run attempts, the tower calls read from
the agent's stream, and the outbox of alert comments. The *unique keys* are the
guarantees (SPEC §2):

- ``slots`` PK ``(workspace, nickname, root_id)`` — the atomic claim that keeps
  two copies of one role off one task tree (FR-3);
- ``triggers`` ``(comment_id, member_uuid)`` / ``(comment_id, nickname)`` —
  redelivered or edited webhooks do not create a second run;
- ``alerts`` ``dedupe_key`` — one cause, one comment (NFR-5).

Follows ``workbench.db`` (one connection under an ``RLock``, ``BEGIN IMMEDIATE``
transactions, ``schema_version`` in ``kv``). Calls are synchronous point queries:
at <= 5 concurrent runs and tens of events a day they take milliseconds, so the
event loop is never parked for a noticeable time.
"""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "2"

#: ``triggers.state`` values that never start (or have already finished) a run.
TRIGGER_DEAD_STATES = ("void", "expired")
#: ``triggers.state`` values waiting for the Dispatcher.
TRIGGER_WAITING_STATES = ("new", "deferred", "queued")

SCHEMA = """
CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT);

CREATE TABLE IF NOT EXISTS triggers (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  comment_id TEXT NOT NULL,
  member_uuid TEXT,
  nickname TEXT,
  workspace TEXT NOT NULL,
  plane_base_url TEXT NOT NULL,
  project_id TEXT NOT NULL,
  issue_id TEXT NOT NULL,
  root_id TEXT,
  source_run_id TEXT,
  kind TEXT NOT NULL CHECK(kind IN ('webhook','auto_resume','redeliver')),
  state TEXT NOT NULL CHECK(state IN
    ('received','new','merged','deferred','queued','running','done','expired','void')),
  reason TEXT,
  run_id TEXT,
  triggered_by_email TEXT,
  snapshot TEXT NOT NULL DEFAULT '{}',
  received_at REAL NOT NULL,
  enqueued_at REAL,
  finished_at REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_trig_member ON triggers(comment_id, member_uuid);
CREATE UNIQUE INDEX IF NOT EXISTS ux_trig_nick ON triggers(comment_id, nickname)
  WHERE nickname IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS ux_trig_resume ON triggers(comment_id)
  WHERE kind = 'auto_resume';
CREATE INDEX IF NOT EXISTS ix_trig_wait ON triggers(state, enqueued_at)
  WHERE state IN ('received','new','deferred','queued');
CREATE INDEX IF NOT EXISTS ix_trig_effect ON triggers(source_run_id, nickname, root_id)
  WHERE source_run_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS slots (
  workspace TEXT NOT NULL,
  nickname TEXT NOT NULL,
  root_id TEXT NOT NULL,
  group_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  issue_id TEXT NOT NULL,
  covered_sources TEXT NOT NULL DEFAULT '[]',
  PRIMARY KEY (workspace, nickname, root_id)
);

CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY,
  group_id TEXT NOT NULL,
  attempt INTEGER NOT NULL DEFAULT 0,
  workspace TEXT NOT NULL,
  plane_base_url TEXT NOT NULL,
  project_id TEXT NOT NULL,
  nickname TEXT NOT NULL,
  root_id TEXT NOT NULL,
  issue_id TEXT NOT NULL,
  triggered_by_email TEXT,
  state TEXT NOT NULL CHECK(state IN ('starting','running','exited','lost')),
  registration_dirty INTEGER NOT NULL DEFAULT 0,
  replayed INTEGER NOT NULL DEFAULT 0,
  pid INTEGER,
  pgid INTEGER,
  started_at REAL NOT NULL,
  tower_seen INTEGER NOT NULL DEFAULT 0,
  exit_code INTEGER,
  timed_out INTEGER NOT NULL DEFAULT 0,
  start_failure TEXT,
  in_doubt INTEGER NOT NULL DEFAULT 0,
  outcome_done INTEGER NOT NULL DEFAULT 0,
  ended_at REAL
);
CREATE INDEX IF NOT EXISTS ix_runs_group ON runs(group_id);
CREATE INDEX IF NOT EXISTS ix_runs_open ON runs(state) WHERE state IN ('starting','running');

CREATE TABLE IF NOT EXISTS handoffs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT NOT NULL,
  tool TEXT NOT NULL,
  tool_use_id TEXT NOT NULL UNIQUE,
  workspace TEXT NOT NULL,
  plane_base_url TEXT NOT NULL,
  project_id TEXT NOT NULL,
  issue_id TEXT,
  root_id TEXT,
  target_nickname TEXT,
  comment_id TEXT,
  state TEXT NOT NULL CHECK(state IN ('called','posted','failed')),
  created_at REAL NOT NULL,
  retries INTEGER NOT NULL DEFAULT 0,
  last_try_at REAL,
  alerted INTEGER NOT NULL DEFAULT 0  -- 0 watched, 1 alerted, 2 settled
);
CREATE INDEX IF NOT EXISTS ix_handoff_watch ON handoffs(state, alerted)
  WHERE state = 'posted' AND target_nickname IS NOT NULL AND alerted = 0;
CREATE INDEX IF NOT EXISTS ix_handoff_comment ON handoffs(comment_id);
-- in_doubt() / posted_handoffs(): a run's handoffs by state (retry gate, outcome, recovery)
CREATE INDEX IF NOT EXISTS ix_handoff_run ON handoffs(run_id, state);

CREATE TABLE IF NOT EXISTS alerts (
  dedupe_key TEXT PRIMARY KEY,
  workspace TEXT NOT NULL,
  plane_base_url TEXT NOT NULL,
  project_id TEXT NOT NULL,
  issue_id TEXT NOT NULL,
  reason TEXT NOT NULL,
  facts TEXT NOT NULL DEFAULT '{}',
  state TEXT NOT NULL CHECK(state IN ('new','sending','unknown','sent','dropped')),
  attempts INTEGER NOT NULL DEFAULT 0,
  next_try_at REAL NOT NULL,
  comment_id TEXT,
  created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_alert_due ON alerts(state, next_try_at)
  WHERE state IN ('new','unknown');

CREATE TABLE IF NOT EXISTS run_usage (
  run_id TEXT PRIMARY KEY,
  group_id TEXT NOT NULL,
  attempt INTEGER NOT NULL DEFAULT 0,
  workspace TEXT NOT NULL,
  project_id TEXT NOT NULL,
  root_id TEXT NOT NULL,
  issue_id TEXT NOT NULL,
  nickname TEXT NOT NULL,
  role TEXT NOT NULL,
  runtime TEXT NOT NULL,
  model TEXT NOT NULL DEFAULT '',
  input_tokens INTEGER NOT NULL DEFAULT 0,
  output_tokens INTEGER NOT NULL DEFAULT 0,
  cache_read_tokens INTEGER NOT NULL DEFAULT 0,
  cache_write_tokens INTEGER NOT NULL DEFAULT 0,
  thinking_tokens INTEGER NOT NULL DEFAULT 0,
  model_breakdown TEXT NOT NULL DEFAULT '{}',
  duration_s REAL NOT NULL DEFAULT 0.0,
  status TEXT NOT NULL,
  started_at REAL NOT NULL,
  ended_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_usage_root ON run_usage(workspace, root_id);
CREATE INDEX IF NOT EXISTS ix_usage_started ON run_usage(started_at);
CREATE INDEX IF NOT EXISTS ix_usage_proj ON run_usage(workspace, project_id, started_at);

CREATE TABLE IF NOT EXISTS root_usage_sync (
  workspace TEXT NOT NULL,
  root_id TEXT NOT NULL,
  plane_base_url TEXT NOT NULL,
  project_id TEXT NOT NULL,
  comment_id TEXT,
  dirty INTEGER NOT NULL DEFAULT 1,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_try_at REAL NOT NULL DEFAULT 0,
  updated_at REAL NOT NULL,
  PRIMARY KEY (workspace, root_id)
);
CREATE INDEX IF NOT EXISTS ix_usage_sync_due ON root_usage_sync(dirty, next_try_at)
  WHERE dirty = 1;
"""


def db_path(state_dir: Path) -> Path:
    """The conductor's state database inside ``state_dir`` (``Settings.state_dir``)."""
    return state_dir / "conductor.db"


def read_only_query(path: Path, sql: str, args: tuple[Any, ...] = ()) -> list[sqlite3.Row] | None:
    """Rows of ``sql`` for a process that only looks (the MCP server), opened ``mode=ro``:
    creates and changes nothing. ``None`` when there is nothing to read: the database does
    not exist yet, or the conductor is stopped.

    A read-only reader of a WAL database needs the ``-shm`` file, and a reader in a
    read-only directory (``ProtectSystem=strict``) cannot create it. The running conductor
    keeps it; SQLite removes ``-shm`` and ``-wal`` when the conductor closes the database on
    a clean stop, and a clean stop ends its runs. So a read that fails while neither file
    exists means "conductor stopped" — only that failure (``SQLITE_READONLY`` /
    ``SQLITE_CANTOPEN``); any other error, a missing table included, goes to the caller.
    """
    if not path.exists():
        return None
    conn = sqlite3.connect(f"{path.absolute().as_uri()}?mode=ro", uri=True, timeout=10.0)
    conn.row_factory = sqlite3.Row
    try:
        rows: list[sqlite3.Row] = conn.execute(sql, args).fetchall()
        return rows
    except sqlite3.OperationalError as exc:
        cannot_open = exc.sqlite_errorcode & 0xFF in (
            sqlite3.SQLITE_READONLY,
            sqlite3.SQLITE_CANTOPEN,
        )
        if not cannot_open or Path(f"{path}-shm").exists() or Path(f"{path}-wal").exists():
            raise
        return None
    finally:
        conn.close()


class Store:
    """Thin synchronous SQLite wrapper: one connection, ``RLock``, WAL."""

    def __init__(self, path: Path | str) -> None:
        self.path = str(path)
        if self.path != ":memory:":
            parent = Path(self.path).parent
            parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.conn = sqlite3.connect(
            self.path, isolation_level=None, check_same_thread=False, timeout=10.0
        )
        self.conn.row_factory = sqlite3.Row
        if self.path != ":memory:":
            self.conn.execute("PRAGMA journal_mode=WAL")
            with contextlib.suppress(OSError):
                os.chmod(self.path, 0o600)
        self._lock = threading.RLock()
        self._depth = 0
        self.conn.executescript(SCHEMA)
        self.conn.execute(
            "INSERT OR REPLACE INTO kv(key,value) VALUES('schema_version',?)", (SCHEMA_VERSION,)
        )

    def close(self) -> None:
        self.conn.close()

    def __del__(self) -> None:
        # Python 3.13 warns about an unclosed sqlite3 connection; close quietly on GC.
        with contextlib.suppress(Exception):
            self.conn.close()

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """``BEGIN IMMEDIATE`` transaction; nested use joins the outer one."""
        with self._lock:
            if self._depth:
                self._depth += 1
                try:
                    yield self.conn
                finally:
                    self._depth -= 1
                return
            self.conn.execute("BEGIN IMMEDIATE")
            self._depth = 1
            try:
                yield self.conn
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise
            else:
                self.conn.execute("COMMIT")
            finally:
                self._depth = 0

    def execute(self, sql: str, args: tuple[Any, ...] = ()) -> sqlite3.Cursor:
        with self._lock:
            return self.conn.execute(sql, args)

    def one(self, sql: str, args: tuple[Any, ...] = ()) -> sqlite3.Row | None:
        with self._lock:
            row: sqlite3.Row | None = self.conn.execute(sql, args).fetchone()
            return row

    def scalar(self, sql: str, args: tuple[Any, ...] = ()) -> int:
        """First column of the first row as an int (``SELECT count(*) ...``); 0 when no row."""
        row = self.one(sql, args)
        return int(row[0]) if row is not None else 0

    def in_doubt(self, run_id: str) -> int:
        """Tool calls of ``run_id`` whose effect is unknown: results that said
        ``outcome_unknown`` (``runs.in_doubt``) plus handoffs that started and never got a
        result (``called``); ``0`` for an unknown run.

        The one definition used by start-retry eligibility, the run outcome and recovery.
        Works inside :meth:`tx` too (same connection, re-entrant lock).
        """
        return self.scalar(
            "SELECT in_doubt + (SELECT count(*) FROM handoffs WHERE run_id=? AND state='called')"
            " FROM runs WHERE run_id=?",
            (run_id, run_id),
        )

    def record_incomplete_registration(self, run_id: str) -> None:
        """Mark ``run_id``'s registration as not complete (``runs.registration_dirty``)."""
        self.execute("UPDATE runs SET registration_dirty=1 WHERE run_id=?", (run_id,))

    def posted_handoffs(self, run_id: str) -> int:
        """Handoffs / initiator messages ``run_id`` posted (tower returned a comment id).

        Used by the run outcome (did it tell anyone) and by start-retry eligibility (a new
        attempt would post again). Works inside :meth:`tx` too.
        """
        return self.scalar(
            "SELECT count(*) FROM handoffs WHERE run_id=? AND state='posted'", (run_id,)
        )

    def all(self, sql: str, args: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(sql, args).fetchall()

    # -- kv -------------------------------------------------------------------

    def kv_get(self, key: str) -> str | None:
        row = self.one("SELECT value FROM kv WHERE key=?", (key,))
        return None if row is None else str(row["value"])

    def kv_set(self, key: str, value: str) -> None:
        self.execute("INSERT OR REPLACE INTO kv(key,value) VALUES(?,?)", (key, value))

    # -- retention ------------------------------------------------------------

    def purge(
        self,
        *,
        now: float,
        state_retention_s: float,
        dedupe_retention_s: float,
        usage_retention_s: float | None = None,
    ) -> int:
        """Delete terminal rows past retention. Non-terminal rows are never touched.

        Terminal triggers are kept ``dedupe_retention`` ("no second run for the same
        comment + addressee for a year"); per-run token usage is kept ``usage_retention``
        (defaults to ``dedupe_retention``); other terminal rows ``state_retention``.
        """
        usage_ret = dedupe_retention_s if usage_retention_s is None else usage_retention_s
        n = 0
        with self.tx() as c:
            n += c.execute(
                "DELETE FROM triggers WHERE state IN ('done','merged','void','expired')"
                " AND COALESCE(finished_at, received_at) < ?",
                (now - dedupe_retention_s,),
            ).rowcount
            n += c.execute(
                "DELETE FROM runs WHERE state IN ('exited','lost') AND outcome_done=1"
                " AND COALESCE(ended_at, started_at) < ?",
                (now - state_retention_s,),
            ).rowcount
            n += c.execute(
                "DELETE FROM handoffs WHERE (alerted != 0 OR state != 'posted') AND created_at < ?",
                (now - state_retention_s,),
            ).rowcount
            n += c.execute(
                "DELETE FROM alerts WHERE state IN ('sent','dropped') AND created_at < ?",
                (now - state_retention_s,),
            ).rowcount
            n += c.execute(
                "DELETE FROM run_usage WHERE ended_at < ?",
                (now - usage_ret,),
            ).rowcount
            n += c.execute(
                "DELETE FROM root_usage_sync WHERE dirty = 0 AND updated_at < ?",
                (now - usage_ret,),
            ).rowcount
        return n


def record_run_usage(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    group_id: str,
    attempt: int,
    workspace: str,
    plane_base_url: str,
    project_id: str,
    root_id: str,
    issue_id: str,
    nickname: str,
    role: str,
    runtime: str,
    model: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_tokens: int,
    cache_write_tokens: int,
    thinking_tokens: int,
    model_breakdown: dict[str, dict[str, int]],
    duration_s: float,
    status: str,
    started_at: float,
    ended_at: float,
) -> None:
    """Persist one run's token usage and mark its root issue's Plane summary dirty."""
    conn.execute(
        "INSERT OR REPLACE INTO run_usage(run_id, group_id, attempt, workspace, project_id,"
        " root_id, issue_id, nickname, role, runtime, model, input_tokens, output_tokens,"
        " cache_read_tokens, cache_write_tokens, thinking_tokens, model_breakdown,"
        " duration_s, status, started_at, ended_at)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            run_id,
            group_id,
            attempt,
            workspace,
            project_id,
            root_id,
            issue_id,
            nickname,
            role,
            runtime,
            model,
            input_tokens,
            output_tokens,
            cache_read_tokens,
            cache_write_tokens,
            thinking_tokens,
            json.dumps(model_breakdown, ensure_ascii=False, sort_keys=True),
            max(0.0, float(duration_s)),
            status,
            started_at,
            ended_at,
        ),
    )
    conn.execute(
        "INSERT INTO root_usage_sync(workspace, root_id, plane_base_url, project_id, dirty,"
        " attempts, next_try_at, updated_at) VALUES(?,?,?,?, 1, 0, ?, ?)"
        " ON CONFLICT(workspace, root_id) DO UPDATE SET"
        " plane_base_url=excluded.plane_base_url, project_id=excluded.project_id,"
        " dirty=1, attempts=0, next_try_at=excluded.next_try_at, updated_at=excluded.updated_at",
        (workspace, root_id, plane_base_url, project_id, ended_at, ended_at),
    )


def loads(raw: str | None, default: Any) -> Any:
    """``json.loads`` that never raises."""
    if not raw:
        return default
    try:
        return json.loads(raw)
    except ValueError:
        return default
