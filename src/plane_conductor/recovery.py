"""Startup recovery (QSALE-55 SPEC §4.5, ADR-5).

Agents are children of conductor and ``KillMode=mixed`` ends them when it stops, so after a
restart there is normally no live agent. Conductor does **not** adopt survivors; it makes sure
none is left, then repairs the store *before* the Dispatcher starts:

(a) kill every process whose environment carries ``CONDUCTOR_RUN_ID`` of any known run —
    independent of stored pid/pgid (a crash between process creation and persisting the pgid
    is covered) and immune to pid reuse;
(b) only when none is left, delete **every** slot (a slot without a live group is never valid);
(c) runs ``starting|running`` → ``lost``; their triggers → ``done`` (not replayed: no duplicate
    work); one ``conductor_restart`` alert per group;
(d) replay the stream journal of every run not yet replayed through the normal parser — a
    comment that committed just before the crash is still watched (FR-4);
(e) exited runs without an outcome are treated like lost ones;
(f) alerts ``sending`` → ``unknown`` (reconciled before any new POST).

Waiting triggers (``received``/``new``/``deferred``/``queued``) are untouched: the queue and the
accepted handoffs survive a restart.
"""

from __future__ import annotations

import contextlib
import os
import signal
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path

from plane_conductor import alerts
from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.config import Settings
from plane_conductor.logging_config import get_logger
from plane_conductor.redaction import error_detail
from plane_conductor.runner import journal_path
from plane_conductor.store import Store, record_run_usage
from plane_conductor.stream import (
    UsageSummary,
    record_incomplete_registration,
    replay_journal,
    replay_result,
)

log = get_logger(__name__)

ENV_KEY = b"CONDUCTOR_RUN_ID="


@dataclass
class _LostGroup:
    """What the one restart alert of a run group says, over every attempt of the group."""

    run: sqlite3.Row  # any attempt: workspace, issue and nickname are the group's
    in_doubt: int = 0
    incomplete: bool = False


def marked_pids(run_ids: set[str], proc_root: Path = Path("/proc")) -> dict[int, str]:
    """``{pid: run_id}`` of live processes marked with a known ``CONDUCTOR_RUN_ID``."""
    found: dict[int, str] = {}
    me = os.getpid()
    try:
        entries = os.listdir(proc_root)
    except OSError:
        return found
    for name in entries:
        if not name.isdigit() or int(name) == me:
            continue
        try:
            raw = (proc_root / name / "environ").read_bytes()
        except OSError:
            continue
        for item in raw.split(b"\0"):
            if item.startswith(ENV_KEY):
                rid = item[len(ENV_KEY) :].decode("utf-8", "replace")
                if rid in run_ids:
                    found[int(name)] = rid
                break
    return found


def kill_survivors(store: Store, *, proc_root: Path = Path("/proc"), wait: float = 5.0) -> int:
    """Step (a). Returns how many marked processes were found (and killed)."""
    run_ids = {str(r["run_id"]) for r in store.all("SELECT run_id FROM runs")}
    if not run_ids:
        return 0
    total = 0
    deadline = time.monotonic() + wait
    while True:
        pids = marked_pids(run_ids, proc_root)
        if not pids:
            return total
        total = max(total, len(pids))
        for pid, rid in pids.items():
            log.error("survivor_killed", pid=pid, run_id=rid)
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(os.getpgid(pid), signal.SIGKILL)
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, signal.SIGKILL)
        if time.monotonic() >= deadline:
            log.error("survivors_remain", count=len(pids))
            return total
        time.sleep(0.2)


def recover(
    settings: Settings,
    store: Store,
    workspaces: dict[str, WorkspaceConfig],
    *,
    proc_root: Path = Path("/proc"),
) -> dict[str, int]:
    """Run steps (a)-(f). Synchronous: nothing else runs yet. Returns counters for the log."""
    stats = {"survivors": 0, "lost_runs": 0, "replayed": 0, "alerts_unknown": 0}
    legacy = settings.log_dir / ".active"
    if legacy.is_dir() and any(legacy.glob("*.json")):
        log.warning("legacy_sentinel_ignored", path=str(legacy))

    stats["survivors"] = kill_survivors(store, proc_root=proc_root)
    still = marked_pids({str(r["run_id"]) for r in store.all("SELECT run_id FROM runs")}, proc_root)
    if still:
        # a process we could not kill: keep the slots, the owner has to look (ERROR logged above)
        log.error("recovery_slots_kept_survivors", pids=sorted(still))
        return stats

    now = time.time()
    # (d) first: so the alert facts of (c) know about unfinished tool calls
    pending = store.all(
        "SELECT run_id FROM runs WHERE replayed=0 AND state IN ('starting','running','lost','exited')"
    )
    # Runs whose registration this start knows is incomplete, whether or not SQLite took the
    # mark: the restart alert below says so even when the write failed.
    incomplete: set[str] = set()
    replayed_usage: dict[str, UsageSummary] = {}
    for r in pending:
        run_id = str(r["run_id"])
        try:
            for attempt in range(3):
                reg = replay_journal(
                    store, run_id, workspaces, journal_path(settings.state_dir, run_id)
                )
                result = replay_result(reg)
                if not result.retryable:
                    break
                time.sleep(0.2 * (attempt + 1))
            replayed_usage[run_id] = reg.usage
            clean = not result.retryable
            if clean:
                if result.gap:
                    incomplete.add(run_id)
                # done as far as any replay can go; a gap (a line that is not JSON) is
                # recorded in the same transaction, so "replayed" never hides it
                with store.tx():
                    if result.gap:
                        store.record_incomplete_registration(run_id)
                    store.execute("UPDATE runs SET replayed=1 WHERE run_id=?", (run_id,))
                stats["replayed"] += 1
            else:
                # keep replayed=0: the next start retries; a failed registration is not forgotten.
                # Until then the replay may have missed a write: the alert says so.
                incomplete.add(run_id)
                record_incomplete_registration(store, run_id, cause="journal_replay_failed")
                log.error("journal_replay_incomplete", run_id=run_id)
        except sqlite3.Error as exc:  # replayed stays 0: the next start retries
            incomplete.add(run_id)
            log.error("journal_replay_failed", run_id=run_id, error=error_detail(exc))

    with store.tx() as c:
        c.execute("DELETE FROM slots")  # (b)
        interrupted = c.execute(
            "SELECT * FROM runs WHERE state IN ('starting','running')"
            " OR (state='exited' AND outcome_done=0)"
        ).fetchall()
        # one alert per group, with the facts of every attempt (a crash during a start
        # retry leaves the first attempt's doubt and the second's stream gap)
        groups: dict[str, _LostGroup] = {}
        for run in interrupted:
            run_id = str(run["run_id"])
            c.execute(
                "UPDATE runs SET state='lost', outcome_done=1, ended_at=? WHERE run_id=?",
                (now, run_id),
            )
            c.execute(
                "UPDATE triggers SET state='done', finished_at=? WHERE state='running' AND run_id=?",
                (now, run_id),
            )
            has_existing_usage = (
                c.execute("SELECT 1 FROM run_usage WHERE run_id=?", (run_id,)).fetchone()
                is not None
            )
            if not has_existing_usage or run_id in replayed_usage:
                ws = workspaces.get(str(run["workspace"]))
                agent_cfg = ws.agents_by_nickname().get(str(run["nickname"])) if ws else None
                role = (
                    agent_cfg.prompt_role.rsplit(":", 1)[-1]
                    if agent_cfg is not None
                    else str(run["nickname"])
                )
                runtime = agent_cfg.runtime if agent_cfg is not None else "claude"
                fallback_model = agent_cfg.model or "" if agent_cfg is not None else ""
                if run_id in replayed_usage:
                    u = replayed_usage[run_id]
                else:
                    # Run was already marked replayed=1 without a usage row: read journal now.
                    u = replay_journal(
                        store,
                        run_id,
                        workspaces,
                        journal_path(settings.state_dir, run_id),
                        default_model=fallback_model,
                    ).usage
                record_run_usage(
                    c,
                    run_id=run_id,
                    group_id=str(run["group_id"]),
                    attempt=int(run["attempt"]),
                    workspace=str(run["workspace"]),
                    plane_base_url=str(run["plane_base_url"]),
                    project_id=str(run["project_id"]),
                    root_id=str(run["root_id"]),
                    issue_id=str(run["issue_id"]),
                    nickname=str(run["nickname"]),
                    role=role,
                    runtime=runtime,
                    model=u.model or fallback_model,
                    input_tokens=u.input_tokens,
                    output_tokens=u.output_tokens,
                    cache_read_tokens=u.cache_read_tokens,
                    cache_write_tokens=u.cache_write_tokens,
                    thinking_tokens=u.thinking_tokens,
                    model_breakdown=u.by_model,
                    duration_s=max(0.0, now - float(run["started_at"])),
                    status="lost",
                    started_at=float(run["started_at"]),
                    ended_at=now,
                )
            group = groups.setdefault(str(run["group_id"]), _LostGroup(run))
            group.in_doubt += store.in_doubt(run_id)
            # a stream event was lost or the journal could not be replayed before the crash
            group.incomplete = (
                group.incomplete or bool(run["registration_dirty"]) or run_id in incomplete
            )
        for group_id, group in groups.items():
            run = group.run
            alerts.enqueue(
                c,
                reason="conductor_restart",
                subject=group_id,
                workspace=run["workspace"],
                plane_base_url=run["plane_base_url"],
                project_id=run["project_id"],
                issue_id=run["issue_id"],
                facts={
                    "nickname": run["nickname"],
                    "issue": run["issue_id"],
                    "in_doubt_tool_calls": group.in_doubt or None,
                    "registration_incomplete": group.incomplete or None,
                    "note": "mention the agent again if the work is not finished",
                },
                now=now,
            )
            stats["lost_runs"] += 1
        # triggers 'running' for runs that no longer exist as open runs
        c.execute("UPDATE triggers SET state='done', finished_at=? WHERE state='running'", (now,))
        stats["alerts_unknown"] = c.execute(
            "UPDATE alerts SET state='unknown' WHERE state='sending'"
        ).rowcount  # (f)
    log.info("recovery_done", **stats)
    return stats
