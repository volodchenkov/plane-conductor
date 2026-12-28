"""Read-only MCP server for Plane Conductor.

Exposes introspection of agent runs to Claude Code: the runs the conductor
records as open (its ``conductor.db``, read-only), recent log files, log
contents, extracted final-summary blocks, and a kill-by-PID escape hatch for
stuck agents. No Plane API, no spawn — those stay in the conductor's
webhook path.

Run via the `plane-conductor-mcp` console script: streamable HTTP behind a bearer token
(`mcp_http.py`), port 8772, path `/mcp/conductor`.
"""

from __future__ import annotations

import os
import re
import signal
import sqlite3
import sys
from pathlib import Path
from typing import Any

from mcp.server.mcpserver import MCPServer
from pydantic import ValidationError
from pydantic_settings import SettingsError

from plane_conductor.config import Settings
from plane_conductor.mcp_http import run_http
from plane_conductor.recovery import marked_pids
from plane_conductor.store import db_path, read_only_query

_DEFAULT_LOG_DIR = "/var/log/plane-conductor"
_AGENT_SUMMARY_TAIL_BYTES = 64 * 1024
_PROC = Path("/proc")
# Timestamps with microseconds (what runner.log_path_for writes) and without (older logs).
_LOG_NAME_RE = re.compile(
    r"^(?P<timestamp>\d{8}T\d{6}(?:\d{6})?Z)-(?P<rest>.+)-(?P<issue_short>[0-9a-fA-F]{8})"
    r"\.log(?:\.\d+)?$"
)

mcp = MCPServer("plane-conductor")


def _log_dir() -> Path:
    return Path(os.environ.get("LOG_DIR", _DEFAULT_LOG_DIR))


def _query(sql: str, args: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    """Rows of ``sql`` over the conductor's ``conductor.db``; ``[]`` before its first start
    and while it is stopped.

    The path is resolved by the conductor's own settings (``STATE_DIR``, else
    ``<LOG_DIR>/state``), so the MCP server reads the database the conductor writes.
    """
    rows = read_only_query(db_path(Settings().state_dir), sql, args)
    return [dict(r) for r in rows or []]


def _pid_alive(pid: int) -> bool:
    """Cross-platform liveness check.

    On Linux uses /proc; elsewhere falls back to `kill(pid, 0)` and treats
    PermissionError as alive (process exists, just not ours).
    """
    if sys.platform.startswith("linux") and Path("/proc").exists():
        return Path(f"/proc/{pid}").exists()
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _known_workspace_slugs() -> list[str]:
    """Workspace slugs of the runs the conductor recorded; used to disambiguate
    hyphenated nicknames in log filenames. A hint only: when the settings or the database
    cannot be read the log names are still split at the first hyphen.
    """
    try:
        rows = _query("SELECT DISTINCT workspace FROM runs")
    except (sqlite3.Error, ValidationError, SettingsError, OSError):
        return []
    slugs = {str(r["workspace"]) for r in rows}
    return sorted(slugs, key=len, reverse=True)


def _parse_log_filename(name: str, known_slugs: list[str] | None = None) -> dict[str, str] | None:
    """Parse `<TIMESTAMPZ>-<workspace>-<nickname>-<issue8>.log`.

    Workspace slugs may contain hyphens, so we split using a known-slug list
    (longest match wins). When no list is provided we fall back to assuming
    the workspace is the first hyphen-delimited segment after the timestamp.
    """
    m = _LOG_NAME_RE.match(name)
    if not m:
        return None
    rest = m.group("rest")
    timestamp = m.group("timestamp")
    issue_short = m.group("issue_short")

    workspace: str | None = None
    nickname: str | None = None
    if known_slugs:
        for slug in known_slugs:
            if rest == slug or rest.startswith(slug + "-"):
                workspace = slug
                nickname = rest[len(slug) + 1 :] if rest != slug else ""
                break
    if workspace is None:
        head, _, tail = rest.partition("-")
        if not tail:
            return None
        workspace = head
        nickname = tail
    if not nickname:
        return None
    return {
        "timestamp": timestamp,
        "workspace": workspace,
        "nickname": nickname,
        "issue_short": issue_short,
    }


@mcp.tool()
def list_active_agents() -> list[dict[str, Any]]:
    """List the agent runs the conductor records as open (``starting`` or ``running``).

    Each entry is the run's row from the conductor's state (``run_id``, ``workspace``,
    ``nickname``, ``issue_id``, ``root_id``, ``state``, ``pid``, ``started_at``, ...) plus
    ``pid_alive``: a live process carries this run's ``CONDUCTOR_RUN_ID``, so a reused PID
    is not taken for the agent. The marker is inherited by the agent's children, so ``pid``
    stays the recorded one when it is marked; when the runner failed to record it, it is the
    marked process group leader (the runner starts each run in its own session), else
    ``None``. Without ``/proc`` (macOS) it is only whether the recorded PID exists. An open run whose process is gone is still listed, with
    ``pid_alive: false``: the conductor marks it lost on its next restart. The run's log is
    found with ``recent_runs(issue_prefix=...)``.
    """
    runs = _query("SELECT * FROM runs WHERE state IN ('starting','running') ORDER BY started_at")
    if not _PROC.is_dir():
        # No process environments to read (macOS): only whether the recorded PID exists.
        for run in runs:
            run["pid_alive"] = bool(run["pid"]) and _pid_alive(int(run["pid"]))
        return runs
    marked = marked_pids({str(r["run_id"]) for r in runs}, _PROC)
    for run in runs:
        mine = [pid for pid, rid in marked.items() if rid == run["run_id"]]
        run["pid_alive"] = bool(mine)
        if mine and run["pid"] not in mine:
            run["pid"] = next((pid for pid in mine if _group_leader(pid)), None)
    return runs


def _group_leader(pid: int) -> bool:
    try:
        return os.getpgid(pid) == pid
    except OSError:
        return False


@mcp.tool()
def recent_runs(
    workspace: str | None = None,
    nickname: str | None = None,
    issue_prefix: str | None = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """List most-recent agent runs from log directory.

    Filters: `workspace` (exact slug), `nickname` (exact, e.g. `sark`),
    `issue_prefix` (matches first 8 chars of issue UUID). Sorted by
    timestamp descending. Returns metadata only — call `read_log` to fetch
    contents or `agent_summary` for the final stdout block.

    Logrotate-aware: a single agent run can exist on disk as `*.log` (fresh
    empty stub after rotation) plus one or more `*.log.N` siblings holding
    the actual content. Each agent run is deduplicated to the variant with
    the largest `size_bytes`, so an operator scanning history doesn't see a
    wall of zero-byte stubs hiding the real logs.
    """
    if limit <= 0:
        return []
    ld = _log_dir()
    if not ld.exists():
        return []
    known = _known_workspace_slugs()
    by_base: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for f in ld.glob("*.log*"):
        meta = _parse_log_filename(f.name, known_slugs=known)
        if not meta:
            continue
        if workspace and meta["workspace"] != workspace:
            continue
        if nickname and meta["nickname"] != nickname:
            continue
        if issue_prefix and not meta["issue_short"].startswith(issue_prefix):
            continue
        try:
            stat = f.stat()
        except OSError:
            continue
        key = (
            meta["timestamp"],
            meta["workspace"],
            meta["nickname"],
            meta["issue_short"],
        )
        candidate = {
            **meta,
            "path": str(f),
            "size_bytes": stat.st_size,
            "mtime": stat.st_mtime,
        }
        prev = by_base.get(key)
        if prev is None or candidate["size_bytes"] > prev["size_bytes"]:
            by_base[key] = candidate
    # Pad to microseconds so a log without them sorts before a newer one of the same second.
    out = sorted(
        by_base.values(), key=lambda r: r["timestamp"].rstrip("Z").ljust(21, "0"), reverse=True
    )
    return out[:limit]


@mcp.tool()
def read_log(path: str, max_bytes: int = 50_000) -> dict[str, Any]:
    """Read an agent log file. Truncates from the head if larger than
    `max_bytes` (returns the tail — that's where the final summary lives).
    """
    p = Path(path)
    ld_resolved = _log_dir().resolve()
    try:
        if not p.resolve().is_relative_to(ld_resolved):
            return {"error": f"path outside log_dir: {ld_resolved}"}
    except (OSError, ValueError):
        return {"error": "invalid path"}
    if not p.exists():
        return {"error": f"not found: {path}"}
    try:
        size = p.stat().st_size
        with p.open("rb") as fh:
            if size > max_bytes:
                fh.seek(size - max_bytes)
                truncated = True
            else:
                truncated = False
            data = fh.read()
    except OSError as exc:
        return {"error": str(exc)}
    text = data.decode("utf-8", errors="replace")
    return {
        "path": str(p),
        "size_bytes": size,
        "truncated_to_tail": truncated,
        "content": text,
    }


@mcp.tool()
def agent_summary(path: str) -> dict[str, Any]:
    """Extract the final stdout block of an agent log — the part after
    `# --- stdout/stderr ---`. That's the agent's final message before
    exit. Reads only the trailing chunk to avoid OOM on huge logs.
    """
    p = Path(path)
    ld_resolved = _log_dir().resolve()
    try:
        if not p.resolve().is_relative_to(ld_resolved):
            return {"error": f"path outside log_dir: {ld_resolved}"}
    except (OSError, ValueError):
        return {"error": "invalid path"}
    if not p.exists():
        return {"error": f"not found: {path}"}
    marker = b"# --- stdout/stderr ---"
    try:
        size = p.stat().st_size
        with p.open("rb") as fh:
            if size > _AGENT_SUMMARY_TAIL_BYTES:
                fh.seek(size - _AGENT_SUMMARY_TAIL_BYTES)
                truncated = True
            else:
                truncated = False
            blob = fh.read()
    except OSError as exc:
        return {"error": str(exc)}
    idx = blob.find(marker)
    if idx == -1:
        if truncated:
            return {
                "error": "stdout/stderr marker not found in log tail "
                f"({_AGENT_SUMMARY_TAIL_BYTES} bytes); log may be malformed"
            }
        return {"error": "no stdout/stderr marker found in log"}
    summary = blob[idx + len(marker) :].decode("utf-8", errors="replace").lstrip("\n")
    return {"path": str(p), "summary": summary, "length": len(summary)}


@mcp.tool()
def kill_agent(pid: int, sig: str = "SIGTERM") -> dict[str, Any]:
    """Send a signal to a running agent process group by PID.

    `sig` accepts SIGTERM (default, polite) or SIGKILL (force). Refuses
    if the target process does not look like a `claude --agent` run.
    Targets the whole process group (the runner spawns with
    `start_new_session=True`, so PID == PGID), terminating descendants too.
    """
    if not _pid_alive(pid):
        return {"ok": False, "error": f"pid {pid} not alive"}
    try:
        cmdline = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError as exc:
        return {"ok": False, "error": f"cannot read cmdline: {exc}"}
    if b"claude" not in cmdline or b"--agent" not in cmdline:
        return {
            "ok": False,
            "error": "pid does not look like a claude agent run; refusing",
        }
    try:
        signo = {"SIGTERM": signal.SIGTERM, "SIGKILL": signal.SIGKILL}[sig]
    except KeyError:
        return {"ok": False, "error": f"unsupported signal: {sig}"}
    try:
        os.killpg(pid, signo)
    except OSError as exc:
        return {"ok": False, "error": str(exc)}
    return {"ok": True, "pid": pid, "signal": sig}


def main() -> None:
    """Entry point for the `plane-conductor-mcp` console script (needs `MCP_TOKEN_FILE`)."""
    run_http(mcp, default_path="/mcp/conductor", default_port=8772)


if __name__ == "__main__":
    main()
