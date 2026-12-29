"""Token usage formatting and in-place root-issue summary sync in Plane.

Each finished run writes a row to ``run_usage`` and marks ``root_usage_sync.dirty = 1`` in
the same SQLite transaction. ``Watcher`` drains dirty rows sequentially per
``(workspace, root_id)`` with backoff on transient Plane errors — so concurrent roles
finishing on the same root never race to create duplicate summary comments.

Every summary comment ends with ``conductor-usage:<root_id>`` (and carries no
``<mention-component>``); ``webhook.py`` ignores comments containing that marker so
updating the summary never triggers ``auto_resume``.
"""

from __future__ import annotations

import html
import re
import sqlite3
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.exceptions import PlaneAPIError
from plane_conductor.logging_config import get_logger
from plane_conductor.plane_client import PlaneClient
from plane_conductor.store import Store
from plane_conductor.stream import UsageSummary

log = get_logger(__name__)

MARKER_PREFIX = "conductor-usage:"
SYNC_BATCH = 20


def format_tokens(count: int) -> str:
    """Compact human-readable token count: ``842``, ``12.3k``, ``1.42M``."""
    n = max(0, int(count))
    if n < 1_000:
        return str(n)
    if n < 1_000_000:
        text = f"{n / 1_000:.1f}".rstrip("0").rstrip(".")
        return f"{text}k"
    text = f"{n / 1_000_000:.2f}".rstrip("0").rstrip(".")
    return f"{text}M"


def format_duration(seconds: float) -> str:
    """Compact duration: ``42s``, ``3m12s``, ``1h05m``."""
    s = max(0, int(seconds))
    if s < 60:
        return f"{s}s"
    m, s = divmod(s, 60)
    if m < 60:
        return f"{m}m{s:02d}s"
    h, m = divmod(m, 60)
    return f"{h}h{m:02d}m"


def cache_hit_pct(input_tokens: int, cache_read_tokens: int, cache_write_tokens: int) -> int | None:
    """Percentage of prompt input tokens served from cache, or ``None`` when zero."""
    denom = input_tokens + cache_read_tokens + cache_write_tokens
    if denom <= 0:
        return None
    return round(100 * cache_read_tokens / denom)


def format_run_usage_html(
    *,
    runtime: str,
    model: str,
    usage: UsageSummary,
) -> str:
    """Compact HTML suffix appended to a run's ``announce_spawn`` completion comment."""
    label = f"{runtime} ({model})" if model else runtime
    parts = [f"<code>{html.escape(label)}</code>"]
    if usage.has_usage:
        tokens = (
            f"in <code>{format_tokens(usage.input_tokens)}</code>"
            f" / cache_r <code>{format_tokens(usage.cache_read_tokens)}</code>"
            f" / cache_w <code>{format_tokens(usage.cache_write_tokens)}</code>"
            f" / out <code>{format_tokens(usage.output_tokens)}</code>"
        )
        hit = cache_hit_pct(usage.input_tokens, usage.cache_read_tokens, usage.cache_write_tokens)
        if hit is not None and usage.cache_read_tokens > 0:
            tokens += f" ({hit}% cache)"
        parts.append(tokens)
    return " · ".join(parts)


@dataclass
class _Bucket:
    runs: int = 0
    ok_runs: int = 0
    non_ok: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    duration_s: float = 0.0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    models: set[str] = field(default_factory=set)

    @property
    def total_tokens(self) -> int:
        return (
            self.input_tokens
            + self.cache_read_tokens
            + self.cache_write_tokens
            + self.output_tokens
        )

    def add(self, row: sqlite3.Row) -> None:
        self.runs += 1
        status = str(row["status"] or "ok")
        if status == "ok":
            self.ok_runs += 1
        else:
            self.non_ok[status] += 1
        self.duration_s += float(row["duration_s"] or 0.0)
        self.input_tokens += int(row["input_tokens"] or 0)
        self.output_tokens += int(row["output_tokens"] or 0)
        self.cache_read_tokens += int(row["cache_read_tokens"] or 0)
        self.cache_write_tokens += int(row["cache_write_tokens"] or 0)
        model = str(row["model"] or "").strip()
        if model:
            self.models.add(model)


def _format_run_count(bucket: _Bucket) -> str:
    word = "run" if bucket.runs == 1 else "runs"
    if not bucket.non_ok:
        return f"{bucket.runs} {word}"
    details: list[str] = []
    if bucket.ok_runs:
        details.append(f"{bucket.ok_runs} ok")
    for status, count in sorted(bucket.non_ok.items()):
        details.append(f"{count} {status}")
    return f"{bucket.runs} {word} ({', '.join(details)})"


def render_root_summary(root_id: str, rows: list[sqlite3.Row]) -> str:
    """Render the single updatable HTML usage summary comment for a root issue."""
    total = _Bucket()
    by_agent: dict[tuple[str, str, str], _Bucket] = {}
    by_runtime: dict[str, _Bucket] = {}

    for row in rows:
        total.add(row)
        nick = str(row["nickname"])
        role = str(row["role"])
        runtime = str(row["runtime"])
        agent_key = (nick, role, runtime)
        by_agent.setdefault(agent_key, _Bucket()).add(row)
        by_runtime.setdefault(runtime, _Bucket()).add(row)

    hit = cache_hit_pct(total.input_tokens, total.cache_read_tokens, total.cache_write_tokens)
    hit_part = f" · cache hit: <code>{hit}%</code>" if hit is not None else ""

    lines = [
        f"<p><strong>Token usage — {html.escape(_format_run_count(total))}"
        f" · {format_duration(total.duration_s)}</strong></p>",
        f"<p>Total: <strong>{format_tokens(total.total_tokens)}</strong>"
        f" (in: <code>{format_tokens(total.input_tokens)}</code>"
        f" · cache read: <code>{format_tokens(total.cache_read_tokens)}</code>"
        f" · cache write: <code>{format_tokens(total.cache_write_tokens)}</code>"
        f" · out: <code>{format_tokens(total.output_tokens)}</code>{hit_part})</p>",
    ]

    agent_items: list[str] = []
    for (nick, role, runtime), b in sorted(
        by_agent.items(), key=lambda kv: (-kv[1].total_tokens, -kv[1].runs, kv[0])
    ):
        models_str = ", ".join(sorted(b.models))
        rt_desc = f"{runtime} / {models_str}" if models_str else runtime
        agent_items.append(
            f"<li><code>@{html.escape(nick)}</code>"
            f" ({html.escape(role)}, <code>{html.escape(rt_desc)}</code>)"
            f" — <strong>{html.escape(_format_run_count(b))}</strong>"
            f" · {format_duration(b.duration_s)}"
            f" · total <strong>{format_tokens(b.total_tokens)}</strong>"
            f" (in <code>{format_tokens(b.input_tokens)}</code>"
            f" / cache_r <code>{format_tokens(b.cache_read_tokens)}</code>"
            f" / cache_w <code>{format_tokens(b.cache_write_tokens)}</code>"
            f" / out <code>{format_tokens(b.output_tokens)}</code>)</li>"
        )
    if agent_items:
        lines.append("<p><strong>By agent:</strong></p>")
        lines.append(f"<ul>{''.join(agent_items)}</ul>")

    if len(by_runtime) > 1 or by_runtime:
        rt_parts = [
            f"<code>{html.escape(rt)}</code>"
            f" ({html.escape(_format_run_count(b))}, {format_tokens(b.total_tokens)})"
            for rt, b in sorted(by_runtime.items(), key=lambda kv: (-kv[1].total_tokens, kv[0]))
        ]
        lines.append(f"<p><strong>By runtime:</strong> {' · '.join(rt_parts)}</p>")

    lines.append(f"<p>{MARKER_PREFIX}{html.escape(root_id)}</p>")
    return "".join(lines)


async def _find_existing_comment(
    plane: PlaneClient, project_id: UUID, root_uuid: UUID, marker: str
) -> str | None:
    comments = await plane.list_issue_comments_all(project_id, root_uuid)
    for comment in comments:
        if marker in str(comment.get("comment_html") or ""):
            cid = comment.get("id")
            if cid:
                return str(cid)
    return None


async def sync_root_usage(
    store: Store,
    workspaces: dict[str, tuple[WorkspaceConfig, PlaneClient]],
    row: sqlite3.Row,
    *,
    now: float,
    max_attempts: int,
    backoff_s: float,
) -> None:
    """Create or update the single usage-summary comment on ``row['root_id']``."""
    workspace = str(row["workspace"])
    root_id = str(row["root_id"])
    entry = workspaces.get(workspace)
    if entry is None:
        _clear_dirty(store, workspace, root_id, now)
        return
    ws, plane = entry
    if row["plane_base_url"] != ws.plane_base_url or row["project_id"] != str(ws.project_id):
        _clear_dirty(store, workspace, root_id, now)
        return
    try:
        root_uuid = UUID(root_id)
    except ValueError:
        _clear_dirty(store, workspace, root_id, now)
        return

    usage_rows = store.all(
        "SELECT * FROM run_usage WHERE workspace=? AND root_id=? ORDER BY started_at",
        (workspace, root_id),
    )
    if not usage_rows:
        _clear_dirty(store, workspace, root_id, now)
        return

    snapshot_sig = _usage_signature(usage_rows)
    body = render_root_summary(root_id, usage_rows)
    marker = f"{MARKER_PREFIX}{root_id}"
    comment_id: str | None = str(row["comment_id"]) if row["comment_id"] else None

    try:
        if comment_id is not None:
            try:
                await plane.update_issue_comment(ws.project_id, root_uuid, comment_id, body)
                _mark_synced(store, workspace, root_id, comment_id, now, snapshot_sig)
                return
            except PlaneAPIError as exc:
                if exc.status_code != 404:
                    raise
                comment_id = None  # comment was deleted; re-discover or recreate

        try:
            resp = await plane.create_issue_comment(
                ws.project_id,
                root_uuid,
                body,
                external_source="conductor-usage",
                external_id=f"usage:{root_id}",
            )
            cid = str(resp.get("id")) if isinstance(resp, dict) and resp.get("id") else None
            _mark_synced(store, workspace, root_id, cid, now, snapshot_sig)
            return
        except PlaneAPIError as exc:
            if exc.status_code != 409:
                raise
            # External id already exists (e.g. crash between POST and DB update): locate & update.
            existing = await _find_existing_comment(plane, ws.project_id, root_uuid, marker)
            if existing is not None:
                await plane.update_issue_comment(ws.project_id, root_uuid, existing, body)
                _mark_synced(store, workspace, root_id, existing, now, snapshot_sig)
                return
            _clear_dirty(store, workspace, root_id, now)
    except PlaneAPIError as exc:
        if exc.status_code in (403, 404):
            log.warning(
                "usage_sync_dropped",
                workspace=workspace,
                root_id=root_id,
                status=exc.status_code,
            )
            _clear_dirty(store, workspace, root_id, now)
            return
        attempts = int(row["attempts"]) + 1
        log.error(
            "usage_sync_failed",
            workspace=workspace,
            root_id=root_id,
            status=exc.status_code,
            attempts=attempts,
        )
        if attempts >= max_attempts:
            _clear_dirty(store, workspace, root_id, now)
            return
        store.execute(
            "UPDATE root_usage_sync SET attempts=?, next_try_at=?, updated_at=?"
            " WHERE workspace=? AND root_id=?",
            (attempts, now + backoff_s, now, workspace, root_id),
        )


def _usage_signature(rows: list[sqlite3.Row]) -> tuple[int, int, float]:
    """Snapshot fingerprint of ``run_usage`` rows rendered into the Plane summary."""
    token_sum = sum(
        int(r["input_tokens"] or 0)
        + int(r["output_tokens"] or 0)
        + int(r["cache_read_tokens"] or 0)
        + int(r["cache_write_tokens"] or 0)
        for r in rows
    )
    max_ended = max((float(r["ended_at"] or 0.0) for r in rows), default=0.0)
    return (len(rows), token_sum, max_ended)


def _mark_synced(
    store: Store,
    workspace: str,
    root_id: str,
    comment_id: str | None,
    now: float,
    snapshot_sig: tuple[int, int, float],
) -> None:
    """Persist ``comment_id`` and clear ``dirty`` only if no new usage arrived mid-sync."""
    with store.tx() as c:
        cur = c.execute(
            "SELECT count(*) AS n,"
            " COALESCE(SUM(input_tokens + output_tokens + cache_read_tokens + cache_write_tokens), 0) AS tok,"
            " COALESCE(MAX(ended_at), 0.0) AS max_end"
            " FROM run_usage WHERE workspace=? AND root_id=?",
            (workspace, root_id),
        ).fetchone()
        current_sig = (
            (int(cur["n"]), int(cur["tok"]), float(cur["max_end"]))
            if cur is not None
            else (0, 0, 0.0)
        )
        still_fresh = current_sig == snapshot_sig
        c.execute(
            "UPDATE root_usage_sync SET comment_id=COALESCE(?, comment_id),"
            " dirty=CASE WHEN ? THEN 0 ELSE 1 END, attempts=0, updated_at=?"
            " WHERE workspace=? AND root_id=?",
            (comment_id, int(still_fresh), now, workspace, root_id),
        )
    log.info(
        "usage_summary_synced",
        workspace=workspace,
        root_id=root_id,
        comment=comment_id,
        dirty_after=not still_fresh,
    )


def _clear_dirty(store: Store, workspace: str, root_id: str, now: float) -> None:
    store.execute(
        "UPDATE root_usage_sync SET dirty=0, updated_at=? WHERE workspace=? AND root_id=?",
        (now, workspace, root_id),
    )


# -- CLI aggregation --------------------------------------------------------------

GroupBy = Literal["issue", "role", "runtime", "project", "agent"]

_RELATIVE_RE = re.compile(r"^(?P<num>\d+)(?P<unit>[smhdw])$", re.IGNORECASE)
_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 7 * 86400}


def parse_time_bound(value: str, *, now: float) -> float:
    """Parse ``24h``, ``7d``, ``2w`` or an ISO date/datetime (UTC) into epoch seconds."""
    raw = value.strip()
    m = _RELATIVE_RE.fullmatch(raw)
    if m:
        return now - int(m.group("num")) * _UNIT_SECONDS[m.group("unit").lower()]
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"invalid time {value!r}; expected relative (e.g. 24h, 7d) or ISO date (YYYY-MM-DD)"
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.timestamp()


def query_usage(
    db_path: Path,
    *,
    group_by: GroupBy = "issue",
    workspace: str | None = None,
    since: float | None = None,
    until: float | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Aggregate ``run_usage`` rows from ``db_path`` in read-only mode."""
    if not db_path.exists():
        return []
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        where: list[str] = []
        params: list[Any] = []
        if workspace:
            where.append("workspace = ?")
            params.append(workspace.lower())
        if since is not None:
            where.append("started_at >= ?")
            params.append(since)
        if until is not None:
            where.append("started_at <= ?")
            params.append(until)
        clause = f" WHERE {' AND '.join(where)}" if where else ""
        try:
            rows = conn.execute(f"SELECT * FROM run_usage{clause}", params).fetchall()
        except sqlite3.OperationalError:
            return []
    finally:
        conn.close()

    buckets: dict[str, _Bucket] = {}
    for row in rows:
        if group_by == "issue":
            key = f"{row['workspace']}/{row['root_id']}"
        elif group_by == "role":
            key = str(row["role"])
        elif group_by == "runtime":
            key = str(row["runtime"])
        elif group_by == "project":
            key = f"{row['workspace']}/{row['project_id']}"
        else:  # agent
            key = f"@{row['nickname']} ({row['role']}, {row['runtime']})"
        buckets.setdefault(key, _Bucket()).add(row)

    ordered = sorted(
        buckets.items(),
        key=lambda kv: (-kv[1].total_tokens, -kv[1].runs, kv[0]),
    )
    if limit > 0:
        ordered = ordered[:limit]

    out: list[dict[str, Any]] = []
    for key, b in ordered:
        out.append(
            {
                "key": key,
                "runs": b.runs,
                "ok_runs": b.ok_runs,
                "non_ok": dict(sorted(b.non_ok.items())),
                "input_tokens": b.input_tokens,
                "cache_read_tokens": b.cache_read_tokens,
                "cache_write_tokens": b.cache_write_tokens,
                "output_tokens": b.output_tokens,
                "total_tokens": b.total_tokens,
                "cache_hit_pct": cache_hit_pct(
                    b.input_tokens, b.cache_read_tokens, b.cache_write_tokens
                ),
                "duration_s": round(b.duration_s, 1),
                "models": sorted(b.models),
            }
        )
    return out


def format_usage_table(rows: list[dict[str, Any]], *, group_by: str) -> str:
    """Render aggregated usage rows as an aligned plain-text table with a TOTAL footer."""
    if not rows:
        return "No usage data found."
    headers = [
        group_by.upper(),
        "RUNS",
        "IN",
        "CACHE_R",
        "CACHE_W",
        "OUT",
        "TOTAL",
        "CACHE%",
        "TIME",
    ]
    table_rows: list[list[str]] = []
    tot_runs = tot_ok = tot_in = tot_cr = tot_cw = tot_out = 0
    tot_dur = 0.0
    for r in rows:
        runs = int(r["runs"])
        ok = int(r["ok_runs"])
        err = runs - ok
        runs_str = f"{runs} ({err} err)" if err else str(runs)
        pct = r["cache_hit_pct"]
        pct_str = f"{pct}%" if pct is not None else "-"
        table_rows.append(
            [
                str(r["key"]),
                runs_str,
                format_tokens(int(r["input_tokens"])),
                format_tokens(int(r["cache_read_tokens"])),
                format_tokens(int(r["cache_write_tokens"])),
                format_tokens(int(r["output_tokens"])),
                format_tokens(int(r["total_tokens"])),
                pct_str,
                format_duration(float(r["duration_s"])),
            ]
        )
        tot_runs += runs
        tot_ok += ok
        tot_in += int(r["input_tokens"])
        tot_cr += int(r["cache_read_tokens"])
        tot_cw += int(r["cache_write_tokens"])
        tot_out += int(r["output_tokens"])
        tot_dur += float(r["duration_s"])

    tot_err = tot_runs - tot_ok
    tot_pct = cache_hit_pct(tot_in, tot_cr, tot_cw)
    footer = [
        "TOTAL",
        f"{tot_runs} ({tot_err} err)" if tot_err else str(tot_runs),
        format_tokens(tot_in),
        format_tokens(tot_cr),
        format_tokens(tot_cw),
        format_tokens(tot_out),
        format_tokens(tot_in + tot_cr + tot_cw + tot_out),
        f"{tot_pct}%" if tot_pct is not None else "-",
        format_duration(tot_dur),
    ]

    all_rows = [headers, *table_rows, footer]
    widths = [max(len(row[i]) for row in all_rows) for i in range(len(headers))]

    def fmt_line(row: list[str]) -> str:
        cells = [row[0].ljust(widths[0])]
        cells.extend(row[i].rjust(widths[i]) for i in range(1, len(row)))
        return "  ".join(cells)

    sep = "  ".join("-" * w for w in widths)
    lines = [fmt_line(headers), sep, *(fmt_line(r) for r in table_rows), sep, fmt_line(footer)]
    return "\n".join(lines)
