"""Shared test infrastructure for the QSALE-55 reliability tests (NFR-1: no real Plane/LLM).

- ``FakePlane`` — in-memory stand-in for ``PlaneClient`` with injectable failures.
- ``fake_agent_cli`` — a scripted agent CLI (claude or codex) printing scripted lines per attempt.
- ``Harness`` — store + runner + dispatcher + watcher wired together on a temp dir.
"""

from __future__ import annotations

import asyncio
import json
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.config import Settings
from plane_conductor.dispatcher import Dispatcher
from plane_conductor.exceptions import PlaneAPIError
from plane_conductor.roots import RootCache
from plane_conductor.runner import Runner
from plane_conductor.store import Store
from plane_conductor.watcher import Watcher

ISSUE = "33333333-3333-3333-3333-333333333333"
ROOT = "44444444-4444-4444-4444-444444444444"
SUB = "55555555-5555-5555-5555-555555555555"
SARK_M = "11111111-1111-1111-1111-111111111111"
RINZLER_M = "22222222-2222-2222-2222-222222222222"


@contextmanager
def isolated_secrets() -> Iterator[None]:
    """Secrets registered for redaction inside the block are gone after it (the registry is
    process-wide). Used by the autouse fixture around every test."""
    from plane_conductor import redaction

    saved = set(redaction._SECRET_VALUES)
    try:
        yield
    finally:
        redaction._SECRET_VALUES.clear()
        redaction._SECRET_VALUES.update(saved)


class LogRecorder:
    """Stands in for a module's structlog logger: structlog loggers are cached once any app
    configured them, so tests capture by replacing the module's ``log``."""

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def _add(self, event: str, **kw: Any) -> None:
        self.records.append({"event": event, **kw})

    error = warning = info = debug = exception = _add


class FakePlane:
    """Just enough of ``PlaneClient`` for runner / dispatcher / watcher."""

    def __init__(self) -> None:
        self.members: dict[str, dict[str, Any]] = {
            SARK_M: {"email": "sark@example.io"},
            RINZLER_M: {"email": "rinzler@example.io"},
        }
        self.project_members: list[dict[str, Any]] | None = None
        self.parents: dict[str, str | None] = {}
        self.issue_comments: dict[str, list[dict[str, Any]]] = {}
        self.created: list[dict[str, Any]] = []
        self.updated: list[tuple[str, str]] = []
        self.create_failures: list[BaseException] = []
        self.lose_response_once = False
        self.get_issue_error: BaseException | None = None
        self.members_error: BaseException | None = None
        self.seen_external_ids: dict[str, str] = {}
        self._n = 0

    async def get_member(self, member_id: Any) -> dict[str, Any]:
        key = str(member_id).lower()
        if key not in self.members:
            raise PlaneAPIError(404, f"missing {member_id}")
        return self.members[key]

    async def list_project_members(self, project_id: Any) -> list[dict[str, Any]]:
        if self.members_error is not None:
            raise self.members_error
        if self.project_members is not None:
            return self.project_members
        return list(self.members.values())

    async def get_issue(self, project_id: Any, issue_id: Any) -> dict[str, Any]:
        if self.get_issue_error is not None:
            raise self.get_issue_error
        key = str(issue_id)
        return {"id": key, "parent": self.parents.get(key)}

    async def list_issue_comments(self, project_id: Any, issue_id: Any) -> list[dict[str, Any]]:
        return list(self.issue_comments.get(str(issue_id), []))

    async def list_issue_comments_all(self, project_id: Any, issue_id: Any) -> list[dict[str, Any]]:
        return await self.list_issue_comments(project_id, issue_id)

    async def create_issue_comment(
        self,
        project_id: Any,
        issue_id: Any,
        comment_html: str,
        *,
        external_source: str | None = None,
        external_id: str | None = None,
    ) -> dict[str, Any]:
        if self.create_failures:
            raise self.create_failures.pop(0)
        if external_id and external_id in self.seen_external_ids:
            raise PlaneAPIError(409, "external id exists", method="POST")
        self._n += 1
        cid = f"c{self._n}"
        rec = {"issue": str(issue_id), "html": comment_html, "id": cid, "external_id": external_id}
        self.created.append(rec)
        if external_id:
            self.seen_external_ids[external_id] = cid
        self.issue_comments.setdefault(str(issue_id), []).append(
            {"id": cid, "comment_html": comment_html}
        )
        if self.lose_response_once:
            self.lose_response_once = False
            raise PlaneAPIError(0, "transport error: response lost", method="POST")
        return {"id": cid}

    async def update_issue_comment(
        self, project_id: Any, issue_id: Any, comment_id: Any, comment_html: str
    ) -> dict[str, Any]:
        self.updated.append((str(comment_id), comment_html))
        return {"id": comment_id}

    async def aclose(self) -> None:
        pass


# ---------------------------------------------------------------------------
# claude stream lines
# ---------------------------------------------------------------------------


def init_line(tower: str | None = "connected") -> str:
    servers: list[dict[str, Any]] = [{"name": "tavily", "status": "failed"}]
    if tower is not None:
        servers.insert(0, {"name": "plane-tower", "status": tower})
    return json.dumps({"type": "system", "subtype": "init", "mcp_servers": servers})


def tool_use_line(tool_use_id: str, tool: str, **tool_input: Any) -> str:
    return json.dumps(
        {
            "type": "assistant",
            "message": {
                "content": [
                    {
                        "type": "tool_use",
                        "id": tool_use_id,
                        "name": f"mcp__plane-tower__{tool}",
                        "input": tool_input,
                    }
                ]
            },
        }
    )


def tool_result_line(tool_use_id: str, payload: Any, *, is_error: bool = False) -> str:
    content = payload if isinstance(payload, str) else json.dumps(payload)
    return json.dumps(
        {
            "type": "user",
            "message": {
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": tool_use_id,
                        "content": content,
                        "is_error": is_error,
                    }
                ]
            },
        }
    )


def result_line() -> str:
    return json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": "ok"})


def handoff_lines(
    tool_use_id: str, comment_id: str, *, role: str = "initiator", issue: str = SUB
) -> list[str]:
    """tool_use + successful tool_result of ``request_handoff``."""
    return [
        tool_use_line(tool_use_id, "request_handoff", sub_uuid=issue, target_role=role),
        tool_result_line(tool_use_id, {"comment_id": comment_id, "target_role": role}),
    ]


def good_run(*extra: str) -> list[str]:
    """init (tower up) + the given lines + result."""
    return [init_line(), *extra, result_line()]


#: The background child of :func:`fake_agent_cli`: ``<script> <seconds> [<pid_file>]``. With a
#: pid file it writes its pid there and ignores SIGTERM, noting the first one's time in
#: ``<pid_file>.term`` (a test can then time the TERM → KILL escalation).
_BG_CHILD = """import os, signal, sys, time
seconds, pid_file = float(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else ""
if pid_file:
    def noted(*_):
        if not os.path.exists(pid_file + ".term"):
            open(pid_file + ".term", "w").write(repr(time.time()))
    signal.signal(signal.SIGTERM, noted)
    open(pid_file, "w").write(str(os.getpid()))
time.sleep(seconds)
"""


def fake_agent_cli(
    tmp: Path,
    attempts: list[dict[str, Any]],
    name: str = "fake_claude",
    *,
    read_stdin: bool = True,
    argv_file: Path | None = None,
    stdin_file: Path | None = None,
    env_file: Path | None = None,
    env_keys: tuple[str, ...] = (),
) -> str:
    """A scripted agent CLI (stands in for ``claude`` or ``codex``): per invocation ``n``
    it replays ``attempts[min(n, last)]``.

    attempt keys: ``lines`` (printed to stdout), ``exit`` (code), ``sleep`` (seconds before
    exit), ``bg`` (seconds a background child keeps the process group alive after exit),
    ``bg_stderr_only`` (the background child keeps only stderr open), ``bg_pid_file`` (the
    background child writes its pid there and ignores SIGTERM, noting the first one's
    ``time.time()`` in ``<bg_pid_file>.term``), ``stderr`` (text),
    ``on_term`` (lines printed when SIGTERM arrives, before exiting).
    ``read_stdin=False``: the prompt is never read (a stuck child).
    ``argv_file`` / ``stdin_file``: the last invocation's arguments (JSON list, without the
    program) and stdin are written there.
    ``env_file``: the last invocation's values of ``env_keys`` (JSON object, absent keys left out).
    """
    if read_stdin:
        read = "prompt = sys.stdin.read()\n"
        if stdin_file is not None:
            read += f"open({str(stdin_file)!r}, 'w').write(prompt)\n"
    else:
        read = ""
    if argv_file is not None:
        read += f"json.dump(sys.argv[1:], open({str(argv_file)!r}, 'w'))\n"
    if env_file is not None:
        read += (
            f"json.dump({{k: os.environ[k] for k in {list(env_keys)!r} if k in os.environ}},"
            f" open({str(env_file)!r}, 'w'))\n"
        )
    spec = tmp / f"{name}.json"
    spec.write_text(json.dumps(attempts))
    bg_child = tmp / f"{name}-bg.py"
    bg_child.write_text(_BG_CHILD)
    script = tmp / name
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, os, signal, subprocess, sys, time\n"
        + read
        + f"spec = json.load(open({str(spec)!r}))\n"
        f"cnt = {str(tmp / (name + '.count'))!r}\n"
        "n = int(open(cnt).read()) if os.path.exists(cnt) else 0\n"
        "open(cnt, 'w').write(str(n + 1))\n"
        "a = spec[min(n, len(spec) - 1)]\n"
        "def on_term(*_):\n"
        "    for line in a.get('on_term', []):\n"
        "        sys.stdout.write(line + '\\n'); sys.stdout.flush()\n"
        "    sys.exit(143)\n"
        "if a.get('on_term'): signal.signal(signal.SIGTERM, on_term)\n"
        "if a.get('bg'):\n"
        "    out = subprocess.DEVNULL if a.get('bg_stderr_only') else None\n"
        f"    subprocess.Popen([sys.executable, {str(bg_child)!r}, str(a['bg']),"
        " a.get('bg_pid_file', '')], stdout=out)\n"
        "for line in a.get('lines', []):\n"
        "    sys.stdout.write(line.replace('@N@', str(n)) + '\\n'); sys.stdout.flush()\n"
        "if a.get('stderr'): sys.stderr.write(a['stderr'] + '\\n')\n"
        "time.sleep(a.get('sleep', 0))\n"
        "sys.exit(a.get('exit', 0))\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return str(script)


#: old name, kept for tests outside the runner (``test_server.py``)
fake_claude = fake_agent_cli


def fake_git(tmp: Path, body: str, name: str = "fake_git") -> str:
    """A ``git`` stand-in: records its argv to ``<name>-argv.json``, then runs ``body``
    (Python; ``json, os, subprocess, sys, time`` imported). Tests never use the host git."""
    script = tmp / name
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, os, subprocess, sys, time\n"
        f"json.dump(sys.argv[1:], open({str(tmp / (name + '-argv.json'))!r}, 'w'))\n" + body
    )
    script.chmod(0o755)
    return str(script)


@dataclass(frozen=True)
class ProcStat:
    """What tests read of a process from ``/proc/<pid>/stat``."""

    state: str  # "R", "S", "Z" (zombie), …
    pgrp: int
    start_time: str  # clock ticks since boot: with the pid, the process's identity


def proc_stat(pid: int | str) -> ProcStat | None:
    """``/proc/<pid>/stat`` of ``pid``; ``None`` when there is no such process (Linux)."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    fields = raw[raw.rindex(")") + 2 :].split()  # after "pid (comm) "
    return ProcStat(state=fields[0], pgrp=int(fields[2]), start_time=fields[19])


def running(pid: int) -> bool:
    """``pid`` exists and is not a zombie (``kill(pid, 0)`` succeeds for an unreaped one)."""
    st = proc_stat(pid)
    return st is not None and st.state != "Z"


class TrackedPids(list[int]):
    """The ``kill_after_test`` fixture: pids with their start time taken when each is added,
    so teardown signals the process itself — never one gone by then, never a reused pid."""

    def __init__(self) -> None:
        super().__init__()
        #: pid → start time when added (``None``: already gone then)
        self.started: dict[int, str | None] = {}

    def append(self, pid: int) -> None:
        super().append(pid)
        st = proc_stat(pid)
        self.started[pid] = st.start_time if st is not None else None

    def same_process(self, pid: int) -> bool:
        """Still the process that was added (not gone, pid not reused)."""
        then = self.started.get(pid)
        st = proc_stat(pid)
        return then is not None and st is not None and st.start_time == then


CODEX_OVERRIDES = "# Runtime: Codex\n\nOverrides for codex exec."


def fake_plugins(
    index: Path,
    plugins_root: Path,
    *,
    sdlc_skills: tuple[str, ...] = (
        "agent-base",
        "plane-operations",
        "artifact-templates",
        "step-execution-discipline",
        "code-review-discipline",
    ),
    other: dict[str, tuple[str, ...]] | None = None,
    overrides: str | None = CODEX_OVERRIDES,
    sdlc: bool = True,
    agents: dict[str, str] | None = None,
) -> dict[str, Path]:
    """An ``installed_plugins.json`` at ``index`` over fake plugin installs under ``plugins_root``.

    ``other``: plugin name → its skill names. ``overrides=None``: no ``runtimes/codex.md``.
    ``agents``: sdlc-agents role name → body of its ``agents/<name>.md``.
    Returns plugin name → install path.
    """
    installs: dict[str, tuple[str, ...]] = dict(other or {})
    if sdlc:
        installs["sdlc-agents"] = sdlc_skills
    roots: dict[str, Path] = {}
    entries: dict[str, list[dict[str, Any]]] = {}
    for plugin, skills in installs.items():
        root = plugins_root / plugin / "1.0.0"
        for skill in skills:
            (root / "skills" / skill).mkdir(parents=True, exist_ok=True)
            (root / "skills" / skill / "SKILL.md").write_text(f"# {skill} ({plugin})\n")
        root.mkdir(parents=True, exist_ok=True)
        roots[plugin] = root
        entries[f"{plugin}@market"] = [
            {"scope": "user", "installPath": str(root), "version": "1.0.0"}
        ]
    if sdlc and overrides is not None:
        (roots["sdlc-agents"] / "runtimes").mkdir(parents=True, exist_ok=True)
        (roots["sdlc-agents"] / "runtimes" / "codex.md").write_text(overrides)
    if sdlc and agents:
        (roots["sdlc-agents"] / "agents").mkdir(parents=True, exist_ok=True)
        for name, body in agents.items():
            (roots["sdlc-agents"] / "agents" / f"{name}.md").write_text(body)
    index.parent.mkdir(parents=True, exist_ok=True)
    index.write_text(json.dumps({"version": 2, "plugins": entries}))
    return roots


def codex_workspace(
    ws: WorkspaceConfig,
    prompts_dir: Path,
    nickname: str = "rinzler",
    *,
    role_body: str = "# Developer role\n",
    **agent_update: Any,
) -> WorkspaceConfig:
    """``ws`` with ``nickname`` on ``runtime: codex`` and its role file in ``prompts_dir``."""
    agents = [
        agent.model_copy(update={"runtime": "codex", **agent_update})
        if agent.nickname == nickname
        else agent
        for agent in ws.agents
    ]
    out = ws.model_copy(update={"agents": agents, "prompts_dir": prompts_dir})
    role = out.agents_by_nickname()[nickname].prompt_role
    prompts_dir.mkdir(parents=True, exist_ok=True)
    (prompts_dir / f"{role}.md").write_text(role_body)
    return out


def codex_tower_item(
    item_id: str, tool: str, status: str = "completed", **arguments: Any
) -> dict[str, Any]:
    return {
        "type": "mcp_tool_call",
        "id": item_id,
        "server": "plane-tower",
        "tool": tool,
        "arguments": arguments,
        "status": status,
    }


def codex_line(kind: str, item: dict[str, Any], **extra: Any) -> str:
    """One ``codex exec --json`` line: ``item.started`` / ``item.completed``."""
    return json.dumps({"type": f"item.{kind}", "item": {**item, **extra}})


def invocations(tmp: Path, name: str = "fake_claude") -> int:
    p = tmp / f"{name}.count"
    return int(p.read_text()) if p.exists() else 0


class Clock:
    def __init__(self, now: float = 1_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


ACTIVE: list[Harness] = []


async def cleanup_harnesses() -> None:
    """Kill leftover agent groups and cancel supervisors, so a failing test cannot hang the run."""
    import contextlib
    import os
    import signal

    while ACTIVE:
        h = ACTIVE.pop()
        for proc in list(h.runner._procs.values()):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, signal.SIGKILL)
        tasks = list(h.runner._tasks)
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


class Harness:
    """Everything wired on a temp dir, driven by ``tick()`` calls (no background loops)."""

    def __init__(
        self,
        tmp: Path,
        base_settings: Settings,
        ws: WorkspaceConfig,
        attempts: list[dict[str, Any]] | None = None,
        **overrides: Any,
    ) -> None:
        ACTIVE.append(self)
        self.tmp = tmp
        self.clock = Clock()
        claude = fake_agent_cli(tmp, attempts or [{"lines": good_run()}])
        base = {
            "claude_binary": claude,
            "log_dir": tmp / "logs",
            "state_dir": tmp / "state",
            "start_retries": 1,
            "start_retry_backoff_seconds": [0.0],
            "start_no_tower_timeout_seconds": 5.0,
            "reader_drain_seconds": 2.0,
            "session_timeout_seconds": 30,
            "queue_max_age_seconds": 100.0,
            "source_wait_seconds": 10.0,
        }
        self.settings = base_settings.model_copy(update=base | overrides)
        self.ws = ws
        self.plane = FakePlane()
        self.store = Store(self.settings.state_dir / "conductor.db")
        self.workspaces: dict[str, Any] = {ws.workspace_slug: (ws, self.plane)}

        async def no_sleep(_s: float) -> None:
            await asyncio.sleep(0)

        self.runner = Runner(self.settings, self.store, self.workspaces, sleep=no_sleep)
        self.roots = RootCache(self.workspaces)
        self.dispatcher = Dispatcher(
            self.settings, self.store, self.workspaces, self.runner, self.roots, clock=self.clock
        )
        self.watcher = Watcher(
            self.settings, self.store, self.workspaces, self.roots, clock=self.clock
        )
        self.runner.on_change = self.dispatcher.kick
        self.runner.pre_release = self.dispatcher.prepare_rerun
        self.runner.on_alert = self.watcher.kick

    # -- inputs ---------------------------------------------------------------

    def add_trigger(
        self,
        nickname: str = "rinzler",
        issue: str = ISSUE,
        *,
        comment_id: str | None = None,
        source: str | None = None,
        root: str | None = None,
        state: str = "new",
        kind: str = "webhook",
        member: str | None = None,
        actor: str = "",
        email: str | None = None,
        received_at: float | None = None,
    ) -> int:
        self._seq = getattr(self, "_seq", 0) + 1
        cid = comment_id or f"cm{self._seq}"
        root_id = root if root is not None else self.plane.parents.get(issue) or issue
        cur = self.store.execute(
            "INSERT INTO triggers(comment_id, member_uuid, nickname, workspace, plane_base_url,"
            " project_id, issue_id, root_id, source_run_id, kind, state, triggered_by_email,"
            " snapshot, received_at, enqueued_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                cid,
                member or f"m-{cid}",
                nickname if state != "received" or kind == "redeliver" else None,
                self.ws.workspace_slug,
                self.ws.plane_base_url,
                str(self.ws.project_id),
                issue,
                root_id if state != "received" else None,
                source,
                kind,
                state,
                email,
                json.dumps({"actor": actor}),
                received_at if received_at is not None else self.clock(),
                self.clock() if state != "received" else None,
            ),
        )
        return int(cur.lastrowid or 0)

    # -- driving -----------------------------------------------------------------

    async def settle(self, max_ticks: int = 400) -> None:
        for _ in range(max_ticks):
            await self.dispatcher.tick()
            if self.runner._tasks:
                await asyncio.sleep(0.03)
                continue
            await self.dispatcher.tick()
            if not self.runner._tasks:
                return
        raise AssertionError("harness did not settle")

    # -- views -----------------------------------------------------------------

    def runs(self, nickname: str | None = None) -> list[Any]:
        if nickname:
            return self.store.all(
                "SELECT * FROM runs WHERE nickname=? ORDER BY started_at", (nickname,)
            )
        return self.store.all("SELECT * FROM runs ORDER BY started_at")

    def alert_reasons(self) -> list[str]:
        return [
            r["reason"]
            for r in self.store.all("SELECT reason FROM alerts ORDER BY created_at, rowid")
        ]

    def trigger_states(self) -> list[str]:
        return [r["state"] for r in self.store.all("SELECT state FROM triggers ORDER BY id")]

    def slots(self) -> int:
        return int(self.store.one("SELECT count(*) AS n FROM slots")["n"])


def uid(value: str) -> UUID:
    return UUID(value)
