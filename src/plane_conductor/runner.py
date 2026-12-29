"""Subprocess runner — one supervised *slot* per ``(workspace, nickname, root)``.

QSALE-55 rework. The Dispatcher (``dispatcher.py``) decides *whether* a run starts and
inserts the ``slots`` + ``runs`` rows in one transaction; this module owns *how* it runs:

- ``claude --output-format stream-json --verbose`` is read line by line (``stream.py``):
  tower connection (FR-2), handoffs and messages to the initiator (FR-4/5), journaled to
  ``<state_dir>/streams/<run_id>.ndjson`` *before* parsing so it can be replayed;
- **watchdog / start failure (FR-2)**: no tower in ``init`` (or process exit / hang without any
  tower call) kills the group and retries up to ``start_retries`` with backoff, each attempt a
  new ``runs`` row; exhausted → one ``start_failed`` alert;
- **outcome (FR-5)** in one transaction (run exit, alert, triggers done, slot release or
  deferred rerun) once the *whole process group* is gone and the stdout reader hit EOF;
- process-group control: own session per agent, SIGTERM→SIGKILL on timeout.

All state is in the SQLite store; nothing here is memory-only except task handles.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import sqlite3
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any
from uuid import UUID

from plane_conductor import alerts
from plane_conductor.conductor_config import AgentDef, WorkspaceConfig
from plane_conductor.config import LAUNCHER_ENV_KEYS, RUN_ENV_KEYS, Settings
from plane_conductor.exceptions import PlaneAPIError, PluginIndexError
from plane_conductor.logging_config import get_logger
from plane_conductor.plane_client import PlaneClient
from plane_conductor.plugin_skills import (
    AGY_RUNTIME_FILE,
    BASE_SKILLS,
    CODEX_RUNTIME_FILE,
    SDLC_PLUGIN,
    SkillRef,
    installed_plugin_roots,
    parse_skills_extra,
    skill_index,
)
from plane_conductor.redaction import (
    diagnostic_text,
    error_detail,
    redact,
    register_secrets,
    register_workspace_secrets,
)
from plane_conductor.store import Store, record_run_usage
from plane_conductor.stream import (
    EV_AGENT_ERROR,
    EV_TOWER_BAD,
    EV_TOWER_CALL,
    EV_TOWER_UP,
    TOWER_SERVER,
    StreamRegistrar,
    UsageSummary,
    journal_line,
    record_incomplete_registration,
    replay_journal,
    replay_result,
)
from plane_conductor.usage_sync import format_duration, format_run_usage_html
from plane_conductor.worker_pool import WorkerNodeConfig, WorkerPool

log = get_logger(__name__)

STREAM_LIMIT = 32 * 1024 * 1024
GROUP_TERM_AFTER = 10.0
GROUP_KILL_AFTER = 15.0


def build_prompt(
    *,
    nickname: str,
    issue_uuid: UUID,
    plane_base_url: str,
    workspace_slug: str,
    project_id: str | UUID,
    triggered_by_email: str | None = None,
    implementer: str = "claude",
    runtime: str = "claude",
) -> str:
    """Compose the trigger prompt fed to the agent on stdin."""
    issue_url = f"{plane_base_url}/{workspace_slug}/projects/{project_id}/issues/{issue_uuid}/"
    lines = [
        f"Triggered as @{nickname}.",
        f"Issue UUID: {issue_uuid}",
    ]
    if triggered_by_email:
        lines.append(f"Triggered by: {triggered_by_email}")
    lines.append(f"Plane URL: {issue_url}")
    if implementer != "claude":
        lines.append(f"Implementer: {implementer}")
    if runtime != "claude":
        # claude-sdlc-agents runtimes/<runtime>.md keys its overrides on this line
        lines.append(f"Runtime: {runtime}")
    lines.append("")
    lines.append("Pick up the issue and proceed per your role's protocol.")
    return "\n".join(lines)


@dataclass(frozen=True)
class CodexPrompt:
    text: str
    #: skills the role needs that did not resolve to an installed ``SKILL.md``
    unresolved: list[str]


#: Stay well below Linux's per-argv MAX_ARG_STRLEN (128 KiB) when passing
#: ``agy --print <prompt>``. Larger roles reference the role and overlay files
#: by path so ``agy`` loads them via ``read_file`` instead of hitting E2BIG.
_AGY_MAX_INLINE_PROMPT_BYTES = 65_536


def _resolve_overlay_paths(
    role: str,
    prompts_dir: Path | None,
    plugins_index: Path,
    cwd: Path,
    *,
    runtime_file: Path,
) -> tuple[dict[str, Path | None], Path, Path]:
    """Return ``(roots, role_path, overrides_path)`` or raise when required inputs are absent."""
    roots = installed_plugin_roots(plugins_index, cwd)

    def required(plugin: str) -> Path:
        root = roots.get(plugin)
        if root is None:
            state = "ambiguous" if plugin in roots else "not installed"
            raise PluginIndexError(f"plugin {plugin!r} {state} in {plugins_index}")
        return root

    plugin, _, name = role.rpartition(":")
    if plugin:
        path = required(plugin) / "agents" / f"{name}.md"
    else:
        if prompts_dir is None:
            raise ValueError(f"prompts_dir is required for bare role {role!r}")
        path = prompts_dir / f"{name}.md"
    overrides_path = required(SDLC_PLUGIN) / runtime_file
    return roots, path, overrides_path


def _overlay_role_prompt(
    role: str,
    prompts_dir: Path | None,
    trigger: str,
    plugins_index: Path,
    cwd: Path,
    *,
    runtime_label: str,
    runtime_file: Path,
    preamble: str,
    max_inline_bytes: int | None = None,
) -> CodexPrompt:
    """Assemble trigger + preamble + role body + runtime overlay + ``Skills:`` paths."""
    roots, path, overrides_path = _resolve_overlay_paths(
        role, prompts_dir, plugins_index, cwd, runtime_file=runtime_file
    )
    raw = path.read_text(encoding="utf-8")
    body = raw
    if body.startswith("---\n"):
        _, delimiter, body = body[4:].partition("\n---\n")
        if not delimiter:
            raise ValueError(f"Unclosed role frontmatter in {path}")
    if not body.strip():
        raise ValueError(f"Empty role prompt in {path}")
    overrides = overrides_path.read_text(encoding="utf-8")
    if not overrides.strip():
        raise PluginIndexError(f"Empty {runtime_label} runtime overrides in {overrides_path}")
    index = skill_index(roots)
    wanted = [SkillRef(name, False) for name in BASE_SKILLS]
    wanted += [ref for ref in parse_skills_extra(raw) if ref.name not in BASE_SKILLS]
    skill_lines: list[str] = []
    unresolved: list[str] = []
    for ref in wanted:
        skill_md = index.get(ref.name)
        if skill_md is None:
            unresolved.append(ref.name)
            log.warning(
                "overlay_skill_unresolved",
                runtime=runtime_label,
                role=path.stem,
                skill=ref.name,
                optional=ref.optional,
            )
        else:
            skill_lines.append(f"{ref.name}: {skill_md}")
    skills_block = "Skills:\n" + "".join(f"{line}\n" for line in skill_lines)
    text = f"{trigger}\n\n{preamble}\n\n{body.strip()}\n\n{overrides.strip()}\n\n{skills_block}"
    if max_inline_bytes is not None and len(text.encode("utf-8")) > max_inline_bytes:
        text = (
            f"{trigger}\n\n"
            f"{preamble}\n\n"
            "Read both files below in full via `read_file` before Step 0 "
            "(continuing with `StartLine` / `ByteOffset` until EOF if truncated):\n"
            f"- Role prompt: {path}\n"
            f"- Runtime overrides: {overrides_path}\n\n"
            f"{skills_block}"
        )
    return CodexPrompt(text, unresolved)


def codex_role_prompt(
    role: str, prompts_dir: Path, trigger: str, plugins_index: Path, cwd: Path
) -> CodexPrompt:
    """Role prompt for ``codex exec``: preamble, role body, Codex overrides, skill paths.

    ``role`` is the agent's ``prompt_role``: a plain stem reads ``prompts_dir/<stem>.md``;
    ``<plugin>:<name>`` reads ``agents/<name>.md`` of that plugin's installed version, the
    file Claude Code's ``--agent <plugin>:<name>`` loads.

    Contract of the sdlc-agents plugin (``runtimes/codex.md``): the trigger carries
    ``Runtime: codex``; the plugin's ``runtimes/codex.md`` follows the role body; a
    ``Skills:`` block maps every skill the role needs to an absolute ``SKILL.md`` path.
    Raises when the role or the overrides cannot be read: the runner turns that into a
    start failure, never a run without the overrides. A skill that does not resolve is left
    out of the block (the agent then blocks itself on it) and reported in ``unresolved``.
    """
    return _overlay_role_prompt(
        role,
        prompts_dir,
        trigger,
        plugins_index,
        cwd,
        runtime_label="Codex",
        runtime_file=CODEX_RUNTIME_FILE,
        preamble=(
            "You are the primary implementer. Follow the role below. "
            "Create or reuse the task worktree per the repo protocol before editing. "
            "Use Codex tools for file and shell operations and the configured plane-tower MCP "
            "for Plane operations. Read referenced SKILL.md files directly when a Claude Skill "
            "call is requested. If a required tool or verification is unavailable, report the "
            "blocker in Plane. Do not invoke another coding CLI to implement the task."
        ),
    )


def agy_role_prompt(
    role: str, prompts_dir: Path | None, trigger: str, plugins_index: Path, cwd: Path
) -> CodexPrompt:
    """Role prompt for ``agy --print``: preamble, role body, Antigravity overrides, skill paths.

    Contract of the sdlc-agents plugin (``runtimes/agy.md``): the trigger carries
    ``Runtime: agy``; the plugin's ``runtimes/agy.md`` follows the role body; a
    ``Skills:`` block maps every skill the role needs to an absolute ``SKILL.md`` path.
    Oversized roles (>64 KiB assembled) fall back to path references so ``--print``
    never hits Linux's ``MAX_ARG_STRLEN`` limit.
    """
    return _overlay_role_prompt(
        role,
        prompts_dir,
        trigger,
        plugins_index,
        cwd,
        runtime_label="Antigravity",
        runtime_file=AGY_RUNTIME_FILE,
        max_inline_bytes=_AGY_MAX_INLINE_PROMPT_BYTES,
        preamble=(
            "Follow the role below under Antigravity (`agy`). "
            "Create or reuse the task worktree per the repo protocol before editing. "
            "Use Antigravity tools (`read_file`, `write_file`, `edit_file`, `run_command`, "
            "`invoke_subagent`) and the configured plane-tower MCP for Plane operations. "
            "Read referenced SKILL.md files in full via `read_file` when a Skill is named. "
            "If a required tool or verification is unavailable, report the blocker in Plane. "
            "Do not invoke another coding CLI to implement the task."
        ),
    )


def _has_agy_overlay_inputs(
    role: str, prompts_dir: Path | None, plugins_index: Path, cwd: Path
) -> bool:
    """Return True only when the Claude index supplies both the role file and ``runtimes/agy.md``."""
    if not plugins_index.is_file():
        return False
    try:
        _, role_path, overrides_path = _resolve_overlay_paths(
            role, prompts_dir, plugins_index, cwd, runtime_file=AGY_RUNTIME_FILE
        )
    except (PluginIndexError, ValueError, OSError):
        return False
    return role_path.is_file() and overrides_path.is_file()


GIT_PROBE_TIMEOUT = 10.0


#: SIGTERM → SIGKILL grace for a process group, as for agents (:func:`kill_process_group`).
TERM_GRACE_SECONDS = 5.0


async def kill_process_group(
    proc: asyncio.subprocess.Process, grace: float = TERM_GRACE_SECONDS
) -> int:
    """SIGTERM the process group led by ``proc``; SIGKILL after ``grace`` seconds."""
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(proc.pid, signal.SIGTERM)
    try:
        return await asyncio.wait_for(process_exit(proc), timeout=grace)
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(proc.pid, signal.SIGKILL)
        return await process_exit(proc)


async def wait_group_gone(
    pgid: int,
    *,
    term_after: float,
    kill_after: float,
    give_up_after: float | None = None,
    poll: float = 0.5,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> bool:
    """Block until no process of group ``pgid`` is left (descendants included).

    SIGTERM after ``term_after`` seconds, SIGKILL after ``kill_after``; an ERROR once a
    minute while it survives. ``give_up_after``: return ``False`` instead of waiting on.
    """
    t0 = time.monotonic()
    termed = killed = False
    last_err = 0.0
    while True:
        try:
            os.killpg(pgid, 0)
        except (ProcessLookupError, PermissionError):
            return True
        elapsed = time.monotonic() - t0
        if elapsed >= term_after and not termed:
            termed = True
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(pgid, signal.SIGTERM)
        if elapsed >= kill_after and not killed:
            killed = True
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(pgid, signal.SIGKILL)
        if give_up_after is not None and elapsed >= give_up_after:
            log.error("process_group_survives_kill", pgid=pgid)
            return False
        if elapsed >= kill_after + 1 and time.monotonic() - last_err >= 60:
            last_err = time.monotonic()
            log.error("process_group_survives_kill", pgid=pgid)
        await sleep(poll)


#: Helper teardowns still running after their caller was cancelled (strong references).
_TEARDOWNS: set[asyncio.Task[None]] = set()


async def _helper_teardown(pgid: int) -> None:
    """A helper command's group: TERM at once, KILL after the usual grace, stop waiting
    5 s later (an ERROR is logged)."""
    await wait_group_gone(
        pgid,
        term_after=0.0,
        kill_after=TERM_GRACE_SECONDS,
        give_up_after=TERM_GRACE_SECONDS + 5.0,
        poll=0.05,
    )


async def launch_run_process(
    argv: list[str],
    *,
    env: dict[str, str],
    owned: dict[int, asyncio.subprocess.Process],
    **kwargs: Any,
) -> asyncio.subprocess.Process:
    """Start a process on behalf of a run: its own session (so its whole group can be
    killed), ``CONDUCTOR_RUN_ID`` in its environment (so recovery finds it and its
    descendants after a conductor crash) and an entry in ``owned`` (the registry shutdown
    kills). Every process a run starts goes through here; the caller removes the entry
    once the group is torn down."""
    if not env.get("CONDUCTOR_RUN_ID"):
        raise ValueError("a run-owned process needs CONDUCTOR_RUN_ID in its environment")
    proc = await asyncio.create_subprocess_exec(*argv, env=env, start_new_session=True, **kwargs)
    owned[proc.pid] = proc
    return proc


async def run_bounded(
    argv: list[str],
    *,
    env: dict[str, str],
    timeout: float,
    owned: dict[int, asyncio.subprocess.Process] | None = None,
) -> tuple[int, bytes] | None:
    """Run a short helper command in its own process group: ``(exit code, stdout)``.

    ``None`` when it cannot start or does not finish within ``timeout``. On a timeout and on
    cancellation the whole group is killed (a helper's own children included), as for agents.
    """
    registry: dict[int, asyncio.subprocess.Process] = {} if owned is None else owned
    try:
        proc = await launch_run_process(
            argv,
            env=env,
            owned=registry,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
    except OSError:
        return None
    teardown: asyncio.Task[None] | None = None

    async def teardown_then_release() -> None:
        try:
            await _helper_teardown(proc.pid)
        finally:
            # ownership goes only once the group is gone (or given up on): shutdown can
            # still signal it until then
            registry.pop(proc.pid, None)

    async def finish() -> None:
        """Tear the group down. A cancel of the caller does not stop it: the teardown
        (SIGKILL escalation included) runs to its end as its own task."""
        nonlocal teardown
        if teardown is None:
            task = asyncio.create_task(teardown_then_release())
            # the loop holds tasks weakly: an abandoned teardown must not be collected
            _TEARDOWNS.add(task)
            task.add_done_callback(_TEARDOWNS.discard)
            teardown = task
        await asyncio.shield(teardown)

    try:
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except TimeoutError:
        await finish()
        return None
    except BaseException:  # cancellation included
        await finish()
        raise
    # a helper's leftover children (none expected) do not outlive it
    await finish()
    return int(proc.returncode or 0), stdout


async def codex_sandbox_args(
    cwd: Path,
    *,
    env: dict[str, str],
    git: str = "git",
    owned: dict[int, asyncio.subprocess.Process] | None = None,
    extra_roots: Sequence[Path] = (),
) -> list[str]:
    """``codex exec`` overrides that give the workspace-write sandbox what a coder needs.

    - Network on: dependency installs and the task stand's docker socket (the sandbox
      denies ``connect`` otherwise). Same reach as the Claude runtime on the host.
    - The repository's git common dir writable: workspace-write keeps ``.git`` read-only
      inside a writable root, so ``git worktree add`` and ``git commit`` would fail.
      Resolved with git itself, so a cwd that is a worktree points at the main ``.git``.
    - ``extra_roots`` (``CODEX_WRITABLE_ROOTS``): host paths the task tooling writes outside
      the checkout, after the git dir.
    """
    args = ["-c", "sandbox_workspace_write.network_access=true"]
    out = await _git_common_dir(cwd, git, env, owned)
    roots = ([out] if out else []) + [str(p) for p in extra_roots]
    if roots:
        args += ["-c", f"sandbox_workspace_write.writable_roots={toml_string_array(roots)}"]
    return args


def toml_string_array(values: list[str]) -> str:
    """A TOML array of basic strings (Codex parses ``-c`` values as TOML, spec 1.0 "Basic
    strings"): ``"`` and ``\\`` escaped, every control character (U+0000 to U+001F, U+007F) as
    ``\\uXXXX``, everything else literal UTF-8 (JSON's surrogate-pair escapes are not TOML)."""

    def one(value: str) -> str:
        out = []
        for ch in value:
            if ch in '"\\':
                out.append("\\" + ch)
            elif ord(ch) < 0x20 or ord(ch) == 0x7F:
                out.append(f"\\u{ord(ch):04X}")
            else:
                out.append(ch)
        return '"' + "".join(out) + '"'

    return "[" + ", ".join(one(v) for v in values) + "]"


async def _git_common_dir(
    cwd: Path,
    git: str,
    env: dict[str, str],
    owned: dict[int, asyncio.subprocess.Process] | None,
) -> str:
    """Absolute git common dir of ``cwd``; ``""`` when it is not a repository, git is missing
    or does not answer within :data:`GIT_PROBE_TIMEOUT` (a commit then fails visibly)."""
    done = await run_bounded(
        [git, "-C", str(cwd), "rev-parse", "--path-format=absolute", "--git-common-dir"],
        env=env,
        timeout=GIT_PROBE_TIMEOUT,
        owned=owned,
    )
    if done is None:
        log.warning("git_probe_failed", cwd=str(cwd))
        return ""
    code, stdout = done
    # only git's line terminator: a path may end in a space
    return stdout.decode("utf-8", "replace").removesuffix("\n") if code == 0 else ""


async def frame_lines(stream: asyncio.StreamReader) -> AsyncIterator[bytes | None]:
    """Lines of an agent pipe (stdout or stderr), each at most the stream limit, until EOF.

    A line over the limit is consumed and dropped; it yields ``None`` once in its place.
    A final line without a newline is yielded as is.
    """
    discarding = False
    while True:
        eof = False
        try:
            line = await stream.readuntil(b"\n")
        except asyncio.IncompleteReadError as exc:
            line, eof = exc.partial, True
        except asyncio.LimitOverrunError as exc:
            with contextlib.suppress(Exception):
                await stream.readexactly(exc.consumed)
            if not discarding:
                yield None
            discarding = True
            continue
        if discarding:
            # the tail of the oversized line: drop it
            discarding = False
            if eof:
                return
            continue
        if line:
            yield line
        if eof:
            return


EXIT_POLL_SECONDS = 0.05


async def process_exit(proc: asyncio.subprocess.Process) -> int:
    """Exit code of ``proc`` itself, independent of its pipes.

    ``Process.wait()`` (Python 3.11) also waits until every pipe is closed, which any
    descendant that inherited stdout or stderr can delay; the group rules handle those.
    """
    while proc.returncode is None:
        await asyncio.sleep(EXIT_POLL_SECONDS)
    return proc.returncode


def spawn_env(
    slug: str, run_id: str | None = None, extra: Mapping[str, str] | None = None
) -> dict[str, str]:
    """Environment of a spawned agent: ``WORKSPACE_SLUG`` plus workbench isolation.

    ``WORKBENCH_DRIVER=runner`` and no ``TMUX`` make ``workbench-hook`` a no-op for the
    claude processes this runner starts, even when the conductor itself was started inside
    tmux. ``CONDUCTOR_RUN_ID`` marks every descendant of the run: after a conductor crash the
    next start finds survivors through ``/proc/<pid>/environ`` (SPEC §4.5). ``extra``
    (``CODEX_ENV`` for a Codex run) goes in before them, so it never replaces a marker.
    """
    env = {k: v for k, v in os.environ.items() if k.upper() not in LAUNCHER_ENV_KEYS}
    env.update(extra or {})
    for key in RUN_ENV_KEYS:
        env.pop(key, None)
    env["WORKSPACE_SLUG"] = slug
    env["WORKBENCH_DRIVER"] = "runner"
    if run_id:
        env["CONDUCTOR_RUN_ID"] = run_id
    return env


def log_path_for(log_dir: Path, workspace_slug: str, nickname: str, issue_uuid: UUID | str) -> Path:
    log_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    return log_dir / f"{ts}-{workspace_slug}-{nickname}-{str(issue_uuid)[:8]}.log"


def journal_path(state_dir: Path, run_id: str) -> Path:
    return state_dir / "streams" / f"{run_id}.ndjson"


class RunFileWriter:
    """Best-effort writes to one of a run's files (run log, journal).

    A failing write never stops the reader that called it (the pipe must keep draining);
    the first failure per stream is logged, later ones are silent.
    """

    def __init__(self, fp: IO[bytes], run_id: str) -> None:
        self._fp = fp
        self._run_id = run_id
        self._failed: set[str] = set()
        #: a failed write may have left a partial record: the next one starts a new line, so
        #: the fragment stays its own (unparseable) line and the next record replays intact
        self._boundary_lost = False

    def write(self, data: bytes | str, *, stream: str) -> bool:
        """``True`` when every byte was written; ``False`` after a failure (reported once per
        stream). Text is UTF-8 with undecodable code points kept as escapes (an agent can
        emit a lone surrogate in valid JSON); a short write is continued until done."""
        try:
            raw = data.encode("utf-8", "backslashreplace") if isinstance(data, str) else data
            if self._boundary_lost:
                raw = b"\n" + raw
            view = memoryview(raw)
            while view:
                n = self._fp.write(view)
                if not n:
                    raise OSError("short write: no progress")
                view = view[n:]
        except Exception as exc:  # never stops the reader that called it
            self._boundary_lost = True
            if stream not in self._failed:
                self._failed.add(stream)
                log.error(
                    "run_log_write_failed",
                    run_id=self._run_id,
                    stream=stream,
                    error=type(exc).__name__,
                )
            return False
        self._boundary_lost = False
        return True


class _ShutdownBeforeSpawn(Exception):
    """Shutdown began after the attempt was claimed but before its process started."""


@dataclass
class AttemptResult:
    """What one process attempt did."""

    start_failure: str | None = None
    exit_code: int = -1
    timed_out: bool = False
    tower_seen: bool = False
    registration_dirty: bool = False
    log_name: str = ""
    #: the agent CLI's own failure report (Codex ``turn.failed`` / ``error``, agy ``result/ERROR``)
    agent_error: str | None = None
    #: a stream line was never parsed (oversized, or stdout not drained to EOF)
    stream_dropped: bool = False
    #: one line both missed the journal and failed its live registration: lost for good
    event_lost: bool = False
    #: the outcome's alert reason (set by the outcome; ``None`` = nothing to report)
    alert_reason: str | None = None
    #: token usage captured from the agent's stream
    usage: UsageSummary = field(default_factory=UsageSummary)
    #: runtime / model / duration of this attempt
    runtime: str = "claude"
    model: str = ""
    duration_s: float = 0.0


class Runner:
    """Supervises agents of slots the Dispatcher created. Capacity lives in ``slots``."""

    def __init__(
        self,
        settings: Settings,
        store: Store,
        workspaces: dict[str, tuple[WorkspaceConfig, PlaneClient]],
        *,
        on_change: Callable[[], None] | None = None,
        on_alert: Callable[[], None] | None = None,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        worker_pool: WorkerPool | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self.workspaces = workspaces
        self.worker_pool = worker_pool
        self.on_change: Callable[[], None] = on_change or (lambda: None)
        self.on_alert: Callable[[], None] = on_alert or (lambda: None)
        #: Awaited with the finishing run before its slot is released, so deferred reruns are
        #: re-validated like any other start (set by the Dispatcher).
        self.pre_release: Callable[[sqlite3.Row], Awaitable[None]] | None = None
        self._sleep = sleep or asyncio.sleep
        self._tasks: set[asyncio.Task[None]] = set()
        # pgid (== pid, own session) → Process, for shutdown.
        self._procs: dict[int, asyncio.subprocess.Process] = {}
        # remote worker runs: run_id → WorkerNodeConfig, for shutdown kill.
        self._remote_runs: dict[str, WorkerNodeConfig] = {}
        # pgid → monotonic time of the group's first SIGTERM: one SIGKILL deadline for the
        # whole group, however the agent and the watchdog finish (_kill_group, _wait_group_gone)
        self._term_at: dict[int, float] = {}
        self._configs = {slug: ws for slug, (ws, _p) in workspaces.items()}
        # agent CLI errors can echo a key: they reach run logs and Plane alerts redacted
        register_workspace_secrets(self._configs.values())
        self.stopping = False

    # -- public --------------------------------------------------------------

    @property
    def active_count(self) -> int:
        return self.store.scalar("SELECT count(*) FROM slots")

    def launch(self, run_id: str) -> None:
        """Supervise the slot whose first run is ``run_id`` (already committed)."""
        task = asyncio.create_task(self._supervise_slot(run_id), name=f"slot-{run_id[:8]}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # -- slot supervision ------------------------------------------------------

    async def _supervise_slot(self, run_id: str) -> None:
        current: str | None = run_id
        try:
            while current is not None:
                current = await self._run_group(current)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("slot_supervisor_crashed", run_id=run_id)
            self._emergency_release(current or run_id)
        finally:
            self.on_change()

    def _run_row(self, run_id: str) -> sqlite3.Row:
        row = self.store.one("SELECT * FROM runs WHERE run_id=?", (run_id,))
        assert row is not None, run_id
        return row

    async def _run_group(self, run_id: str) -> str | None:
        """Run attempts until one gets tower (or retries run out); then the outcome.

        Returns the run id of a deferred rerun that took over the slot, or ``None``.
        """
        run = self._run_row(run_id)
        started = time.monotonic()
        announce = self._start_announce(run)
        while True:
            res = await self._attempt(run)
            # A write of this attempt may already be done (a handoff without a result, or a
            # journal that never registered cleanly): a new attempt could repeat it. The
            # outcome reports the attempt as in doubt instead of retrying.
            doubt = self._retry_doubt(run, res) if res.start_failure else None
            if doubt:
                res.start_failure = f"{res.start_failure} (retry skipped: {doubt})"
            if (
                res.start_failure
                and not doubt
                and int(run["attempt"]) < self.settings.start_retries
                and not self.stopping
            ):
                self._finish_failed_attempt(run, res)
                backoffs = self.settings.start_retry_backoff_seconds or [0.0]
                delay = backoffs[min(int(run["attempt"]), len(backoffs) - 1)]
                log.warning(
                    "start_retry",
                    workspace=run["workspace"],
                    nickname=run["nickname"],
                    issue=run["issue_id"],
                    attempt=int(run["attempt"]) + 1,
                    cause=res.start_failure,
                    backoff_s=delay,
                )
                await self._sleep(delay)
                if self.stopping:
                    # shutdown began during the backoff: do not start a process that the
                    # shutdown snapshot has not seen
                    res.start_failure = f"{res.start_failure} (retry skipped: shutting down)"
                    break
                run = self._new_attempt(run)
                continue
            break
        if self.pre_release is not None:
            try:
                await self.pre_release(run)
            except (
                Exception
            ):  # a validation bug must not leak the slot; the rerun then goes unchecked
                log.exception("pre_release_failed", run_id=run["run_id"])
        next_run = self._complete(run, res)
        duration = time.monotonic() - started
        log.info(
            "agent_exited",
            workspace=run["workspace"],
            nickname=run["nickname"],
            issue=run["issue_id"],
            exit_code=res.exit_code,
            timed_out=res.timed_out,
            start_failure=res.start_failure,
            duration_s=round(duration, 1),
        )
        await self._finish_announce(run, announce, res, duration)
        return next_run

    def _retry_doubt(self, run: sqlite3.Row, res: AttemptResult) -> str | None:
        """Why the attempt's writes are not known to be absent, or ``None`` when they are."""
        run_id = str(run["run_id"])
        n = self.store.in_doubt(run_id)
        if n:
            return f"{n} tool call(s) in doubt"
        # decided after the stream drained: a result that arrived after the watchdog fired
        # is registered here, and a posted handoff would be posted again by a new attempt
        posted = self.store.posted_handoffs(run_id)
        if posted:
            return f"{posted} handoff(s) already posted"
        if res.registration_dirty:
            return "stream registration incomplete"
        return None

    def _new_attempt(self, prev: sqlite3.Row) -> sqlite3.Row:
        new_id = uuid.uuid4().hex
        with self.store.tx() as c:
            c.execute(
                "INSERT INTO runs(run_id, group_id, attempt, workspace, plane_base_url, project_id,"
                " nickname, root_id, issue_id, triggered_by_email, state, started_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?, 'starting', ?)",
                (
                    new_id,
                    prev["group_id"],
                    int(prev["attempt"]) + 1,
                    prev["workspace"],
                    prev["plane_base_url"],
                    prev["project_id"],
                    prev["nickname"],
                    prev["root_id"],
                    prev["issue_id"],
                    prev["triggered_by_email"],
                    time.time(),
                ),
            )
            c.execute(
                "UPDATE slots SET run_id=? WHERE workspace=? AND nickname=? AND root_id=?",
                (new_id, prev["workspace"], prev["nickname"], prev["root_id"]),
            )
        return self._run_row(new_id)

    # -- one process attempt ---------------------------------------------------

    async def _attempt(self, run: sqlite3.Row) -> AttemptResult:
        res = AttemptResult()
        attempt_started = time.monotonic()
        run_id = str(run["run_id"])
        ws = self._configs.get(str(run["workspace"]))
        if ws is None:
            res.start_failure = f"spawn_error: workspace {run['workspace']!r} not configured"
            return res
        agent_cfg = ws.agents_by_nickname().get(str(run["nickname"]))
        runtime = agent_cfg.runtime if agent_cfg is not None else "claude"
        fallback_model = agent_cfg.model or "" if agent_cfg is not None else ""
        res.runtime = runtime
        res.model = fallback_model
        if ws.execution.backend == "worker":
            return await self._attempt_worker(run, ws, agent_cfg, res, attempt_started)
        log_fp: IO[bytes] | None = None
        journal_fp: IO[bytes] | None = None
        proc: asyncio.subprocess.Process | None = None
        stdin_bytes: bytes = b""
        try:
            log_path = log_path_for(
                self.settings.log_dir, str(run["workspace"]), str(run["nickname"]), run["issue_id"]
            )
            res.log_name = log_path.name
            jpath = journal_path(self.settings.state_dir, run_id)
            jpath.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            log_fp = log_path.open("ab", buffering=0)
            journal_fp = jpath.open("ab", buffering=0)
            prompt = build_prompt(
                nickname=str(run["nickname"]),
                issue_uuid=UUID(str(run["issue_id"])),
                plane_base_url=str(run["plane_base_url"]),
                workspace_slug=str(run["workspace"]),
                project_id=str(run["project_id"]),
                triggered_by_email=run["triggered_by_email"],
                implementer=agent_cfg.implementer if agent_cfg else "claude",
                runtime=runtime,
            )
            trigger_prompt = prompt
            prompt_notes = ""
            agent_name = agent_cfg.prompt_role if agent_cfg else str(run["nickname"])
            cwd = ws.agent_working_dir or Path.cwd()
            env = spawn_env(str(run["workspace"]), run_id)
            if runtime == "codex":
                assert ws.prompts_dir is not None
                codex = codex_role_prompt(
                    agent_name,
                    ws.prompts_dir,
                    prompt,
                    self.settings.claude_installed_plugins,
                    cwd,
                )
                prompt = codex.text
                if codex.unresolved:
                    prompt_notes = f"# skills unresolved: {', '.join(codex.unresolved)}\n"
                if self.stopping:
                    # the git probe is a process too: never start one after shutdown's snapshot
                    raise _ShutdownBeforeSpawn
                argv = [
                    self.settings.codex_binary,
                    "exec",
                    "--sandbox",
                    "workspace-write",
                    *(
                        await codex_sandbox_args(
                            cwd,
                            # the probe finds the checkout's own git dir: no CODEX_ENV
                            # (a GIT_DIR there would point it at another repository)
                            env=env,
                            git=self.settings.git_binary,
                            owned=self._procs,
                            extra_roots=self.settings.codex_writable_roots,
                        )
                    ),
                    # `codex exec` cannot ask: an unapproved MCP call is cancelled. Only the
                    # agent run approves the tower, not every Codex session on the host
                    "-c",
                    f'mcp_servers.{TOWER_SERVER}.default_tools_approval_mode="approve"',
                    "--json",
                ]
                if agent_cfg is not None and agent_cfg.model is not None:
                    argv.extend(["--model", agent_cfg.model])
                if ws.agent_working_dir is not None:
                    # a workspace folder may hold several repositories without being one;
                    # the conductor's own cwd keeps Codex's trusted-repository check
                    argv.append("--skip-git-repo-check")
                argv.append("-")
                # Settings rejects run markers and launcher keys in CODEX_ENV
                env = {**env, **self.settings.codex_env}
                stdin_bytes = prompt.encode("utf-8")
            elif runtime == "agy":
                # Antigravity CLI takes the prompt as the value of `--print` rather than stdin.
                # Only inject role body + runtimes/agy.md + Skills: when the Claude index
                # actually provides both the role file and runtimes/agy.md; otherwise preserve
                # native `agy --agent <bare-name>` loading.
                if _has_agy_overlay_inputs(
                    agent_name, ws.prompts_dir, self.settings.claude_installed_plugins, cwd
                ):
                    agy = agy_role_prompt(
                        agent_name,
                        ws.prompts_dir,
                        prompt,
                        self.settings.claude_installed_plugins,
                        cwd,
                    )
                    prompt = agy.text
                    if agy.unresolved:
                        prompt_notes = f"# skills unresolved: {', '.join(agy.unresolved)}\n"
                    argv = [
                        self.settings.agy_binary,
                        "--dangerously-skip-permissions",
                        "--output-format",
                        "stream-json",
                    ]
                else:
                    bare_agent = agent_name.rpartition(":")[2]
                    argv = [
                        self.settings.agy_binary,
                        "--agent",
                        bare_agent,
                        "--dangerously-skip-permissions",
                        "--output-format",
                        "stream-json",
                    ]
                if agent_cfg is not None and agent_cfg.model is not None:
                    argv.extend(["--model", agent_cfg.model])
                argv.extend(["--print", prompt])
                stdin_bytes = b""
            else:
                argv = [
                    self.settings.claude_binary,
                    "--agent",
                    agent_name,
                    # Nobody can answer a permission prompt in --print mode.
                    "--permission-mode",
                    "auto",
                    "--print",
                    "--output-format",
                    "stream-json",
                    "--verbose",
                ]
                if agent_cfg is not None and agent_cfg.model is not None:
                    argv.extend(["--model", agent_cfg.model])
                stdin_bytes = prompt.encode("utf-8")
            run_log = RunFileWriter(log_fp, run_id)
            run_log.write(
                f"# {datetime.now(UTC).isoformat()} spawn run={run_id} attempt={run['attempt']}"
                f" workspace={run['workspace']} argv={argv!r} cwd={cwd}\n",
                stream="startup",
            )
            run_log.write(
                f"# prompt:\n{trigger_prompt}\n{prompt_notes}# --- stderr / stream events ---\n",
                stream="startup",
            )
            if self.stopping:
                # shutdown began while the attempt was prepared (awaits above): its process
                # snapshot cannot see a child started now
                raise _ShutdownBeforeSpawn
            proc = await launch_run_process(
                argv,
                env=env,
                owned=self._procs,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                # piped, not the log file: agent stderr can carry a key (redacted per line)
                stderr=asyncio.subprocess.PIPE,
                cwd=str(cwd),
                limit=STREAM_LIMIT,
            )
        except Exception as exc:  # any failure between the claim commit and a running process
            for fp in (log_fp, journal_fp):
                if fp is not None:
                    with contextlib.suppress(Exception):
                        fp.close()
            if isinstance(exc, _ShutdownBeforeSpawn):
                res.start_failure = "not started: shutting down"
                log.warning("spawn_skipped_shutdown", run_id=run_id, nickname=run["nickname"])
                return res
            res.start_failure = f"spawn_error: {error_detail(exc)}"
            log.error(
                "spawn_failed",
                run_id=run_id,
                nickname=run["nickname"],
                error=res.start_failure.removeprefix("spawn_error: "),
            )
            return res

        assert log_fp is not None and journal_fp is not None
        with contextlib.suppress(sqlite3.Error):
            self.store.execute(
                "UPDATE runs SET state='running', pid=?, pgid=? WHERE run_id=?",
                (proc.pid, proc.pid, run_id),
            )
        log.info(
            "agent_spawned",
            run_id=run_id,
            workspace=run["workspace"],
            nickname=run["nickname"],
            issue=run["issue_id"],
            attempt=run["attempt"],
            pid=proc.pid,
            log_path=str(log_path),
        )
        reg = StreamRegistrar(self.store, run_id, self._configs, default_model=fallback_model)
        tower_up = asyncio.Event()
        tower_bad: list[str] = []
        bad_ev = asyncio.Event()

        def on_event(kind: str, detail: str) -> None:
            if kind in (EV_TOWER_UP, EV_TOWER_CALL):
                tower_up.set()
            elif kind == EV_TOWER_BAD and not tower_bad:
                tower_bad.append(f"tower {detail}")
                bad_ev.set()

        journal = RunFileWriter(journal_fp, run_id)
        reader = asyncio.create_task(self._read(proc, reg, journal, run_log, on_event, res))
        stderr = asyncio.create_task(self._copy_stderr(proc, run_log))
        watchdog = asyncio.create_task(self._watchdog(proc, tower_up, bad_ev, tower_bad, res))
        # After the watchdog: a child that never reads stdin (or a prompt larger than the pipe)
        # must not block the startup limit.
        writer = asyncio.create_task(self._write_stdin(proc, stdin_bytes))
        try:
            try:
                res.exit_code = await asyncio.wait_for(
                    process_exit(proc), timeout=self.settings.session_timeout_seconds
                )
            except TimeoutError:
                res.timed_out = True
                res.exit_code = await self._kill_group(proc)
            for t in (watchdog, writer):
                t.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await t
            await self._wait_group_gone(proc.pid)
            if not await self._reader_barrier(reader):
                res.stream_dropped = True  # unread stdout may hold a write event
                self._record_stream_gap(run_id)
            if reg.unparsed:
                res.stream_dropped = True  # a line that was not JSON may hold one too
            await self._reader_barrier(stderr)
            await self._clean_registration(reg, run_id)
        finally:
            if proc.returncode is None:
                # cancelled (shutdown) or crashed mid-run: never leave the group behind
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.killpg(proc.pid, signal.SIGKILL)
            for t in (reader, stderr, watchdog, writer):
                if not t.done():
                    t.cancel()
            for fp in (log_fp, journal_fp):
                with contextlib.suppress(Exception):
                    fp.close()
            transport = getattr(proc, "_transport", None)
            if transport is not None:
                with contextlib.suppress(Exception):
                    transport.close()
            self._procs.pop(proc.pid, None)
            self._term_at.pop(proc.pid, None)
        res.tower_seen = reg.tower_seen
        res.usage = reg.usage
        res.model = reg.usage.model or fallback_model
        res.duration_s = max(0.0, time.monotonic() - attempt_started)
        # Unresolved: replay still dirty; a line never parsed; or a line the live registration
        # failed on that the journal cannot reproduce either (replay looked clean without it).
        res.registration_dirty = reg.dirty or res.stream_dropped or res.event_lost
        res.agent_error = reg.codex_error
        if res.start_failure is None and not reg.tower_seen:
            # a fast exit can beat the watchdog to a reported tower failure: keep its cause
            res.start_failure = (
                tower_bad[0]
                if tower_bad
                else f"exit_without_tower: exit code {res.exit_code}, no tower tool call"
            )
        if res.start_failure and reg.codex_error:
            # the CLI's own reason (model, auth, quota) beats "no tower tool call"
            res.start_failure = f"{res.start_failure} ({reg.codex_error})"
        return res

    async def _attempt_worker(
        self,
        run: sqlite3.Row,
        ws: WorkspaceConfig,
        agent_cfg: AgentDef | None,
        res: AttemptResult,
        attempt_started: float,
    ) -> AttemptResult:
        """Dispatch one attempt to the least-loaded ``plane-worker`` container host."""
        run_id = str(run["run_id"])
        exec_cfg = ws.execution
        pool = self.worker_pool
        if pool is None or not pool:
            res.start_failure = "spawn_error: no workers configured (set WORKERS_FILE)"
            return res
        if self.stopping:
            res.start_failure = "not started: shutting down"
            return res

        required_tags = (
            agent_cfg.worker_tags
            if agent_cfg is not None and agent_cfg.worker_tags is not None
            else exec_cfg.worker_tags
        )
        snap = await pool.select_worker(
            required_tags=required_tags,
            min_free_ram_mb=exec_cfg.min_free_ram_mb,
            min_free_disk_gb=exec_cfg.min_free_disk_gb,
        )
        if snap is None:
            res.start_failure = "spawn_error: no healthy worker available with free capacity"
            log.warning(
                "worker_none_available",
                run_id=run_id,
                workspace=ws.workspace_slug,
                tags=required_tags,
            )
            return res

        node = snap.node
        pool.reserve(node.name)
        log_fp: IO[bytes] | None = None
        journal_fp: IO[bytes] | None = None
        try:
            log_path = log_path_for(
                self.settings.log_dir, str(run["workspace"]), str(run["nickname"]), run["issue_id"]
            )
            res.log_name = log_path.name
            jpath = journal_path(self.settings.state_dir, run_id)
            jpath.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            log_fp = log_path.open("ab", buffering=0)
            journal_fp = jpath.open("ab", buffering=0)

            agent_name = agent_cfg.prompt_role if agent_cfg else str(run["nickname"])
            bare_role = agent_name.rsplit(":", 1)[-1].lower()
            prompt = build_prompt(
                nickname=str(run["nickname"]),
                issue_uuid=UUID(str(run["issue_id"])),
                plane_base_url=str(run["plane_base_url"]),
                workspace_slug=str(run["workspace"]),
                project_id=str(run["project_id"]),
                triggered_by_email=run["triggered_by_email"],
                implementer=agent_cfg.implementer if agent_cfg else "claude",
                runtime=res.runtime,
            )
            image = agent_cfg.image if agent_cfg is not None and agent_cfg.image else exec_cfg.image
            if agent_cfg is not None and agent_cfg.setup_cmd is not None:
                setup_cmd = agent_cfg.setup_cmd
            elif exec_cfg.setup_cmd and (
                not exec_cfg.setup_roles or bare_role in exec_cfg.setup_roles
            ):
                setup_cmd = exec_cfg.setup_cmd
            else:
                setup_cmd = ""

            git_token: str | None = None
            if exec_cfg.git_token_file is not None:
                git_token = exec_cfg.git_token_file.read_text(encoding="utf-8").strip()
                if git_token:
                    register_secrets([git_token])
            tower_token: str | None = None
            if exec_cfg.tower_token_file is not None:
                tower_token = exec_cfg.tower_token_file.read_text(encoding="utf-8").strip()
                if tower_token:
                    register_secrets([tower_token])

            payload: dict[str, Any] = {
                "run_id": run_id,
                "workspace": ws.workspace_slug,
                "runtime": res.runtime,
                "role": agent_name,
                "model": res.model or None,
                "prompt": prompt,
                "image": image,
                "repo_url": exec_cfg.repo_url,
                "git_ref": exec_cfg.git_ref,
                "git_token": git_token,
                "setup_cmd": setup_cmd,
                "tower_url": exec_cfg.tower_url,
                "tower_token": tower_token,
                "cpus": exec_cfg.cpus,
                "memory_mb": exec_cfg.memory_mb,
                "pids_limit": exec_cfg.pids_limit,
            }
            run_log = RunFileWriter(log_fp, run_id)
            run_log.write(
                f"# {datetime.now(UTC).isoformat()} spawn run={run_id} attempt={run['attempt']}"
                f" workspace={run['workspace']} worker={node.name} image={image}\n",
                stream="startup",
            )
            run_log.write(f"# prompt:\n{prompt}\n# --- worker stream ---\n", stream="startup")

            if self.stopping:
                raise _ShutdownBeforeSpawn

            with contextlib.suppress(sqlite3.Error):
                self.store.execute("UPDATE runs SET state='running' WHERE run_id=?", (run_id,))
            self._remote_runs[run_id] = node
            log.info(
                "agent_spawned",
                run_id=run_id,
                workspace=run["workspace"],
                nickname=run["nickname"],
                issue=run["issue_id"],
                attempt=run["attempt"],
                worker=node.name,
                image=image,
                log_path=str(log_path),
            )

            reg = StreamRegistrar(self.store, run_id, self._configs, default_model=res.model)
            journal = RunFileWriter(journal_fp, run_id)
            tower_up = asyncio.Event()
            tower_bad: list[str] = []
            bad_ev = asyncio.Event()

            def on_event(kind: str, detail: str) -> None:
                if kind in (EV_TOWER_UP, EV_TOWER_CALL):
                    tower_up.set()
                elif kind == EV_TOWER_BAD and not tower_bad:
                    tower_bad.append(f"tower {detail}")
                    bad_ev.set()

            async def worker_watchdog() -> None:
                up = asyncio.create_task(tower_up.wait())
                bad = asyncio.create_task(bad_ev.wait())
                try:
                    await asyncio.wait(
                        {up, bad},
                        timeout=self.settings.start_no_tower_timeout_seconds,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if tower_up.is_set():
                        return
                    res.start_failure = (
                        tower_bad[0]
                        if tower_bad
                        else f"start_hang: no tower in {self.settings.start_no_tower_timeout_seconds:g}s"
                    )
                    log.warning(
                        "start_failure_detected",
                        run_id=run_id,
                        worker=node.name,
                        cause=res.start_failure,
                    )
                    await pool.stop_run(node, run_id)
                finally:
                    for t in (up, bad):
                        t.cancel()

            async def drain_stream() -> None:
                loss_recorded = False
                async for frame in pool.stream_run(node, payload):
                    ch = frame.get("ch")
                    if ch == "stdout":
                        line_bytes = (str(frame.get("line", "")) + "\n").encode("utf-8", "replace")
                        try:
                            journaled = journal_line(line_bytes, reg.tower_call_ids)
                        except Exception as exc:
                            log.error("journal_line_failed", run_id=run_id, error=error_detail(exc))
                            journaled = b""
                        line_unjournaled = not journaled or not journal.write(
                            journaled, stream="journal"
                        )
                        unparsed_before = reg.unparsed
                        events = reg.feed(line_bytes)
                        if reg.unparsed and not unparsed_before:
                            self._record_stream_gap(run_id)
                        if line_unjournaled and reg.line_failed:
                            res.event_lost = True
                            if not loss_recorded:
                                loss_recorded = True
                                self._record_stream_gap(run_id)
                        if reg.last_type:
                            run_log.write(
                                f"# event {diagnostic_text(reg.last_type, 120)}\n",
                                stream="stdout",
                            )
                        if reg.last_type.startswith("result") and reg.result is not None:
                            text = redact(str(reg.result.get("result", "")))
                            run_log.write(f"# result: {text}\n", stream="stdout")
                        for kind, detail in events:
                            if kind == EV_AGENT_ERROR:
                                run_log.write(f"# {detail}\n", stream="stdout")
                            on_event(kind, detail)
                    elif ch == "stderr":
                        text = redact(str(frame.get("line", "")))
                        run_log.write(f"{text}\n", stream="stderr")
                    elif ch == "error":
                        msg = diagnostic_text(str(frame.get("message") or frame.get("line") or ""))
                        run_log.write(f"# worker error: {msg}\n", stream="stderr")
                        if msg and reg.codex_error is None:
                            reg.codex_error = f"worker error: {msg}"
                    elif ch == "exit":
                        res.exit_code = int(frame.get("exit_code", -1))

            wd = asyncio.create_task(worker_watchdog())
            try:
                await asyncio.wait_for(
                    drain_stream(), timeout=self.settings.session_timeout_seconds
                )
            except TimeoutError:
                res.timed_out = True
                await pool.stop_run(node, run_id)
            except Exception as exc:
                if res.start_failure is None:
                    res.start_failure = f"worker_error: {error_detail(exc)}"
                log.error(
                    "worker_stream_failed",
                    run_id=run_id,
                    worker=node.name,
                    error=error_detail(exc),
                )
            finally:
                wd.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await wd
                await self._clean_registration(reg, run_id)

            res.tower_seen = reg.tower_seen
            res.usage = reg.usage
            res.model = reg.usage.model or res.model
            res.duration_s = max(0.0, time.monotonic() - attempt_started)
            res.registration_dirty = reg.dirty or res.stream_dropped or res.event_lost
            res.agent_error = reg.codex_error
            if res.start_failure is None and not reg.tower_seen:
                res.start_failure = (
                    tower_bad[0]
                    if tower_bad
                    else f"exit_without_tower: exit code {res.exit_code}, no tower tool call"
                )
            if res.start_failure and reg.codex_error:
                res.start_failure = f"{res.start_failure} ({reg.codex_error})"
            return res
        except Exception as exc:
            if isinstance(exc, _ShutdownBeforeSpawn):
                res.start_failure = "not started: shutting down"
                return res
            res.start_failure = f"spawn_error: {error_detail(exc)}"
            log.error("worker_spawn_failed", run_id=run_id, error=error_detail(exc))
            return res
        finally:
            self._remote_runs.pop(run_id, None)
            pool.release(node.name)
            for fp in (log_fp, journal_fp):
                if fp is not None:
                    with contextlib.suppress(Exception):
                        fp.close()

    @staticmethod
    async def _copy_stderr(proc: asyncio.subprocess.Process, run_log: RunFileWriter) -> None:
        """Copy the agent's stderr to the run log line by line, redacted, until EOF.

        Log writes are best effort (:class:`RunFileWriter`): the pipe is drained whatever
        happens to the log, so the agent never blocks on a full stderr.
        """
        stream = proc.stderr
        assert stream is not None
        async for line in frame_lines(stream):
            if line is None:
                text = "# stderr line over the stream limit dropped\n"
            else:
                text = redact(line.decode("utf-8", "replace"))
                text = text if text.endswith("\n") else text + "\n"
            run_log.write(text, stream="stderr")

    @staticmethod
    async def _write_stdin(proc: asyncio.subprocess.Process, data: bytes) -> None:
        """Feed the prompt and close stdin; a child that exits early is not an error."""
        stdin = proc.stdin
        if stdin is None:
            return
        try:
            stdin.write(data)
            await stdin.drain()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:  # never raised into the attempt: the run outcome decides
            log.error("stdin_write_failed", pid=proc.pid, error=error_detail(exc))
        finally:
            with contextlib.suppress(Exception):
                stdin.close()

    async def _watchdog(
        self,
        proc: asyncio.subprocess.Process,
        tower_up: asyncio.Event,
        bad_ev: asyncio.Event,
        tower_bad: list[str],
        res: AttemptResult,
    ) -> None:
        """Kill the group when tower is not connected (init) or never called within the limit."""
        up = asyncio.create_task(tower_up.wait())
        bad = asyncio.create_task(bad_ev.wait())
        try:
            await asyncio.wait(
                {up, bad},
                timeout=self.settings.start_no_tower_timeout_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if tower_up.is_set():
                # an answered call beats a failure read in the same window: tower works
                return
            res.start_failure = (
                tower_bad[0]
                if tower_bad
                else f"start_hang: no tower in {self.settings.start_no_tower_timeout_seconds:g}s"
            )
            log.warning("start_failure_detected", pid=proc.pid, cause=res.start_failure)
            await self._kill_group(proc)
        finally:
            for t in (up, bad):
                t.cancel()

    async def _read(
        self,
        proc: asyncio.subprocess.Process,
        reg: StreamRegistrar,
        journal: RunFileWriter,
        run_log: RunFileWriter,
        on_event: Callable[[str, str], None],
        res: AttemptResult,
    ) -> None:
        """Drain stdout forever: journal first, then parse. Never stops on a write failure."""
        stream = proc.stdout
        assert stream is not None
        loss_recorded = False
        async for line in frame_lines(stream):
            if line is None:
                res.stream_dropped = True  # the dropped event may have been a handoff
                self._record_stream_gap(reg.run_id)
                log.error("stream_line_oversized", run_id=reg.run_id)
                continue
            try:
                journaled = journal_line(line, reg.tower_call_ids)
            except Exception as exc:  # a redaction bug must never stop the drain
                log.error("journal_line_failed", run_id=reg.run_id, error=error_detail(exc))
                journaled = b""
            line_unjournaled = not journaled or not journal.write(journaled, stream="journal")
            unparsed_before = reg.unparsed
            events = reg.feed(line)  # never raises: a parser bug is a gap (feed)
            if reg.unparsed and not unparsed_before:
                self._record_stream_gap(reg.run_id)
            if line_unjournaled and reg.line_failed:
                # this line: the store did not take it and the journal cannot reproduce it.
                # Durable now, so a crash before the outcome still reports it
                res.event_lost = True
                if not loss_recorded:
                    loss_recorded = True
                    self._record_stream_gap(reg.run_id)
            if reg.last_type:
                # agent output: an event label may carry anything
                run_log.write(f"# event {diagnostic_text(reg.last_type, 120)}\n", stream="stdout")
            if reg.last_type.startswith("result") and reg.result is not None:
                text = redact(str(reg.result.get("result", "")))
                run_log.write(f"# result: {text}\n", stream="stdout")
            for kind, detail in events:
                if kind == EV_AGENT_ERROR:
                    run_log.write(f"# {detail}\n", stream="stdout")
            for kind, detail in events:
                on_event(kind, detail)

    def _record_stream_gap(self, run_id: str) -> None:
        """The run's stream lost an event (never parsed): its journal replay cannot be
        complete. Recorded at once, for the outcome and for recovery after a crash."""
        record_incomplete_registration(self.store, run_id, cause="stream_gap")

    async def _reader_barrier(self, reader: asyncio.Task[None]) -> bool:
        """Wait for the pipe's EOF (closed by the group exit), bounded. ``False``: the drain
        did not complete (timeout or reader crash)."""
        try:
            await asyncio.wait_for(
                asyncio.shield(reader), timeout=self.settings.reader_drain_seconds
            )
        except TimeoutError:
            log.error("reader_drain_timeout")
            reader.cancel()
            return False
        except Exception as exc:
            log.error("reader_crashed", error=error_detail(exc))
            return False
        return True

    async def _clean_registration(self, reg: StreamRegistrar, run_id: str) -> None:
        """Replay the journal until registration is clean (SPEC §4.2 "registration failure")."""
        if not reg.dirty:
            return
        jpath = journal_path(self.settings.state_dir, run_id)
        for _ in range(60):
            replay = replay_journal(self.store, run_id, self._configs, jpath)
            result = replay_result(replay)
            if not result.retryable:
                break
            await self._sleep(1.0)
        # after the retries, like recovery: a journal line no replay can register is
        # reported once; the retries above ran regardless of it
        if result.gap:
            record_incomplete_registration(self.store, run_id, cause="journal_unparsed")
        if result.retryable:
            log.error("registration_still_dirty", run_id=run_id)
            return
        reg.tower_seen = reg.tower_seen or replay.tower_seen
        reg.dirty = result.gap  # unresolved only for the permanent gap

    # -- process group ---------------------------------------------------------

    def _grace_left(self, pgid: int) -> float:
        """Seconds of the group's TERM→KILL grace left, counted from its first SIGTERM."""
        return max(0.0, TERM_GRACE_SECONDS - (time.monotonic() - self._term_at[pgid]))

    async def _kill_group(self, proc: asyncio.subprocess.Process) -> int:
        """SIGTERM the process group; SIGKILL when the 5 s from its *first* SIGTERM are up
        and the leader is still there."""
        self._term_at.setdefault(proc.pid, time.monotonic())
        return await kill_process_group(proc, grace=self._grace_left(proc.pid))

    async def _wait_group_gone(self, pgid: int) -> None:
        """Block until no process of the group is left (descendants included).

        The slot is released only after this: a grandchild still running means the role is
        still "running" for FR-3. A group that was terminated (timeout, watchdog) gets
        SIGKILL on the same 5 s deadline from its first SIGTERM, though its leader exited
        earlier. An agent that exited by itself: SIGTERM after ``GROUP_TERM_AFTER``, SIGKILL
        after ``GROUP_KILL_AFTER``. If the group still does not vanish the slot stays and an
        ERROR is logged once a minute.
        """
        if pgid in self._term_at:
            term_after, kill_after = 0.0, self._grace_left(pgid)
        else:
            term_after, kill_after = GROUP_TERM_AFTER, GROUP_KILL_AFTER
        try:
            await wait_group_gone(
                pgid, term_after=term_after, kill_after=kill_after, sleep=self._sleep
            )
        finally:
            self._term_at.pop(pgid, None)

    # -- outcome ---------------------------------------------------------------

    def _record_usage(
        self,
        c: sqlite3.Connection,
        run: sqlite3.Row,
        res: AttemptResult,
        *,
        status: str,
        now: float,
    ) -> None:
        ws = self._configs.get(str(run["workspace"]))
        agent_cfg = ws.agents_by_nickname().get(str(run["nickname"])) if ws else None
        role = (
            agent_cfg.prompt_role.rsplit(":", 1)[-1]
            if agent_cfg is not None
            else str(run["nickname"])
        )
        duration = (
            res.duration_s if res.duration_s > 0 else max(0.0, now - float(run["started_at"]))
        )
        record_run_usage(
            c,
            run_id=str(run["run_id"]),
            group_id=str(run["group_id"]),
            attempt=int(run["attempt"]),
            workspace=str(run["workspace"]),
            plane_base_url=str(run["plane_base_url"]),
            project_id=str(run["project_id"]),
            root_id=str(run["root_id"]),
            issue_id=str(run["issue_id"]),
            nickname=str(run["nickname"]),
            role=role,
            runtime=res.runtime,
            model=res.model or res.usage.model,
            input_tokens=res.usage.input_tokens,
            output_tokens=res.usage.output_tokens,
            cache_read_tokens=res.usage.cache_read_tokens,
            cache_write_tokens=res.usage.cache_write_tokens,
            thinking_tokens=res.usage.thinking_tokens,
            model_breakdown=res.usage.by_model,
            duration_s=duration,
            status=status,
            started_at=float(run["started_at"]),
            ended_at=now,
        )

    def _finish_failed_attempt(self, run: sqlite3.Row, res: AttemptResult) -> None:
        """A start-failed attempt that will be retried: close the process, no alert.

        ``outcome_done`` stays 0: the *group* is not finished. A crash in the backoff must
        reach recovery as an interrupted run (``conductor_restart`` alert), not as silently
        done work. ``_complete`` closes every attempt of the group.
        """
        now = time.time()
        with self.store.tx() as c:
            c.execute(
                "UPDATE runs SET state='exited', exit_code=?, timed_out=?, start_failure=?,"
                " outcome_done=0, replayed=1, ended_at=? WHERE run_id=?",
                (res.exit_code, int(res.timed_out), res.start_failure, now, run["run_id"]),
            )
            self._record_usage(c, run, res, status="start_failed", now=now)

    def _complete(self, run: sqlite3.Row, res: AttemptResult) -> str | None:
        """Outcome + slot release in ONE transaction (all or nothing on a crash).

        Alert table (SPEC §4.2): start_failed > abnormal_exit > no_handoff; a clean exit that
        left a handoff or an initiator message needs nothing. Deferred triggers of the key take
        the slot as one rerun; otherwise the slot is deleted.
        """
        now = time.time()
        run_id = str(run["run_id"])
        next_run: str | None = None
        with self.store.tx() as c:
            in_doubt = self.store.in_doubt(run_id)
            msg = self.store.posted_handoffs(run_id)
            clean = res.exit_code == 0 and not res.timed_out
            facts: dict[str, Any] = {
                "nickname": run["nickname"],
                "issue": run["issue_id"],
                "attempts": int(run["attempt"]) + 1,
                "exit_code": res.exit_code,
                "timed_out": res.timed_out or None,
                "in_doubt_tool_calls": in_doubt or None,
                "registration_incomplete": res.registration_dirty or None,
                # the CLI's own reason (quota, auth) once tower answered
                "agent_error": None if res.start_failure else res.agent_error,
                "log": res.log_name or None,
            }
            reason: str | None = None
            if res.start_failure:
                reason = "start_failed"
                facts["cause"] = res.start_failure  # names the CLI's own error too
            elif msg:
                # a handoff reached someone; a write in doubt after it (or records the stream
                # lost) still needs a person: same alert as an abnormal end
                unresolved = in_doubt or res.registration_dirty
                reason = None if clean and not unresolved else "abnormal_exit"
            else:
                reason = "no_handoff"
                if clean:
                    log.warning(
                        "finished_without_handoff",
                        run_id=run_id,
                        nickname=run["nickname"],
                        issue=run["issue_id"],
                    )
            res.alert_reason = reason
            if reason:
                alerts.enqueue(
                    c,
                    reason=reason,
                    subject=str(run["group_id"]),
                    workspace=run["workspace"],
                    plane_base_url=run["plane_base_url"],
                    project_id=run["project_id"],
                    issue_id=run["issue_id"],
                    facts=facts,
                    now=now,
                )
            c.execute(
                "UPDATE runs SET state='exited', exit_code=?, timed_out=?, start_failure=?,"
                " tower_seen=?, registration_dirty=MAX(registration_dirty, ?), outcome_done=1,"
                " replayed=?, ended_at=? WHERE run_id=?",
                (
                    res.exit_code,
                    int(res.timed_out),
                    res.start_failure,
                    int(res.tower_seen),
                    int(res.registration_dirty),
                    0 if res.registration_dirty else 1,  # dirty: recovery replays it next start
                    now,
                    run_id,
                ),
            )
            c.execute("UPDATE runs SET outcome_done=1 WHERE group_id=?", (run["group_id"],))
            c.execute(
                "UPDATE triggers SET state='done', finished_at=? WHERE state='running' AND run_id"
                " IN (SELECT run_id FROM runs WHERE group_id=?)",
                (now, run["group_id"]),
            )
            if res.start_failure:
                usage_status = "start_failed"
            elif res.timed_out:
                usage_status = "timed_out"
            elif res.exit_code != 0 or reason is not None:
                usage_status = "error"
            else:
                usage_status = "ok"
            self._record_usage(c, run, res, status=usage_status, now=now)
            next_run = self._release_slot(c, run, now)
        # Wake the watcher both for any alert and to publish the updated root usage summary.
        self.on_alert()
        return next_run

    def _release_slot(self, c: sqlite3.Connection, run: sqlite3.Row, now: float) -> str | None:
        """Hand the slot to the deferred triggers of its key (one rerun) or delete it."""
        key = (run["workspace"], run["nickname"], run["root_id"])
        deferred = c.execute(
            "SELECT * FROM triggers WHERE workspace=? AND nickname=? AND root_id=?"
            " AND state='deferred' ORDER BY id",
            key,
        ).fetchall()
        if self.stopping or not deferred:
            c.execute("DELETE FROM slots WHERE workspace=? AND nickname=? AND root_id=?", key)
            return None
        new_run = uuid.uuid4().hex
        group = uuid.uuid4().hex
        last = deferred[-1]
        sources = sorted({str(t["source_run_id"]) for t in deferred if t["source_run_id"]})
        c.execute(
            "INSERT INTO runs(run_id, group_id, attempt, workspace, plane_base_url, project_id,"
            " nickname, root_id, issue_id, triggered_by_email, state, started_at)"
            " VALUES(?,?,0,?,?,?,?,?,?,?, 'starting', ?)",
            (
                new_run,
                group,
                run["workspace"],
                run["plane_base_url"],
                run["project_id"],
                run["nickname"],
                run["root_id"],
                last["issue_id"],
                last["triggered_by_email"],
                now,
            ),
        )
        c.execute(
            "UPDATE slots SET group_id=?, run_id=?, issue_id=?, covered_sources=?"
            " WHERE workspace=? AND nickname=? AND root_id=?",
            (group, new_run, last["issue_id"], json.dumps(sources), *key),
        )
        c.execute(
            "UPDATE triggers SET state='running', run_id=? WHERE id IN ({})".format(
                ",".join("?" * len(deferred))
            ),
            (new_run, *[t["id"] for t in deferred]),
        )
        return new_run

    def _emergency_release(self, run_id: str) -> None:
        """Last resort when a supervisor crashed: never leak a slot (it would block its key)."""
        try:
            with self.store.tx() as c:
                row = c.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
                if row is None:
                    return
                c.execute(
                    "UPDATE runs SET state='lost', outcome_done=1, replayed=1, ended_at=? WHERE run_id=?",
                    (time.time(), run_id),
                )
                c.execute(
                    "DELETE FROM slots WHERE workspace=? AND nickname=? AND root_id=?",
                    (row["workspace"], row["nickname"], row["root_id"]),
                )
        except Exception:
            log.exception("emergency_release_failed", run_id=run_id)

    # -- announce (optional, per workspace) --------------------------------------

    def _start_announce(self, run: sqlite3.Row) -> asyncio.Task[str | None] | None:
        entry = self.workspaces.get(str(run["workspace"]))
        if entry is None or not entry[0].announce_spawn:
            return None
        ws, plane = entry
        return asyncio.create_task(
            self._post_announce(
                plane, ws.project_id, str(run["nickname"]), UUID(str(run["issue_id"]))
            )
        )

    async def _finish_announce(
        self,
        run: sqlite3.Row,
        task: asyncio.Task[str | None] | None,
        res: AttemptResult,
        duration: float,
    ) -> None:
        if task is None:
            return
        try:
            comment_id = await asyncio.wait_for(task, timeout=15)
        except Exception:
            return
        if comment_id is None:
            return
        ws, plane = self.workspaces[str(run["workspace"])]
        await self._update_announce(
            plane,
            ws.project_id,
            str(run["nickname"]),
            UUID(str(run["issue_id"])),
            comment_id,
            res,
            duration,
        )

    @staticmethod
    async def _post_announce(
        plane: PlaneClient, project_id: UUID, nickname: str, issue_uuid: UUID
    ) -> str | None:
        body = (
            f"<p><strong><code>@{nickname}</code> picking up.</strong> "
            f"Working on it — this comment will be updated when the agent finishes.</p>"
        )
        try:
            resp = await asyncio.wait_for(
                plane.create_issue_comment(project_id, issue_uuid, body), timeout=10
            )
        except (PlaneAPIError, TimeoutError) as exc:
            log.warning(
                "announce_comment_failed",
                nickname=nickname,
                issue=str(issue_uuid),
                error=getattr(exc, "message", type(exc).__name__),
            )
            return None
        comment_id = resp.get("id") if isinstance(resp, dict) else None
        return str(comment_id) if comment_id else None

    @staticmethod
    async def _update_announce(
        plane: PlaneClient,
        project_id: UUID,
        nickname: str,
        issue_uuid: UUID,
        comment_id: str,
        res: AttemptResult,
        duration: float,
    ) -> None:
        # the same verdict as the outcome: never "done" when the run raised an alert
        if res.start_failure:
            verdict = "failed to start"
        elif res.timed_out:
            verdict = "timed out"
        elif res.exit_code != 0:
            verdict = f"exited {res.exit_code}"
        elif res.alert_reason:
            verdict = f"finished, needs attention ({res.alert_reason})"
        else:
            verdict = "done"
        usage_suffix = format_run_usage_html(
            runtime=res.runtime,
            model=res.model or res.usage.model,
            usage=res.usage,
        )
        extra = f" · {usage_suffix}" if usage_suffix else ""
        body = (
            f"<p><strong><code>@{nickname}</code> {verdict}.</strong> "
            f"Duration: {format_duration(duration)}{extra}.</p>"
        )
        try:
            await plane.update_issue_comment(project_id, issue_uuid, comment_id, body)
        except PlaneAPIError as exc:
            log.error(
                "announce_update_failed",
                nickname=nickname,
                issue=str(issue_uuid),
                status_code=exc.status_code,
                error=exc.message,
            )

    # -- shutdown -------------------------------------------------------------

    async def wait_idle(self, grace_seconds: float = 30.0) -> None:
        """Wait for in-flight supervisors. After ``grace_seconds``, kill all groups.

        Deferred reruns are not started during shutdown (``stopping``): the supervisors finish
        their current group and the slot is deleted; the deferred triggers survive in the store
        and run after the next start. ``asyncio.wait`` (not ``wait_for(gather)``) is used on
        purpose: a timeout must NOT cancel the supervisors, whose cleanup would drop the process
        handles before the kill step below collects them and let the agent groups survive.
        """
        self.stopping = True
        loop = asyncio.get_running_loop()
        deadline = loop.time() + grace_seconds
        while self._tasks:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            await asyncio.wait(list(self._tasks), timeout=remaining)
        if not self._tasks:
            return
        log.warning(
            "shutdown_grace_expired",
            killing_groups=len(self._procs),
            killing_remote=len(self._remote_runs),
        )
        killed: set[int] = set()
        killed_remote: set[str] = set()
        remote_kill_tasks: list[asyncio.Task[bool]] = []

        def sweep() -> None:
            # every group registered so far — also one whose spawn was pending at the first
            # sweep (a git probe): it registers later and goes on the next pass
            for proc in list(self._procs.values()):
                if proc.pid not in killed:
                    killed.add(proc.pid)
                    with contextlib.suppress(ProcessLookupError, PermissionError):
                        os.killpg(proc.pid, signal.SIGKILL)
            if self.worker_pool is not None:
                for rid, node in list(self._remote_runs.items()):
                    if rid not in killed_remote:
                        killed_remote.add(rid)
                        remote_kill_tasks.append(
                            asyncio.create_task(self.worker_pool.stop_run(node, rid))
                        )

        sweep()
        # the supervisors now see the exit, finish their outcome and release their slots
        post_kill = loop.time() + 10.0
        while self._tasks and loop.time() < post_kill:
            await asyncio.wait(list(self._tasks), timeout=min(0.5, post_kill - loop.time()))
            sweep()
        if remote_kill_tasks:
            await asyncio.gather(*remote_kill_tasks, return_exceptions=True)
        if self._tasks:
            log.warning("wait_idle_post_kill_drain_timeout", leftover_tasks=len(self._tasks))
            for t in list(self._tasks):
                t.cancel()
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
