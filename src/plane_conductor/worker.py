"""Ephemeral Docker agent worker daemon (``plane-conductor-worker``).

Runs on any Linux server with Docker installed — zero per-project host prep required.
Exposes a minimal bearer-authenticated HTTP API over Tailscale/private network (or
loopback on the same host):

- ``GET  /status``          live host load (active slots, CPU, free RAM, free disk, tags)
- ``GET  /runs``            list active managed containers (for conductor startup recovery)
- ``POST /runs``            start one ephemeral ``docker run --rm --init`` and stream NDJSON
- ``DELETE /runs/{run_id}`` forcefully remove a container (timeout, shutdown, recovery)
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import os
import re
import shutil
import socket
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, Literal

import uvicorn
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from starlette.types import ASGIApp, Receive, Scope, Send

from plane_conductor import __version__
from plane_conductor.logging_config import configure_logging, get_logger
from plane_conductor.redaction import diagnostic_text, register_secrets

log = get_logger(__name__)

MIN_TOKEN_LENGTH = 32
_RUN_ID_RE = re.compile(r"^[a-zA-Z0-9_-]{4,64}$")
_IMAGE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/@-]{0,255}$")
_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_RESERVED_CONTAINER_ENV = frozenset(
    {
        "AGENT_RUNTIME",
        "AGENT_ROLE",
        "AGENT_MODEL",
        "AGENT_PROMPT_B64",
        "WORKSPACE_SLUG",
        "CONDUCTOR_RUN_ID",
        "TOWER_URL",
        "TOWER_TOKEN",
        "GIT_REPO_URL",
        "GIT_REF",
        "GIT_TOKEN",
        "GIT_MIRROR_PATH",
        "SETUP_CMD",
    }
)
CONTAINER_LABEL_MANAGED = "conductor.managed"
CONTAINER_LABEL_RUN_ID = "conductor.run_id"
CONTAINER_LABEL_WORKSPACE = "conductor.workspace"
STREAM_LINE_LIMIT = 32 * 1024 * 1024


def container_name_for(run_id: str) -> str:
    """Deterministic, Docker-safe container name for ``run_id``."""
    return f"pc-{run_id[:24]}"


def load_worker_token(path: Path | str | None) -> str:
    """Read the worker bearer token (min 32 chars) and register it for log redaction."""
    if not path:
        raise RuntimeError("WORKER_TOKEN_FILE is not set")
    p = Path(path)
    try:
        token = p.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError) as exc:
        raise RuntimeError(f"cannot read worker token file {p}: {type(exc).__name__}") from exc
    if len(token) < MIN_TOKEN_LENGTH:
        raise RuntimeError(f"token in {p} is empty or shorter than {MIN_TOKEN_LENGTH} chars")
    register_secrets([token])
    return token


class WorkerSettings(BaseSettings):
    """Configuration for ``plane-conductor-worker`` (env or ``worker.env``)."""

    model_config = SettingsConfigDict(
        env_file=(
            "/etc/plane-conductor/worker.env",
            "worker.env",
            ".env",
        ),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
        hide_input_in_errors=True,
    )

    worker_name: str = Field(default_factory=socket.gethostname)
    worker_host: str = Field(default="127.0.0.1")
    worker_port: int = Field(default=8790, ge=1, le=65535)
    worker_token_file: Path | None = Field(
        default=None,
        description="File holding the bearer token (>=32 chars) protecting this worker API.",
    )
    worker_max_concurrent: int = Field(default=4, ge=1)
    worker_tags: list[str] = Field(
        default_factory=list,
        description="Capability tags advertised in /status (e.g. ['docker', 'heavy']).",
    )
    worker_docker_binary: str = Field(default="docker")
    worker_docker_runtime: str = Field(
        default="",
        description="Optional Docker runtime, e.g. 'sysbox-runc' for isolated Docker-in-Docker.",
    )
    worker_docker_network: str = Field(default="")
    worker_git_cache_dir: Path | None = Field(
        default=None,
        description="Optional host directory for bare git mirrors, mounted read-only at /cache/git.",
    )
    worker_pkg_cache_dir: Path | None = Field(
        default=None,
        description="Optional host directory for shared package caches, mounted at /cache/pkg.",
    )
    worker_auth_dir: Path | None = Field(
        default=None,
        description="Optional host directory with CLI OAuth bundles, mounted :ro at /run/agent-auth.",
    )
    worker_default_cpus: float = Field(default=4.0, gt=0)
    worker_default_memory_mb: int = Field(default=8192, ge=256)
    worker_default_pids_limit: int = Field(default=512, ge=32)
    worker_extra_hosts: list[str] = Field(
        default_factory=lambda: ["host.docker.internal:host-gateway"],
        description="--add-host entries passed to containers (lets containers reach host tower).",
    )
    worker_log_level: str = Field(default="INFO")
    worker_log_format: str = Field(default="pretty")

    @field_validator("worker_tags", mode="after")
    @classmethod
    def _norm_tags(cls, v: list[str]) -> list[str]:
        return sorted({t.strip().lower() for t in v if t and t.strip()})


class WorkerRunRequest(BaseModel):
    """Payload accepted by ``POST /runs`` to spawn one ephemeral agent container."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    run_id: str
    workspace: str
    runtime: Literal["claude", "codex", "agy"] = "claude"
    role: str
    model: str | None = None
    prompt: str
    image: str
    repo_url: str = ""
    git_ref: str = ""
    git_token: SecretStr | None = None
    setup_cmd: str = ""
    tower_url: str = ""
    tower_token: SecretStr | None = None
    cpus: float | None = Field(default=None, gt=0)
    memory_mb: int | None = Field(default=None, ge=256)
    pids_limit: int | None = Field(default=None, ge=32)
    env: dict[str, str] = Field(default_factory=dict)

    @field_validator("run_id")
    @classmethod
    def _check_run_id(cls, v: str) -> str:
        if not _RUN_ID_RE.fullmatch(v):
            raise ValueError("run_id must be 4-64 chars of [a-zA-Z0-9_-]")
        return v

    @field_validator("image")
    @classmethod
    def _check_image(cls, v: str) -> str:
        s = v.strip()
        if not _IMAGE_RE.fullmatch(s):
            raise ValueError("invalid container image reference")
        return s

    @field_validator("env")
    @classmethod
    def _check_env(cls, v: dict[str, str]) -> dict[str, str]:
        for k, val in v.items():
            if not _ENV_KEY_RE.fullmatch(k) or k.upper() in _RESERVED_CONTAINER_ENV:
                raise ValueError(f"disallowed container env key: {k!r}")
            if "\0" in val or "\n" in val or "\r" in val:
                raise ValueError(f"container env value for {k!r} cannot contain newlines or NUL")
        return v


def _read_meminfo_mb(proc_meminfo: Path = Path("/proc/meminfo")) -> tuple[int, int]:
    """Return ``(free_or_available_mb, total_mb)`` from ``/proc/meminfo``."""
    total_kb = avail_kb = 0
    try:
        for line in proc_meminfo.read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                total_kb = int(line.split()[1])
            elif line.startswith("MemAvailable:"):
                avail_kb = int(line.split()[1])
    except (OSError, ValueError, IndexError):
        return 0, 0
    return avail_kb // 1024, total_kb // 1024


def host_metrics(disk_path: Path = Path("/")) -> dict[str, Any]:
    """Collect live CPU load, memory, and disk headroom using stdlib only."""
    try:
        load_1m = round(os.getloadavg()[0], 2)
    except OSError:
        load_1m = 0.0
    cpu_count = os.cpu_count() or 1
    free_ram_mb, total_ram_mb = _read_meminfo_mb()
    try:
        free_disk_gb = round(shutil.disk_usage(disk_path).free / (1024**3), 1)
    except OSError:
        free_disk_gb = 0.0
    return {
        "cpu_load_1m": load_1m,
        "cpu_count": cpu_count,
        "free_ram_mb": free_ram_mb,
        "total_ram_mb": total_ram_mb,
        "free_disk_gb": free_disk_gb,
    }


def _repo_mirror_name(repo_url: str) -> str:
    return hashlib.sha256(repo_url.strip().encode("utf-8")).hexdigest()[:16] + ".git"


def _write_env_file(path: Path, env_map: dict[str, str]) -> None:
    """Write ``KEY=VALUE`` lines for ``docker run --env-file`` with 0600 permissions."""
    lines = [f"{k}={v}" for k, v in env_map.items()]
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, ("\n".join(lines) + "\n").encode("utf-8"))
    finally:
        os.close(fd)


class _WorkerBearerMiddleware:
    """Constant-time Bearer auth check protecting every endpoint of the worker API."""

    def __init__(self, app: ASGIApp, token: str) -> None:
        self.app = app
        self._token = token.encode("utf-8")

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self.app(scope, receive, send)
            return
        if scope["type"] != "http":
            return
        headers: list[tuple[bytes, bytes]] = scope["headers"]
        auth = [v for k, v in headers if k.lower() == b"authorization"]
        if len(auth) != 1 or not self._authorized(auth[0]):
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [(b"www-authenticate", b"Bearer"), (b"content-length", b"0")],
                }
            )
            await send({"type": "http.response.body", "body": b""})
            return
        await self.app(scope, receive, send)

    def _authorized(self, value: bytes) -> bool:
        scheme, _, candidate = value.partition(b" ")
        if scheme.lower() != b"bearer" or not candidate:
            return False
        return hmac.compare_digest(candidate, self._token)


class WorkerRuntime:
    """Owns active container slots, Docker CLI invocations, and optional git mirror updates."""

    def __init__(self, settings: WorkerSettings) -> None:
        self.settings = settings
        self._lock = asyncio.Lock()
        self._active: dict[str, asyncio.subprocess.Process | None] = {}
        self._mirror_locks: dict[str, asyncio.Lock] = {}

    @property
    def active_count(self) -> int:
        return len(self._active)

    def status_payload(self) -> dict[str, Any]:
        disk_path = self.settings.worker_pkg_cache_dir or Path("/")
        metrics = host_metrics(disk_path if disk_path.exists() else Path("/"))
        active = self.active_count
        return {
            "name": self.settings.worker_name,
            "version": __version__,
            "active_runs": active,
            "max_concurrent": self.settings.worker_max_concurrent,
            "available_slots": max(0, self.settings.worker_max_concurrent - active),
            "tags": list(self.settings.worker_tags),
            **metrics,
        }

    async def claim_slot(self, run_id: str) -> None:
        async with self._lock:
            if run_id in self._active:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"run {run_id} already active on worker",
                )
            if len(self._active) >= self.settings.worker_max_concurrent:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail="worker at capacity",
                )
            self._active[run_id] = None

    async def release_slot(self, run_id: str) -> None:
        async with self._lock:
            self._active.pop(run_id, None)

    def build_docker_argv(
        self, req: WorkerRunRequest, *, env_file: Path, mirror_rel: str | None = None
    ) -> list[str]:
        """Build the ``docker run`` command for one ephemeral container."""
        cname = container_name_for(req.run_id)
        cpus = req.cpus if req.cpus is not None else self.settings.worker_default_cpus
        mem_mb = (
            req.memory_mb if req.memory_mb is not None else self.settings.worker_default_memory_mb
        )
        pids = (
            req.pids_limit
            if req.pids_limit is not None
            else self.settings.worker_default_pids_limit
        )
        argv = [
            self.settings.worker_docker_binary,
            "run",
            "--rm",
            "--init",
            "--name",
            cname,
            "--label",
            f"{CONTAINER_LABEL_MANAGED}=1",
            "--label",
            f"{CONTAINER_LABEL_RUN_ID}={req.run_id}",
            "--label",
            f"{CONTAINER_LABEL_WORKSPACE}={req.workspace}",
            "--cpus",
            f"{cpus:g}",
            "--memory",
            f"{mem_mb}m",
            "--pids-limit",
            str(pids),
            "--env-file",
            str(env_file),
        ]
        if self.settings.worker_docker_runtime:
            argv.extend(["--runtime", self.settings.worker_docker_runtime])
        if self.settings.worker_docker_network:
            argv.extend(["--network", self.settings.worker_docker_network])
        for host_map in self.settings.worker_extra_hosts:
            if host_map.strip():
                argv.extend(["--add-host", host_map.strip()])
        has_host_mounts = any(
            d is not None
            for d in (
                self.settings.worker_git_cache_dir,
                self.settings.worker_pkg_cache_dir,
                self.settings.worker_auth_dir,
            )
        )
        if has_host_mounts:
            egid = os.getegid()
            if egid != 0:
                argv.extend(["--group-add", str(egid)])
        if self.settings.worker_git_cache_dir is not None:
            argv.extend(["-v", f"{self.settings.worker_git_cache_dir}:/cache/git:ro"])
        if self.settings.worker_pkg_cache_dir is not None:
            argv.extend(["-v", f"{self.settings.worker_pkg_cache_dir}:/cache/pkg"])
        if self.settings.worker_auth_dir is not None:
            argv.extend(["-v", f"{self.settings.worker_auth_dir}:/run/agent-auth:ro"])
        argv.append(req.image)
        return argv

    def build_container_env(
        self, req: WorkerRunRequest, *, mirror_rel: str | None = None
    ) -> dict[str, str]:
        env: dict[str, str] = dict(req.env)
        env["WORKSPACE_SLUG"] = req.workspace
        env["CONDUCTOR_RUN_ID"] = req.run_id
        env["AGENT_RUNTIME"] = req.runtime
        env["AGENT_ROLE"] = req.role
        if req.model:
            env["AGENT_MODEL"] = req.model
        env["AGENT_PROMPT_B64"] = base64.b64encode(req.prompt.encode("utf-8")).decode("ascii")
        if req.repo_url:
            env["GIT_REPO_URL"] = req.repo_url
        if req.git_ref:
            env["GIT_REF"] = req.git_ref
        if req.git_token is not None:
            env["GIT_TOKEN"] = req.git_token.get_secret_value()
        if mirror_rel:
            env["GIT_MIRROR_PATH"] = f"/cache/git/{mirror_rel}"
        if req.setup_cmd:
            env["SETUP_CMD"] = req.setup_cmd
        if req.tower_url:
            env["TOWER_URL"] = req.tower_url
        if req.tower_token is not None:
            env["TOWER_TOKEN"] = req.tower_token.get_secret_value()
        return env

    async def _ensure_git_mirror(self, req: WorkerRunRequest) -> str | None:
        """Best-effort bare git mirror refresh on the worker host for fast clones."""
        cache_dir = self.settings.worker_git_cache_dir
        if cache_dir is None or not req.repo_url:
            return None
        cache_dir.mkdir(parents=True, exist_ok=True)
        mirror_name = _repo_mirror_name(req.repo_url)
        mirror_path = cache_dir / mirror_name
        lock = self._mirror_locks.setdefault(mirror_name, asyncio.Lock())
        async with lock:
            env = dict(os.environ)
            askpass: Path | None = None
            try:
                if req.git_token is not None:
                    fd, raw_path = tempfile.mkstemp(prefix="pc-askpass-")
                    askpass = Path(raw_path)
                    os.chmod(askpass, 0o700)
                    os.write(
                        fd,
                        b"#!/usr/bin/env bash\n"
                        b'case "$1" in\n'
                        b"  *Username*) printf '%s\\n' \"${GIT_USERNAME:-x-access-token}\" ;;\n"
                        b"  *)          printf '%s\\n' \"${GIT_TOKEN}\" ;;\n"
                        b"esac\n",
                    )
                    os.close(fd)
                    env["GIT_ASKPASS"] = str(askpass)
                    env["GIT_TOKEN"] = req.git_token.get_secret_value()
                    env["GIT_TERMINAL_PROMPT"] = "0"
                if mirror_path.exists():
                    argv = ["git", "-C", str(mirror_path), "fetch", "--prune", "origin"]
                else:
                    argv = ["git", "clone", "--mirror", req.repo_url, str(mirror_path)]
                proc = await asyncio.create_subprocess_exec(
                    *argv,
                    env=env,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                await asyncio.wait_for(proc.wait(), timeout=120.0)
                if proc.returncode != 0:
                    log.warning("worker_git_mirror_failed", repo=req.repo_url, rc=proc.returncode)
                    return None
                return mirror_name
            except Exception as exc:
                log.warning(
                    "worker_git_mirror_error", repo=req.repo_url, error=diagnostic_text(str(exc))
                )
                return None
            finally:
                if askpass is not None:
                    with contextlib.suppress(OSError):
                        askpass.unlink()

    async def list_runs(self) -> list[dict[str, str]]:
        """Return currently running containers labelled as conductor-managed."""
        argv = [
            self.settings.worker_docker_binary,
            "ps",
            "--filter",
            f"label={CONTAINER_LABEL_MANAGED}=1",
            "--format",
            '{{.ID}}\t{{.Label "conductor.run_id"}}\t{{.Label "conductor.workspace"}}\t{{.Status}}',
        ]
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        except Exception as exc:
            log.error("worker_list_runs_failed", error=diagnostic_text(str(exc)))
            return []
        if proc.returncode != 0:
            return []
        out: list[dict[str, str]] = []
        for raw in stdout.decode("utf-8", "replace").splitlines():
            parts = raw.split("\t")
            if len(parts) < 4:
                continue
            out.append(
                {
                    "container_id": parts[0],
                    "run_id": parts[1],
                    "workspace": parts[2],
                    "status": parts[3],
                }
            )
        return out

    async def remove_container(self, run_id: str) -> bool:
        """Force-remove the container for ``run_id`` (idempotent)."""
        cname = container_name_for(run_id)
        try:
            proc = await asyncio.create_subprocess_exec(
                self.settings.worker_docker_binary,
                "rm",
                "-f",
                cname,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await asyncio.wait_for(proc.wait(), timeout=15.0)
            return proc.returncode == 0
        except Exception as exc:
            log.warning(
                "worker_container_remove_failed",
                run_id=run_id,
                error=diagnostic_text(str(exc)),
            )
            return False

    async def stream_run(self, req: WorkerRunRequest) -> AsyncIterator[bytes]:
        """Run one ephemeral container and yield NDJSON envelope chunks until exit."""
        if req.git_token is not None:
            register_secrets([req.git_token.get_secret_value()])
        if req.tower_token is not None:
            register_secrets([req.tower_token.get_secret_value()])

        tmp_dir = Path(tempfile.mkdtemp(prefix="pc-run-"))
        os.chmod(tmp_dir, 0o700)
        env_file = tmp_dir / "env"
        proc: asyncio.subprocess.Process | None = None
        try:
            mirror_rel = await self._ensure_git_mirror(req)
            env_map = self.build_container_env(req, mirror_rel=mirror_rel)
            _write_env_file(env_file, env_map)
            argv = self.build_docker_argv(req, env_file=env_file, mirror_rel=mirror_rel)
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                limit=STREAM_LINE_LIMIT,
            )
            async with self._lock:
                self._active[req.run_id] = proc
            log.info(
                "worker_container_started",
                run_id=req.run_id,
                workspace=req.workspace,
                runtime=req.runtime,
                image=req.image,
                container=container_name_for(req.run_id),
            )

            queue: asyncio.Queue[bytes | None] = asyncio.Queue(maxsize=256)

            async def pump(stream: asyncio.StreamReader | None, channel: str) -> None:
                if stream is None:
                    return
                while True:
                    try:
                        raw = await stream.readuntil(b"\n")
                    except asyncio.IncompleteReadError as exc:
                        raw = exc.partial
                        if raw:
                            await queue.put(_frame(channel, raw))
                        return
                    except asyncio.LimitOverrunError as exc:
                        with contextlib.suppress(Exception):
                            await stream.readexactly(exc.consumed)
                        await queue.put(_frame("error", b"stream line over limit dropped"))
                        continue
                    if not raw:
                        return
                    await queue.put(_frame(channel, raw))

            out_task = asyncio.create_task(pump(proc.stdout, "stdout"))
            err_task = asyncio.create_task(pump(proc.stderr, "stderr"))

            async def wait_pumps() -> None:
                await asyncio.gather(out_task, err_task, return_exceptions=True)
                await queue.put(None)

            sentinel = asyncio.create_task(wait_pumps())
            try:
                while True:
                    chunk = await queue.get()
                    if chunk is None:
                        break
                    yield chunk
                rc = await proc.wait()
                yield (json.dumps({"ch": "exit", "exit_code": int(rc)}) + "\n").encode("utf-8")
            finally:
                for task in (out_task, err_task, sentinel):
                    if not task.done():
                        task.cancel()
        except Exception as exc:
            msg = diagnostic_text(f"{type(exc).__name__}: {exc}")
            log.error("worker_run_failed", run_id=req.run_id, error=msg)
            yield (json.dumps({"ch": "error", "message": msg}) + "\n").encode("utf-8")
            yield (json.dumps({"ch": "exit", "exit_code": -1}) + "\n").encode("utf-8")
        finally:
            if proc is not None and proc.returncode is None:
                await self.remove_container(req.run_id)
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(proc.wait(), timeout=5.0)
            shutil.rmtree(tmp_dir, ignore_errors=True)
            await self.release_slot(req.run_id)


def _frame(channel: str, raw: bytes) -> bytes:
    text = raw.decode("utf-8", "replace").rstrip("\r\n")
    return (json.dumps({"ch": channel, "line": text}, ensure_ascii=False) + "\n").encode("utf-8")


def create_worker_app(settings: WorkerSettings, *, token: str) -> ASGIApp:
    """Build the authenticated FastAPI worker app."""
    runtime = WorkerRuntime(settings)
    app = FastAPI(title="Plane Conductor Worker", version=__version__)
    app.state.settings = settings
    app.state.runtime = runtime

    @app.get("/status")
    async def get_status() -> dict[str, Any]:
        return runtime.status_payload()

    @app.get("/runs")
    async def list_runs() -> dict[str, Any]:
        return {"runs": await runtime.list_runs()}

    @app.post("/runs")
    async def start_run(req: WorkerRunRequest, request: Request) -> StreamingResponse:
        await runtime.claim_slot(req.run_id)

        async def body() -> AsyncIterator[bytes]:
            try:
                async for chunk in runtime.stream_run(req):
                    if await request.is_disconnected():
                        break
                    yield chunk
            except asyncio.CancelledError:
                await runtime.remove_container(req.run_id)
                raise

        return StreamingResponse(body(), media_type="application/x-ndjson")

    @app.delete("/runs/{run_id}")
    async def stop_run(run_id: str) -> dict[str, Any]:
        if not _RUN_ID_RE.fullmatch(run_id):
            raise HTTPException(status_code=400, detail="invalid run_id")
        removed = await runtime.remove_container(run_id)
        return {"ok": True, "run_id": run_id, "removed": removed}

    return _WorkerBearerMiddleware(app, token)


def main() -> None:
    """Console script entry point for ``plane-conductor-worker``."""
    settings = WorkerSettings()
    configure_logging(level=settings.worker_log_level, fmt=settings.worker_log_format)
    try:
        token = load_worker_token(settings.worker_token_file)
    except RuntimeError as exc:
        raise SystemExit(f"plane-conductor-worker: {exc}") from None
    log.info(
        "worker_start",
        name=settings.worker_name,
        host=settings.worker_host,
        port=settings.worker_port,
        max_concurrent=settings.worker_max_concurrent,
        tags=settings.worker_tags,
    )
    uvicorn.run(
        create_worker_app(settings, token=token),
        host=settings.worker_host,
        port=settings.worker_port,
        log_config=None,
    )


if __name__ == "__main__":
    main()
