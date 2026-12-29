"""Worker pool client and load-aware scheduler for remote/local ``plane-worker`` daemons.

Conductor configures a list of worker servers (``WORKERS_FILE`` YAML). Before spawning an
ephemeral containerized run, :class:`WorkerPool` polls each worker's ``GET /status`` (cached
for a few seconds), filters out unhealthy / full / tag-mismatched nodes, and selects the
least-loaded server by:

1. lowest slot utilization (``effective_active / max_concurrent``),
2. lowest normalized CPU load (``cpu_load_1m / cpu_count``),
3. highest free RAM (``free_ram_mb``).

Transport rules match ``workbench_client``: HTTPS is required unless the worker URL points at
a loopback literal (``127.0.0.0/8`` or ``::1``). Tokens are read from ``token_file`` on each
request so token rotation takes effect without restarting conductor.
"""

from __future__ import annotations

import asyncio
import json
import ssl
import time
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import yaml
from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationInfo, model_validator

from plane_conductor.conductor_config import yaml_error_position
from plane_conductor.logging_config import get_logger
from plane_conductor.redaction import diagnostic_text, register_secrets
from plane_conductor.workbench_client import is_loopback_host

log = get_logger(__name__)

_CONFIG = ConfigDict(extra="forbid", hide_input_in_errors=True)
DEFAULT_STATUS_TTL_SECONDS = 5.0


class WorkerNodeConfig(BaseModel):
    """One ``plane-worker`` server reachable over HTTP(S) with a bearer token."""

    model_config = _CONFIG

    name: str = Field(..., min_length=1, max_length=64)
    url: str = Field(..., description="Base URL of plane-worker, e.g. https://node2:8790.")
    token: SecretStr | None = Field(default=None, description="Inline bearer token.")
    token_file: Path | None = Field(
        default=None,
        description="File holding the bearer token (re-read per request for live rotation).",
    )
    ca_file: Path | None = Field(
        default=None,
        description="Optional private CA bundle for verifying the worker TLS certificate.",
    )
    tags: list[str] = Field(
        default_factory=list,
        description="Static tags merged with the worker's advertised /status tags.",
    )
    status_timeout_seconds: float = Field(default=3.0, gt=0)

    @model_validator(mode="before")
    @classmethod
    def _resolve_paths(cls, data: Any, info: ValidationInfo) -> Any:
        if not isinstance(data, dict):
            return data
        data = dict(data)
        base_dir = (info.context or {}).get("base_dir")
        inline = data.get("token") is not None
        from_file = data.get("token_file") is not None
        if inline == from_file:
            raise ValueError("worker token: set exactly one of token or token_file")
        for key in ("token_file", "ca_file"):
            if data.get(key) is not None:
                p = Path(str(data[key])).expanduser()
                if not p.is_absolute() and base_dir is not None:
                    p = Path(base_dir) / p
                data[key] = p
        return data

    @model_validator(mode="after")
    def _validate_url_and_tags(self) -> WorkerNodeConfig:
        raw = self.url.strip().rstrip("/")
        parts = urlsplit(raw)
        host = parts.hostname or ""
        if parts.scheme not in {"http", "https"} or not host:
            raise ValueError(f"worker {self.name!r}: invalid url")
        if parts.scheme != "https" and not is_loopback_host(host):
            raise ValueError(
                f"worker {self.name!r}: plain http is allowed only for loopback literal hosts"
            )
        object.__setattr__(self, "url", raw)
        object.__setattr__(
            self, "tags", sorted({t.strip().lower() for t in self.tags if t.strip()})
        )
        return self

    def read_token(self) -> str:
        """Read current bearer token (inline or fresh from ``token_file``) and register it."""
        if self.token_file is not None:
            val = self.token_file.read_text(encoding="utf-8").strip()
        else:
            assert self.token is not None
            val = self.token.get_secret_value().strip()
        if val:
            register_secrets([val])
        return val


class WorkersFileConfig(BaseModel):
    model_config = _CONFIG

    workers: list[WorkerNodeConfig] = Field(default_factory=list)

    @model_validator(mode="after")
    def _unique_names(self) -> WorkersFileConfig:
        seen: set[str] = set()
        for w in self.workers:
            if w.name in seen:
                raise ValueError(f"duplicate worker name: {w.name!r}")
            seen.add(w.name)
        return self


def load_workers(path: Path) -> list[WorkerNodeConfig]:
    """Load and validate a ``workers.yaml`` file."""
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as exc:
        raise ValueError(f"{path}: invalid YAML{yaml_error_position(exc)}") from None
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: top-level must be a mapping, got {type(raw).__name__}")
    cfg = WorkersFileConfig.model_validate(raw, context={"base_dir": path.parent})
    for w in cfg.workers:
        if w.token is not None:
            register_secrets([w.token.get_secret_value()])
    return cfg.workers


@dataclass(frozen=True)
class WorkerSnapshot:
    """Point-in-time health and load snapshot of one worker."""

    node: WorkerNodeConfig
    healthy: bool
    active_runs: int = 0
    max_concurrent: int = 0
    available_slots: int = 0
    cpu_load_1m: float = 0.0
    cpu_count: int = 1
    free_ram_mb: int = 0
    total_ram_mb: int = 0
    free_disk_gb: float = 0.0
    tags: frozenset[str] = frozenset()
    error: str = ""
    fetched_at: float = 0.0


def _ssl_context(ca_file: Path | None) -> ssl.SSLContext | bool:
    if ca_file is None:
        return True
    return ssl.create_default_context(cafile=str(ca_file))


class WorkerPool:
    """Manages HTTP clients, cached health snapshots, and least-loaded worker selection."""

    def __init__(
        self,
        nodes: Sequence[WorkerNodeConfig],
        *,
        status_ttl_seconds: float = DEFAULT_STATUS_TTL_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        client_factory: Callable[[WorkerNodeConfig], httpx.AsyncClient] | None = None,
    ) -> None:
        self.nodes: list[WorkerNodeConfig] = list(nodes)
        self._by_name: dict[str, WorkerNodeConfig] = {n.name: n for n in self.nodes}
        self._status_ttl = status_ttl_seconds
        self._clock = clock
        self._client_factory = client_factory
        self._cache: dict[str, WorkerSnapshot] = {}
        #: local reservations while a POST /runs is starting/running so bursty spawns spread out
        self._reserved: dict[str, int] = {}

    def __bool__(self) -> bool:
        return bool(self.nodes)

    def _make_client(
        self, node: WorkerNodeConfig, *, timeout: httpx.Timeout | float
    ) -> httpx.AsyncClient:
        if self._client_factory is not None:
            return self._client_factory(node)
        return httpx.AsyncClient(
            base_url=node.url,
            timeout=timeout,
            verify=_ssl_context(node.ca_file),
            follow_redirects=False,
        )

    def _auth_headers(self, node: WorkerNodeConfig) -> dict[str, str]:
        return {"Authorization": f"Bearer {node.read_token()}"}

    def reserve(self, worker_name: str) -> None:
        self._reserved[worker_name] = self._reserved.get(worker_name, 0) + 1
        self._cache.pop(worker_name, None)

    def release(self, worker_name: str) -> None:
        cur = self._reserved.get(worker_name, 0)
        if cur <= 1:
            self._reserved.pop(worker_name, None)
        else:
            self._reserved[worker_name] = cur - 1
        self._cache.pop(worker_name, None)

    async def probe(self, node: WorkerNodeConfig, *, force: bool = False) -> WorkerSnapshot:
        """Fetch ``GET /status`` from one worker (cached for ``status_ttl_seconds``)."""
        now = self._clock()
        cached = self._cache.get(node.name)
        if not force and cached is not None and now - cached.fetched_at < self._status_ttl:
            return cached
        try:
            headers = self._auth_headers(node)
            async with self._make_client(node, timeout=node.status_timeout_seconds) as client:
                resp = await client.get("/status", headers=headers)
            if resp.status_code != 200:
                snap = WorkerSnapshot(
                    node=node,
                    healthy=False,
                    tags=frozenset(node.tags),
                    error=f"HTTP {resp.status_code}",
                    fetched_at=now,
                )
            else:
                data = resp.json()
                adv_tags = {
                    str(t).strip().lower()
                    for t in (data.get("tags") or [])
                    if isinstance(t, str) and t.strip()
                }
                max_c = max(1, int(data.get("max_concurrent") or 1))
                active = max(0, int(data.get("active_runs") or 0))
                avail = max(0, int(data.get("available_slots", max_c - active)))
                snap = WorkerSnapshot(
                    node=node,
                    healthy=True,
                    active_runs=active,
                    max_concurrent=max_c,
                    available_slots=avail,
                    cpu_load_1m=float(data.get("cpu_load_1m") or 0.0),
                    cpu_count=max(1, int(data.get("cpu_count") or 1)),
                    free_ram_mb=max(0, int(data.get("free_ram_mb") or 0)),
                    total_ram_mb=max(0, int(data.get("total_ram_mb") or 0)),
                    free_disk_gb=max(0.0, float(data.get("free_disk_gb") or 0.0)),
                    tags=frozenset(node.tags) | adv_tags,
                    fetched_at=now,
                )
        except Exception as exc:
            snap = WorkerSnapshot(
                node=node,
                healthy=False,
                tags=frozenset(node.tags),
                error=diagnostic_text(f"{type(exc).__name__}: {exc}", 160),
                fetched_at=now,
            )
        self._cache[node.name] = snap
        return snap

    async def all_statuses(self, *, force: bool = False) -> list[WorkerSnapshot]:
        if not self.nodes:
            return []
        return list(await asyncio.gather(*(self.probe(n, force=force) for n in self.nodes)))

    async def select_worker(
        self,
        *,
        required_tags: Sequence[str] = (),
        min_free_ram_mb: int = 0,
        min_free_disk_gb: float = 0.0,
        force: bool = False,
    ) -> WorkerSnapshot | None:
        """Pick the least-loaded healthy worker matching ``required_tags`` and headroom."""
        need_tags = {t.strip().lower() for t in required_tags if t and t.strip()}
        snaps = await self.all_statuses(force=force)
        candidates: list[tuple[tuple[float, float, int, str], WorkerSnapshot]] = []
        for s in snaps:
            if not s.healthy:
                continue
            if need_tags and not need_tags.issubset(s.tags):
                continue
            # Take max(reported active, local reservations) so bursty spawns don't collide.
            eff_active = max(s.active_runs, self._reserved.get(s.node.name, 0))
            if eff_active >= s.max_concurrent:
                continue
            if min_free_ram_mb and s.free_ram_mb and s.free_ram_mb < min_free_ram_mb:
                continue
            if min_free_disk_gb and s.free_disk_gb and s.free_disk_gb < min_free_disk_gb:
                continue
            slot_ratio = eff_active / max(1, s.max_concurrent)
            cpu_ratio = s.cpu_load_1m / max(1, s.cpu_count)
            score = (slot_ratio, cpu_ratio, -s.free_ram_mb, s.node.name)
            candidates.append((score, s))
        if not candidates:
            return None
        candidates.sort(key=lambda item: item[0])
        return candidates[0][1]

    async def stream_run(
        self, node: WorkerNodeConfig, payload: dict[str, Any]
    ) -> AsyncIterator[dict[str, Any]]:
        """POST ``/runs`` to ``node`` and yield decoded NDJSON envelope dicts."""
        timeout = httpx.Timeout(connect=10.0, read=None, write=30.0, pool=10.0)
        headers = {**self._auth_headers(node), "Accept": "application/x-ndjson"}
        async with (
            self._make_client(node, timeout=timeout) as client,
            client.stream("POST", "/runs", json=payload, headers=headers) as resp,
        ):
            if resp.status_code >= 400:
                body = (await resp.aread()).decode("utf-8", "replace")
                raise RuntimeError(
                    f"worker {node.name} rejected run: HTTP {resp.status_code} "
                    f"{diagnostic_text(body, 200)}"
                )
            async for line in resp.aiter_lines():
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                except ValueError:
                    yield {"ch": "stdout", "line": line}
                    continue
                if isinstance(obj, dict):
                    yield obj

    async def stop_run(self, node: WorkerNodeConfig, run_id: str) -> bool:
        """Best-effort ``DELETE /runs/{run_id}`` to kill a container on ``node``."""
        try:
            headers = self._auth_headers(node)
            async with self._make_client(node, timeout=15.0) as client:
                resp = await client.delete(f"/runs/{run_id}", headers=headers)
            return resp.status_code < 400
        except Exception as exc:
            log.warning(
                "worker_stop_run_failed",
                worker=node.name,
                run_id=run_id,
                error=diagnostic_text(str(exc), 160),
            )
            return False

    async def list_runs(self, node: WorkerNodeConfig) -> list[dict[str, str]]:
        try:
            headers = self._auth_headers(node)
            async with self._make_client(node, timeout=node.status_timeout_seconds) as client:
                resp = await client.get("/runs", headers=headers)
            if resp.status_code != 200:
                return []
            data = resp.json()
            runs = data.get("runs")
            return runs if isinstance(runs, list) else []
        except Exception as exc:
            log.warning(
                "worker_list_runs_failed",
                worker=node.name,
                error=diagnostic_text(str(exc), 160),
            )
            return []

    async def kill_orphans(self, known_run_ids: set[str]) -> int:
        """Kill any surviving containers on configured workers whose ``run_id`` is known."""
        if not self.nodes or not known_run_ids:
            return 0
        killed = 0
        for node in self.nodes:
            for item in await self.list_runs(node):
                rid = str(item.get("run_id") or "")
                if rid and rid in known_run_ids:
                    log.error("worker_orphan_killed", worker=node.name, run_id=rid)
                    if await self.stop_run(node, rid):
                        killed += 1
        return killed


def format_workers_table(snaps: list[WorkerSnapshot]) -> str:
    """Format worker pool status as a clean CLI table."""
    if not snaps:
        return "No workers configured (set WORKERS_FILE to configure remote/Docker workers)."
    headers = ["WORKER", "STATE", "SLOTS", "CPU LOAD", "FREE RAM", "FREE DISK", "TAGS"]
    rows: list[list[str]] = []
    for s in snaps:
        if s.healthy:
            state = "ok"
            slots = f"{s.active_runs}/{s.max_concurrent}"
            cpu = f"{s.cpu_load_1m:.2f} / {s.cpu_count}c"
            ram = f"{s.free_ram_mb / 1024:.1f}G" if s.total_ram_mb else "-"
            disk = f"{s.free_disk_gb:.1f}G"
        else:
            state = f"down ({s.error})"
            slots = cpu = ram = disk = "-"
        tags = ",".join(sorted(s.tags)) or "-"
        rows.append([s.node.name, state, slots, cpu, ram, disk, tags])
    all_rows = [headers, *rows]
    widths = [max(len(r[i]) for r in all_rows) for i in range(len(headers))]

    def fmt(r: list[str]) -> str:
        return "  ".join(r[i].ljust(widths[i]) for i in range(len(r)))

    sep = "  ".join("-" * w for w in widths)
    return "\n".join([fmt(headers), sep, *(fmt(r) for r in rows)])
