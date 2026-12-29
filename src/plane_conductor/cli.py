"""Plane Conductor CLI — typer-based.

plane-conductor serve                       - start the multi-workspace server
plane-conductor setup [--workspace <slug>]  - bulk-create bots + labels (per workspace, or all)
plane-conductor verify [--workspace <slug>] - smoke check Plane connectivity & roster
plane-conductor agents [--workspace <slug>] - print configured agents
plane-conductor usage [--by issue|...]      - inspect token usage from conductor.db
plane-conductor workers [--json]            - show live status of configured plane-worker nodes
plane-conductor worker                      - start the plane-worker container daemon
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Annotated

import typer

from plane_conductor import __version__
from plane_conductor.conductor_config import WorkspaceConfig, load_workspaces
from plane_conductor.config import Settings
from plane_conductor.exceptions import ConfigError, PlaneConductorError
from plane_conductor.logging_config import configure_logging
from plane_conductor.usage_sync import (
    GroupBy,
    format_usage_table,
    parse_time_bound,
    query_usage,
)

app = typer.Typer(
    name="plane-conductor",
    help="Webhook orchestrator that turns Plane mentions into Claude Code agent runs.",
    add_completion=False,
    no_args_is_help=True,
)


def _load_settings() -> Settings:
    try:
        return Settings()
    except Exception as exc:
        raise ConfigError(str(exc)) from exc


def _load_workspaces(settings: Settings) -> dict[str, WorkspaceConfig]:
    try:
        return load_workspaces(settings.conductor_dir)
    except Exception as exc:
        raise ConfigError(
            f"failed to load workspaces from {settings.conductor_dir}: {exc}"
        ) from exc


def _resolve_workspaces(
    workspaces: dict[str, WorkspaceConfig],
    slug: str | None,
) -> list[WorkspaceConfig]:
    """If --workspace was passed, return just that one. Otherwise all."""
    if slug is None:
        return list(workspaces.values())
    if slug.lower() not in workspaces:
        raise ConfigError(
            f"workspace {slug!r} not found. Available: {sorted(workspaces) or '(none)'}"
        )
    return [workspaces[slug.lower()]]


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"plane-conductor {__version__}")
        raise typer.Exit()


@app.callback()
def _root(
    version: Annotated[
        bool,
        typer.Option(
            "--version",
            help="Print version and exit.",
            is_eager=True,
            callback=_version_callback,
        ),
    ] = False,
) -> None:
    pass


@app.command()
def serve(
    host: Annotated[str | None, typer.Option(help="Override WEBHOOK_HOST.")] = None,
    port: Annotated[int | None, typer.Option(help="Override WEBHOOK_PORT.")] = None,
) -> None:
    """Start the webhook server (uvicorn). Serves all workspaces in conductor.d/."""
    import uvicorn

    settings = _load_settings()
    workspaces = _load_workspaces(settings)
    configure_logging(level=settings.log_level, fmt=settings.log_format)

    from plane_conductor.server import create_app

    app_obj = create_app(settings, workspaces)
    uvicorn.run(
        app_obj,
        host=host or settings.webhook_host,
        port=port or settings.webhook_port,
        log_config=None,
    )


@app.command()
def setup(
    workspace: Annotated[
        str | None,
        typer.Option("--workspace", help="Run for one workspace slug. Omit = run for all."),
    ] = None,
    states: Annotated[
        bool,
        typer.Option(
            "--states/--no-states",
            help="Also create the optional project states declared in the config.",
        ),
    ] = False,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Print actions without making changes."),
    ] = False,
) -> None:
    """Bulk-create configured bots + labels (+ optional states). Idempotent."""
    settings = _load_settings()
    workspaces = _load_workspaces(settings)
    configure_logging(level=settings.log_level, fmt=settings.log_format)

    from plane_conductor.setup.plane.runner import run_setup

    selected = _resolve_workspaces(workspaces, workspace)
    rc_total = 0
    for ws in selected:
        if len(selected) > 1:
            typer.echo(f"\n=== workspace: {ws.workspace_slug} ===")
        rc = asyncio.run(run_setup(ws, create_states=states, dry_run=dry_run))
        rc_total |= rc
    raise typer.Exit(code=rc_total)


@app.command()
def verify(
    workspace: Annotated[
        str | None,
        typer.Option("--workspace", help="Verify one workspace slug. Omit = verify all."),
    ] = None,
) -> None:
    """Smoke check: Plane connectivity, configured agents, label inventory."""
    settings = _load_settings()
    workspaces = _load_workspaces(settings)
    configure_logging(level=settings.log_level, fmt=settings.log_format)

    from plane_conductor.setup.plane.verify import run_verify

    selected = _resolve_workspaces(workspaces, workspace)
    rc_total = 0
    for ws in selected:
        if len(selected) > 1:
            typer.echo(f"\n=== workspace: {ws.workspace_slug} ===")
        rc = asyncio.run(run_verify(ws))
        rc_total |= rc
    raise typer.Exit(code=rc_total)


@app.command(name="agents")
def agents(
    workspace: Annotated[
        str | None, typer.Option("--workspace", help="Show one workspace's agents. Omit = all.")
    ] = None,
) -> None:
    """Print the configured nickname → prompt-role mapping."""
    settings = _load_settings()
    workspaces = _load_workspaces(settings)
    selected = _resolve_workspaces(workspaces, workspace)
    for ws in selected:
        if len(selected) > 1:
            typer.echo(f"\n[{ws.workspace_slug}]")
        width = max((len(a.nickname) for a in ws.agents), default=0)
        for agent in ws.agents:
            typer.echo(f"  {agent.nickname:<{width}}  →  {agent.prompt_role}")


_VALID_GROUP_BY: dict[str, GroupBy] = {
    "issue": "issue",
    "role": "role",
    "runtime": "runtime",
    "project": "project",
    "agent": "agent",
}


@app.command(name="usage")
def usage(
    by: Annotated[
        str,
        typer.Option(
            "--by",
            help="Group usage by: issue | role | runtime | project | agent.",
        ),
    ] = "issue",
    workspace: Annotated[
        str | None,
        typer.Option("--workspace", help="Filter to one workspace slug."),
    ] = None,
    since: Annotated[
        str | None,
        typer.Option(
            "--since", help="Lower bound: relative (24h, 7d, 4w) or ISO date (YYYY-MM-DD)."
        ),
    ] = None,
    until: Annotated[
        str | None,
        typer.Option("--until", help="Upper bound: relative or ISO date (YYYY-MM-DD)."),
    ] = None,
    limit: Annotated[
        int,
        typer.Option("--limit", min=1, help="Max rows to display."),
    ] = 50,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Output raw JSON instead of a table."),
    ] = False,
) -> None:
    """Show token usage and run counts recorded in conductor.db."""
    group = _VALID_GROUP_BY.get(by.strip().lower())
    if group is None:
        raise ConfigError(f"--by must be one of {', '.join(_VALID_GROUP_BY)}; got {by!r}")
    settings = _load_settings()
    now = time.time()
    try:
        since_ts = parse_time_bound(since, now=now) if since else None
        until_ts = parse_time_bound(until, now=now) if until else None
    except ValueError as exc:
        raise ConfigError(str(exc)) from exc
    rows = query_usage(
        settings.state_dir / "conductor.db",
        group_by=group,
        workspace=workspace,
        since=since_ts,
        until=until_ts,
        limit=limit,
    )
    if as_json:
        typer.echo(json.dumps(rows, indent=2, ensure_ascii=False))
    else:
        typer.echo(format_usage_table(rows, group_by=group))


@app.command(name="workers")
def workers_cmd(
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Output raw JSON instead of a table."),
    ] = False,
) -> None:
    """Show live load and slot availability of all configured plane-worker servers."""
    from plane_conductor.worker_pool import WorkerPool, format_workers_table, load_workers

    settings = _load_settings()
    if settings.workers_file is None:
        if as_json:
            typer.echo("[]")
        else:
            typer.echo("No workers configured (set WORKERS_FILE in runtime.env).")
        return
    try:
        nodes = load_workers(settings.workers_file)
    except Exception as exc:
        raise ConfigError(f"failed to load workers from {settings.workers_file}: {exc}") from exc
    pool = WorkerPool(nodes)
    snaps = asyncio.run(pool.all_statuses(force=True))
    if as_json:
        payload = [
            {
                "name": s.node.name,
                "url": s.node.url,
                "healthy": s.healthy,
                "error": s.error or None,
                "active_runs": s.active_runs,
                "max_concurrent": s.max_concurrent,
                "available_slots": s.available_slots,
                "cpu_load_1m": s.cpu_load_1m,
                "cpu_count": s.cpu_count,
                "free_ram_mb": s.free_ram_mb,
                "total_ram_mb": s.total_ram_mb,
                "free_disk_gb": s.free_disk_gb,
                "tags": sorted(s.tags),
            }
            for s in snaps
        ]
        typer.echo(json.dumps(payload, indent=2, ensure_ascii=False))
    else:
        typer.echo(format_workers_table(snaps))


@app.command(name="worker")
def worker_cmd() -> None:
    """Start the plane-worker HTTP container daemon on this server."""
    from plane_conductor.worker import main as worker_main

    worker_main()


def main() -> None:
    try:
        app()
    except PlaneConductorError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=2) from exc


if __name__ == "__main__":
    main()
