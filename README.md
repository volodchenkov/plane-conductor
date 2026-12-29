# Plane Conductor

[![CI](https://github.com/volodchenkov/plane-conductor/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/volodchenkov/plane-conductor/actions/workflows/ci.yml)
[![python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)](pyproject.toml)
[![license](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![code style: ruff](https://img.shields.io/badge/code%20style-ruff-000000)](https://github.com/astral-sh/ruff)
[![types: mypy strict](https://img.shields.io/badge/types-mypy%20strict-blue)](pyproject.toml)

> **Self-hosted Agent OS for any task-tracker-driven workflow.**
> Plane as the tracker; Claude Code, Codex, or Antigravity (`agy`) as runtimes — run locally or across a pool of ephemeral Docker workers. SDLC pack and content/research patterns live in separate repos.

---

```mermaid
flowchart LR
    Human["💬 @dev implement the cart drawer<br/><i>(Plane comment)</i>"]
    Plane[Plane]
    Conductor["Plane<br/>Conductor"]
    Agent["claude / codex / agy<br/><i>(host subprocess or<br/>ephemeral Docker worker)</i>"]

    Human --> Plane
    Plane -->|webhook /<slug>/webhook<br/>HMAC-signed| Conductor
    Conductor -->|spawn / schedule| Agent
    Agent -.->|writes results<br/>back into the issue| Plane
    Conductor -->|"comment:<br/>@dev done · 3m12s · tokens<br/>+ root usage summary"| Plane
```

What it looks like once a mention lands:

```text
$ journalctl -u plane-conductor -f
… POST /qsale/webhook 200
… agent_spawned   workspace=qsale nickname=dev issue=6f042494 pid=500013
… (3m12s later)
… agent_exited    workspace=qsale nickname=dev exit_code=0 duration_s=192.4
```

Plane shows one comment that was posted at spawn and then *edited* on
exit:

> **`@dev` picking up.** Working on it — this comment will be updated when the agent finishes.
>
> *(3m12s later, edited:)*
>
> **`@dev` done.** Duration: 3m12s · Runtime: `claude` (`claude-opus-4-6`) · Tokens: 184.2k (in 1.4k · out 6.8k · cache read 168.0k · cache write 8.0k)

On the root issue, Plane Conductor also maintains **one single in-place summary comment** showing total tokens and run counts broken down by agent, runtime, and model — no comment spam.

---

## What it does

You drop a YAML per workspace into `conductor.d/`. Each file is
self-contained: Plane creds, project, secrets, plus the agent roster
for that workspace's workflow. Each agent maps a `<nickname>` to a
prompt role and runtime (`claude`, `codex`, or `agy`), and becomes a
bot account in Plane.

Mention `@<nickname>` in any issue comment — Plane sends a webhook to
`https://<host>/<workspace_slug>/webhook`. Plane Conductor verifies the
signature with that workspace's secret, resolves the mention, and
runs the agent either **directly on the host** or inside an
**ephemeral Docker container** scheduled onto the least-loaded server
in your worker pool (`plane-conductor-worker`). The agent's prompt
defines its behaviour; the orchestrator handles lifecycle, recovery,
handoff delivery, and token accounting back into Plane.

The roster is yours and the workflow is yours: 10 SDLC roles, 5
content roles, 3 research roles — whatever stages your team has. The
orchestrator itself is workflow-agnostic.

**Multi-workspace, single process** — one host serves N workspaces
(nginx-vhost style, one YAML per workspace). Run an SDLC team and a
content team on the same box without spinning up two services.

---

## Quick start

```bash
git clone https://github.com/volodchenkov/plane-conductor.git
cd plane-conductor
python -m venv .venv && source .venv/bin/activate
pip install -e .

# 1. Host-wide runtime knobs (port, log dir, capacity).
cp examples/runtime.env.example runtime.env

# 2. One self-contained YAML per workspace. Filename stem MUST match
#    the workspace_slug field inside.
mkdir -p conductor.d
cp examples/conductor.d/minimal.yaml conductor.d/myws.yaml
# Edit conductor.d/myws.yaml — fill plane_base_url, plane_api_key,
# project_id, initiator_uuid, webhook_secret (openssl rand -hex 32),
# email_domain, prompts_dir. chmod 600 (it has secrets).

export CONDUCTOR_DIR=$(pwd)/conductor.d

plane-conductor verify       # smoke check (all workspaces)
plane-conductor setup        # invite bots + create labels (all workspaces)
plane-conductor serve        # listens on :8000 by default
```

In Plane, configure the workspace's webhook to
`https://<your-host>/<workspace_slug>/webhook` with the same
`webhook_secret`. Mention an agent and the orchestrator picks it up.

Adding a second workspace? Drop another file into `conductor.d/`,
restart, point Plane's webhook for it at
`/<other-workspace-slug>/webhook`. No code changes.

For the full systemd-installer / Docker / tunnel walkthrough, see
[**docs/install.md**](docs/install.md). For every config knob, see
[**docs/configuration.md**](docs/configuration.md).

---

## What you get

- **Multi-runtime per agent role** — mix **Claude Code** (`claude`),
  **Codex** (`codex exec`), and **Antigravity** (`agy`) in the same
  workspace. Assign each role to the CLI/model that fits it best.
- **Ephemeral Docker workers & load-aware scheduling** — optionally set
  `execution.backend: worker` and attach any fresh Linux VM running
  `plane-conductor-worker` + Docker (zero per-project host prep).
  `WorkerPool` picks the least-loaded eligible server by slots, CPU
  load, and free RAM; containers clean up automatically with `--rm`.
  Check live cluster load with `plane-conductor workers`.
- **Built-in token accounting (subscription-friendly)** — parses
  `stream-json` usage from Claude, Codex, and Antigravity without
  needing USD price tables. Appends per-run token stats (`input`,
  `output`, `cache_read`, `cache_write`, `thinking`) to the pickup
  comment, maintains **one updatable total summary comment** on each
  root issue, and exposes `plane-conductor usage --by issue|agent|role|runtime|project`.
- **Webhook-driven, single-control-plane orchestrator.** No Redis, no
  external queue. Triggers, slots, runs, handoffs, alerts, and token
  usage live in one SQLite WAL file (`<LOG_DIR>/state/conductor.db`)
  for crash recovery; work artifacts live in Plane.
- **Built-in HTTP MCP servers** — ships stateless bearer-authenticated
  `plane-conductor-tower` (agent tools) and `plane-conductor-mcp`
  (operator tools) so both host agents and remote Docker containers
  talk to Plane cleanly.
- **Multi-workspace** — one process serves N workspaces (nginx-vhost
  style). One YAML per workspace in `conductor.d/`, one webhook URL
  per workspace, isolated HMAC secrets. Add a workspace by dropping a
  file; remove one by deleting it.
- **Two-tier config** — `runtime.env` for host-wide knobs (port, log
  dir, capacity, `WORKERS_FILE`); `conductor.d/<slug>.yaml` for each
  workspace's Plane creds + agents + labels + secrets + execution mode.
- **Idempotent setup tooling** — `plane-conductor setup` invites every
  configured bot account and creates every configured label / state.
  Use `--workspace <slug>` to scope, omit to run for all. Re-runs are safe.
- **Production-grade lifecycle & recovery** — process groups,
  SIGTERM → SIGKILL escalation on timeout, host-wide capacity cap,
  durable queue + dedup of same-issue races, handoff delivery watchdog,
  stream journal replay on restart, secret redaction, and graceful
  shutdown for systemd.
- **Type-checked, tested, lint-clean** — mypy strict, ruff, 700+ unit
  and integration tests, e2e gated by `PLANE_E2E=1`. CI runs the matrix
  on Python 3.11 / 3.12 / 3.13.

---

## Documentation

- [**docs/architecture.md**](docs/architecture.md) — how the pieces fit
  (Mermaid sequence + component diagrams, what runs where, what
  defends what failure mode).
- [**docs/why.md**](docs/why.md) — why this and not n8n / GitHub
  Actions / a 200-line FastAPI script. Honest comparison and "when not
  to use it".
- [**docs/install.md**](docs/install.md) — local + systemd + Docker,
  MCP over HTTP, webhook exposure (Cloudflare Tunnel / nginx).
- [**docs/workers.md**](docs/workers.md) — 5-minute quickstart to run
  agents in ephemeral Docker containers across one or more Linux
  servers with load-aware scheduling.
- [**docs/configuration.md**](docs/configuration.md) — every `.env`
  variable and every YAML field, with examples.
- [**CHANGELOG.md**](CHANGELOG.md) — release notes.
- [**CONTRIBUTING.md**](CONTRIBUTING.md) — dev setup, PR flow, lint
  commands.
- [**SECURITY.md**](SECURITY.md) — vulnerability reporting + hardening
  notes.
- [**docs/internals/**](docs/internals/) — bootstrap design artifacts
  (REQUIREMENTS / SPEC at v0.1). Useful for understanding the *why*
  behind decisions; not living docs.

---

## Status

`v0.1` — works end-to-end against a self-hosted Plane instance.
Production patterns are in place; the API surface (CLI, env vars, YAML
schema) may still evolve before `v1`. Pin a tag if you depend on it.

---

## License

[MIT](LICENSE) © 2026 Dmitry Volodchenkov
