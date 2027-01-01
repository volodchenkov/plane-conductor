# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed — `pickup_issue` returns the root's sub-issues
- **`pickup_issue` (and `retrieve_work_item_by_identifier`) returns `sub_issues`** — every direct child of the root as `{role, id, name, updated_at}` — so an agent finds its own sub-issue and the upstream artifacts without a separate `list_sub_issues` / `find_artifact_by_label` call. It costs one more project issue listing per pickup.
- **Tool descriptions**: `post_review`, `post_changes` and `post_bug_report` no longer say that the sub-issue equals the spawn `issue_uuid` (the spawn issue is usually an upstream artifact); `read_artifact` says to read another role's artifact with `comments_limit=0`.

### Added — ephemeral Docker workers & load-aware worker pool
- **`plane-conductor-worker` HTTP daemon** (`worker.py`, `examples/plane-conductor-worker.service`, `examples/worker.env.example`): runs each agent inside a disposable container (`docker run --rm --init`) with zero per-project host preparation. Exposes bearer-authenticated `GET /status` (slots, CPU load, RAM, disk, tags), `GET /runs`, streaming NDJSON `POST /runs`, and `DELETE /runs/{run_id}`; supports shared git mirror / package caches, read-only OAuth auth bundles copied into ephemeral `$HOME`, and optional `sysbox-runc` for isolated Docker-in-Docker test stands.
- **Load-aware `WorkerPool`** (`worker_pool.py`, `WORKERS_FILE`, `WORKER_STATUS_TTL_SECONDS`, `examples/workers.yaml.example`): enforces HTTPS for non-loopback workers, picks the least-loaded eligible host by slot utilization → normalized CPU load → free RAM with in-flight burst reservations, and exposes live cluster load via `plane-conductor workers [--json]`.
- **Workspace `execution:` block** (`backend: host | worker`, `image`, `repo_url`, `git_ref`, `git_token_file`, `setup_cmd`, `setup_roles`, `tower_url`, `tower_token_file`, `worker_tags`, resource caps) plus universal [`docker/agent-base/`](docker/agent-base/) image and 5-minute quickstart in [`docs/workers.md`](docs/workers.md).

### Added — token usage tracking & Antigravity (`agy`) runtime
- **`agents[].runtime: agy`** (`AGY_BINARY`): runs roles with Antigravity (`agy --output-format stream-json --print <prompt>`) alongside `claude` and `codex`.
- **Subscription-friendly per-run token accounting** (`stream.py`, `store.py` schema v2 `run_usage` / `root_usage_sync`, `USAGE_RETENTION_DAYS=365`): tracks `input`, `output`, `cache_read`, `cache_write`, and `thinking` tokens plus model and run counts across Claude Code, Codex, and Antigravity without USD price tables.
- **Plane visibility & CLI**: appends runtime/model/token stats to each `announce_spawn` exit comment, maintains one single in-place updated root-issue summary comment (`usage_sync.py`, ignored by webhook loop guards), and adds `plane-conductor usage --by issue|agent|role|runtime|project [--workspace ...] [--since ...] [--until ...] [--json]`.

### Added — role key `1c`
- **`1c` is a pipeline role key** (`artifact:1c`, display «1C», a coder): the `1c-developer` of claude-sdlc-agents creates its sub-issue with `create_sub_issue(role='1c')` and posts CHANGES with `post_changes(target='1c')`. A workspace that runs the role adds `artifact:1c` to its `labels.artifacts` (`examples/conductor.d/sdlc.yaml`).

### Fixed — list_active_agents reads the conductor's state
- **`list_active_agents` lists running agents again.** Since #32 the conductor records runs in `conductor.db` (`runs` table) and no longer writes `.active/*.json` sentinels, so the tool, which read only the sentinels, always returned an empty list. It now returns the open runs (`starting` / `running`) from the database, read-only (`store.read_only_query`, `mode=ro`, works under `ProtectSystem=strict`; a cleanly stopped conductor, whose database a read-only reader cannot open, reads as no runs). Without `/proc` (macOS) `pid_alive` is whether the recorded PID exists. `pid_alive` is true only for a live process carrying the run's `CONDUCTOR_RUN_ID` (`recovery.marked_pids`), so a reused PID is not taken for the agent; `pid` stays the recorded one (the agent's children carry the marker too). The sentinel fields `sentinel_path` and `log_path` are gone: the run's log is found with `recent_runs(issue_prefix=...)`.
- **`recent_runs` takes the workspace slugs it splits log names with from the same `runs` table** (they came from the sentinels too, so hyphenated slugs were split at the first hyphen).
- The state database path is built in one place (`store.db_path`), and the MCP server resolves it through the conductor's `Settings`.

### Fixed — CI installs the locked dependencies
- **CI runs `uv sync --locked --extra dev`** instead of `pip install -e .[dev]`: it tests the versions in `uv.lock` and fails when the lock is out of date with `pyproject.toml`. `pip` resolved the newest `mcp` (2.4.1, which drops `title` from tool schemas) and the `tools/list` fixture test failed in CI while passing locally. `uv.lock` refreshed (`trustme` was missing). Dependabot moves from `pip` to `uv`, so its PRs update the lock.

### Fixed — recent_runs
- **`recent_runs` lists runs again.** The runner names logs with microseconds (`runner.log_path_for`, since #32) and the MCP parser accepted only whole seconds, so every run since then was skipped and the list showed only older logs. Both forms are parsed now and sorted together.

### Changed — dependencies
- **The pytest `<9.2` cap is lifted**: anyio 4.15 stopped importing the `CallSpec2` alias pytest 9.2 deprecates, so dev requires `anyio>=4.15`. Dependabot's python group (fastapi, pydantic, pydantic-settings, structlog, python-dotenv, pyyaml, pytest 9.2, pytest-asyncio, ruff, mypy) is applied with it.
- **mcp 2.3.0 → 2.4.1**, httpx 0.28.1 → 0.29.0, httpx2 → 2.18.3, typer → 0.30.2, types-pyyaml → 6.0.12.20261226; actions/checkout and actions/setup-python v6 → v7. mcp 2.4.1 drops the generated `title` annotations from tool input schemas; the `tools/list` fixtures are regenerated and the test compares schemas without `title` annotations (Python 3.15+ still resolves mcp 2.3.0, which emits them); the tools and their arguments are unchanged.
- **Dependabot groups its updates**: one PR per ecosystem and run.

### Changed — MCP servers over HTTP only (breaking)
- **`plane-conductor-tower` and `plane-conductor-mcp` serve streamable HTTP, stateless JSON, behind a bearer token** (`mcp_http.py`; ports 8771 / 8772 on 127.0.0.1, paths `/mcp/tower` / `/mcp/conductor`). The stdio mode (`mcp.run()`) is removed: a host must switch its MCP client entries in the same window as the release — see `docs/install.md` «MCP over HTTP».
- **The token comes from the file in `MCP_TOKEN_FILE`** (required, at least 32 characters; otherwise the process exits). Checked on every request, constant-time; the value is registered for redaction and never logged.
- **The tower resolves the workspace only from the `workspace` argument or the `X-Plane-Workspace` header**, else an error listing the known slugs. The `WORKSPACE_SLUG` of the process, the project-identifier prefix and the cwd are no longer read (the process is shared; `retrieve_work_item_by_identifier` now needs `workspace` too).
- **The tower registry refreshes itself** every `MCP_REGISTRY_REFRESH_SECONDS` (default 300); a workspace that failed to hydrate keeps its previous context, an empty result is never swapped in.

### Fixed — Codex runs start in a workspace folder
- **`codex exec --skip-git-repo-check`** when `agent_working_dir` is set: it may be a workspace folder holding several repositories, and Codex 0.180 refused to start there («Not inside a trusted directory»). The conductor's own cwd keeps Codex's check.
- **The run approves plane-tower's tools** (`-c mcp_servers.plane-tower.default_tools_approval_mode="approve"`): `codex exec` cannot ask, and an unapproved MCP call is cancelled. Other Codex sessions on the host are not affected. The `plane-tower` entry itself (URL, header helper) is the host's Codex configuration.

### Added — direct Codex runtime
- **`runtime: codex` takes a plugin role** (`prompt_role: sdlc-agents:react-developer`): the prompt is read from `agents/<name>.md` of the installed plugin version, the file `claude --agent` loads; a workspace that runs plugin roles needs no `prompts_dir` copy. A bare stem still reads `prompts_dir/<stem>.md`.
- **`agents[].runtime: codex`** runs the role with `codex exec` per the claude-sdlc-agents Codex contract (`Runtime: codex`, the plugin's `runtimes/codex.md`, a `Skills:` block resolved from `CLAUDE_INSTALLED_PLUGINS`); Tower counts as up once a call gets an answer from it; the CLI's own `turn.failed` / `error` text goes into the cause and alerts. New settings `CODEX_BINARY`, `CLAUDE_INSTALLED_PLUGINS`, `GIT_BINARY`.
- **`CODEX_WRITABLE_ROOTS` / `CODEX_ENV`** (JSON in the env file): extra writable roots and environment for `runtime: codex` runs — what the host's task tooling writes outside the checkout (task stand state, node version manager runtime dir) and e.g. `GIT_SSH_COMMAND` when the sandbox makes ssh refuse the system config. Run markers cannot be overridden; Claude runs are unaffected.

### Changed — run reliability (Claude and Codex runs)
- **A failed start is retried only when no write of the attempt is in doubt** — no handoff without a result, no `outcome_unknown`, no handoff already posted, no unresolved stream registration. Otherwise the run ends with `start_failed` carrying `in_doubt_tool_calls` / `registration_incomplete`. Applies to Claude runs too.
- **Stream gaps are recorded on the run as they happen** (a line over the size limit, a line that is not JSON, stdout not drained, a journal that cannot be replayed): the outcome and, after a crash, recovery report `registration_incomplete`; recovery's one alert per group aggregates every attempt. Applies to Claude runs too.
- **A clean exit after a posted handoff still alerts (`abnormal_exit`) when a later write is in doubt or the registration is incomplete.** Applies to Claude runs too.
- **The pickup comment uses the outcome's verdict**: never "done" when the run raised an alert. Applies to Claude runs too.
- **Agent text in run logs, alerts and the journal is redacted** (stderr, final message, CLI error texts; one shared rule with tower, which now also takes JSON-quoted and `Bearer` tokens and keeps plain words like "Token expired"). Applies to Claude runs too.
- **The agent's exit no longer waits for its pipes to close** (Python 3.11 `Process.wait()` did): a descendant holding stdout or stderr is handled by the group rules instead of the session timeout; the prompt is written to stdin without blocking the start watchdog. Applies to Claude runs too.
- **A handoff error tower never answered stays in doubt.** Every error tower returns now starts with `plane_error:`, `internal_error:` or `tower_error:` (`exceptions.TOWER_ERROR_PREFIXES`); an error result without one (a client-side timeout, a dropped connection) leaves the handoff counted in doubt instead of failed, so a start retry cannot post it twice. Applies to Claude runs too.
- **A terminated group gets SIGKILL 5 s after its first SIGTERM**, also when its leader exited earlier and a descendant ignores SIGTERM (it was a fresh 15 s cleanup timer). A helper command (the git probe) keeps its group registered for shutdown until its teardown, SIGKILL included, has finished, even when the caller is cancelled. Applies to Claude runs too.
- **Journal and log redaction**: `Basic` credentials (not only the scheme), values of credential-named fields (`X-API-KEY`, `password`, …) in any payload, labels such as `name` only kept on the event structure (not inside a tool's arguments), event labels in the run log; an `outcome_unknown` marker survives the redaction of its error text. Applies to Claude runs too.
- **A replay that raises no longer takes the emergency release**: the attempt ends normally with `registration_incomplete` and the journal stays for recovery; recovery reports a gap it saw even when SQLite failed to store the mark, and a parser crash there no longer stops recovery. A permanent stream gap is recorded only when one line both missed the journal and failed its live registration. Applies to Claude runs too.
- Index `handoffs(run_id, state)` for the per-attempt doubt counts (created on existing databases at start).

### Added — mobile coder roles
- Role keys `android`, `ios` (also `post_changes` targets) and `mobile-tests` (`artifact:android`, `artifact:ios`, `artifact:mobile-testing` — a workspace that runs the mobile roles needs the three labels), all from one role registry (`PIPELINE_ROLES`, `coder=True` marks a CHANGES target).

### Added — agent implementer
- **`agents[].implementer: claude | codex`** in `conductor.d/<workspace>.yaml` (default `claude`). `codex`
  adds `Implementer: codex` to the agent's spawn prompt; the agent then has Codex write its PLAN steps
  (claude-sdlc-agents agent-base §9.5 step 3b).

### Added — pipeline route
- **`pickup_issue` / `retrieve_work_item_by_identifier` return the root's route**: `root_uuid`,
  `route` (`bug` / `doc-only` / None — the root's one `pipeline:*` label, read from Plane on every
  call, not the boot cache) and `route_conflict`. Agents spawned on a sub-issue see the root's route.
- **`set_pipeline_route(root_uuid, route)`** sets or clears the route label of a root, idempotent;
  every other label stays. Default pipeline label `pipeline:bug`.
- `list_labels` follows pagination cursors.

### Changed — reliability (QSALE-55)
- **Tower errors have a text.** `TowerError` is now an MCP `ToolError`, and an always-on wrapper turns
  every other exception into `plane_error: op= status= path= body=` / `internal_error: op= Type: msg`
  (secrets redacted; a failed *write* adds `outcome_unknown`). `create_sub_issue` without a
  description no longer fails with Plane's `Invalid HTML passed`. `post_bug_report`'s back-link is
  best-effort.
- **Conductor reads the agent's `stream-json`** and keeps its state in one SQLite file
  (`STATE_DIR`). The webhook is a thin, durable receiver (Plane never redelivers a non-2xx answer);
  a Dispatcher resolves, claims, merges, defers and queues. One run per `(workspace, nickname, root
  issue)`; triggers from the same source run merge, others coalesce into exactly one rerun; a full
  host queues durably instead of dropping.
- **Start failure** (tower not connected / no tower call within a limit) is killed and retried, then
  one `start_failed` comment. **A run that ends without a handoff or a message to the initiator**
  gets one `no_handoff` comment (no auto-retry). A handoff whose webhook was lost is redelivered after
  5 minutes, then alerted. Alerts are idempotent (`external_id` + marker reconcile).
- A conductor **restart interrupts running agents**; survivors are killed on start (marked by
  `CONDUCTOR_RUN_ID`), the queue and accepted triggers survive, killed runs get a `conductor_restart`
  comment. `.active/` sentinels are no longer used.
- `PlaneClient`: bounded `Retry-After`, request deadline, `list_issue_comments_all`, `external_id`.
- `/health` reports the real package version.

### Added
- **`finalize_done`** MCP tool on tower — closes a finished task (plane-api.md
  §6.12): moves every direct sub-issue, then the root, to the `completed`-group
  state; refuses a non-root; idempotent; fails loudly if a sub-issue is still
  open after the pass.
- **Gate notifications to workbench**: a Plane gate (an initiator-addressed handoff comment) is
  written to a local spool by the webhook handler and delivered by a background sender to a
  workbench ingest (`WORKBENCH_NOTIFY_URL`, off by default; same host or another host over
  verified https). A workbench outage never affects Plane processing. See `docs/configuration.md`.
- **Workbench events carry `root_id` and a `handoff` kind**: the sender resolves the Plane root
  issue of the comment (parent lookup, cached; 404 → unbound, transient → retried) so workbench
  can route the event to the session topic that filed the task; role-to-role handoffs are sent as
  progress lines.
- The runner starts agents with `WORKBENCH_DRIVER=runner` and without `TMUX`.
- **`retrieve_work_item_by_identifier`** MCP tool on tower — resolves a
  human-readable identifier (`<PROJECT_IDENTIFIER>-<N>`, e.g. `COINEX-72`) to
  its full work-item record with UUID. Counterpart to `pickup_issue` for
  interactive use when the operator has only the canonical identifier (from a
  Plane browse URL or a comment) and no UUID. SDLC-pipeline agents continue
  to use `pickup_issue` — they receive UUIDs via the spawn prompt.
- `PlaneClient.retrieve_issue_by_sequence_id` — underlying lookup, walks
  `list_issues` and short-circuits on first match (Plane v1 silently ignores
  `?sequence_id=` as a query filter).
- `plane_api_key_file` / `webhook_secret_file` in workspace YAML: the
  credential is read from a file, so the YAML itself holds no values.
  `GET /health` reports `credential_sources` per workspace (`file` / `inline`).

### Security
- Credentials are `SecretStr`; config validation errors hide input values
  (`hide_input_in_errors`) and YAML syntax errors report the position only,
  so a malformed config no longer prints a key or secret into the journal.

## [0.1.0] — 2026-05-03

### Added
- FastAPI webhook receiver with HMAC-SHA256 signature verification (`POST /webhook`).
- `<mention-component>` UUID extraction inline in the webhook handler.
- Member → nickname → prompt-role resolution against a configurable agent roster.
- **Workflow config** (`conductor.yaml`) — declarative YAML describing agents,
  labels, optional states, and behaviour flags. Two ready-to-use example
  configs ship under `examples/`:
  - `sdlc-conductor.yaml` — full SDLC pipeline (10 roles)
  - `minimal-conductor.yaml` — single dev agent
- Async subprocess spawner (`Runner`) that runs `claude --agent <nickname> --print`
  per mention, pipes a short trigger prompt to stdin, and streams
  stdout/stderr to a per-run log file.
- **`announce_spawn`** — when enabled (default), the orchestrator posts a
  `picking up @nick` comment to the issue immediately on spawn and updates the
  same comment on exit. Gives instant feedback in Plane regardless of how slow
  the agent itself is to respond.
- Async Plane REST client (`PlaneClient`) — used by the setup tooling and
  the webhook handler for member lookup, comment create / update.
- CLI: `serve`, `setup`, `setup --states`, `setup --dry-run`, `verify`,
  `agents`, `--version`.
- Idempotent setup tooling that invites every configured agent and creates
  every configured label / state.
- Test suite (~80 tests + 7 e2e skipped without `PLANE_E2E=1`) covering
  webhook routing + HMAC, runner subprocess lifecycle (incl. timeout, dedup,
  capacity, process-group kill, sentinel-recovery, announce/update), Plane
  client, and config loading.
- GitHub Actions CI (lint + mypy + pytest matrix) and PyPI publish workflow.
- Example deployments: `setup/install.sh` (idempotent systemd installer),
  Dockerfile, docker-compose, nginx reverse proxy.

### Resilience
- **Dedup** — `(nickname, issue)` pairs cannot be spawned twice in parallel.
  Plane delivers webhooks at-least-once and a human can double-mention; without
  this guard, two agents would race to create the same artifact.
- **Capacity cap** — `MAX_CONCURRENT_SESSIONS` (default 5) rejects further
  spawns once that many are in flight.
- **Process-group control** — every subprocess runs in its own session
  (`start_new_session=True`); on timeout we `killpg(SIGTERM)` then SIGKILL the
  whole group, killing descendants of `claude` (MCP servers, helper procs).
- **Graceful shutdown** — `SHUTDOWN_GRACE_SECONDS` (default 30) lets in-flight
  agents finish on SIGTERM before SIGKILL. Tuned to stay under systemd's
  default `TimeoutStopSec=90`.
- **Restart recovery** — sentinel files in `logs/.active/` mark in-flight
  spawns. On startup the server scans them and posts a recovery comment to
  Plane for each, so the human sees "agent was running when conductor
  restarted; mention me again to continue."
- **503 on transient Plane errors** — webhook returns `503 Service Unavailable`
  when member lookup hits a 5xx / network error, so Plane retries the
  delivery instead of silently dropping the mention.

### Design notes
- No persistent state besides sentinel files in the log dir.
- Re-entry — distinguishing first-run / continuation / rework — is the
  agent's responsibility (its own prompt). The orchestrator just spawns,
  supervises, and surfaces the outcome.

[Unreleased]: https://github.com/volodchenkov/plane-conductor/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/volodchenkov/plane-conductor/releases/tag/v0.1.0
