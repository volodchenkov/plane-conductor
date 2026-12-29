# Configuration

Plane Conductor has **two** configuration sources, on purpose:

| Where | What goes there | Loaded by |
|---|---|---|
| `runtime.env` (or shell env) | Host-wide runtime: bind host/port, log dir, capacity caps, timeouts, claude binary. | `Settings` (pydantic-settings) |
| `conductor.d/<slug>.yaml` (one file per workspace) | Per-workspace: Plane creds, project, prompts dir, agents, labels, states, behaviour, secrets. | `WorkspaceConfig` (pydantic) |

The split keeps host knobs separate from workspace shape. Adding an AIST
workspace alongside qsale is just a new file in `conductor.d/`; it does not
touch the runtime env. Rotating an API key changes one file. Renaming an
agent changes one file.

---

## `runtime.env` — host-wide settings

Loaded from (in order, last wins):

1. `/etc/plane-conductor/runtime.env` (system-wide, written by `install.sh`)
2. `/etc/plane-conductor/.env` (legacy filename — still honoured, optional)
3. `./runtime.env` next to the cwd `plane-conductor` is invoked from
4. `./.env` (cwd, last-resort fallback)
5. Process environment variables (override everything)

Full template lives at [`examples/runtime.env.example`](../examples/runtime.env.example).

### Webhook server

| Var | Default | Purpose |
|---|---|---|
| `WEBHOOK_HOST` | `0.0.0.0` | Bind address. |
| `WEBHOOK_PORT` | `8000` | Bind port. |

### Workspace configs location

| Var | Default | Purpose |
|---|---|---|
| `CONDUCTOR_DIR` | `/etc/plane-conductor/conductor.d` | Directory of per-workspace YAML configs. One file per workspace, named `<slug>.yaml`. |

### Agent invocation

| Var | Default | Purpose |
|---|---|---|
| `CODEX_BINARY` | `codex` | Codex CLI executable for roles with `runtime: codex`. |
| `AGY_BINARY` | `agy` | Antigravity CLI executable for roles with `runtime: agy`. |
| `GIT_BINARY` | `git` | git used to find the git dir of a `runtime: codex` role's checkout, which its sandbox must be able to write. |
| `CODEX_WRITABLE_ROOTS` | `[]` | JSON list of absolute paths a `runtime: codex` run may write besides its cwd and git dir — what the host's task tooling writes outside the checkout (e.g. a task-stand state dir, the node version manager's runtime dir). When the git dir or these roots give a non-empty list, it replaces any `writable_roots` in the service user's Codex config. |
| `CODEX_ENV` | `{}` | JSON object of variables added to a `runtime: codex` run's environment, e.g. `{"GIT_SSH_COMMAND": "ssh -F /home/<user>/.ssh/config"}` when the sandbox shows root-owned system ssh config as foreign and ssh refuses it. Cannot set `CONDUCTOR_RUN_ID`, `WORKSPACE_SLUG`, `WORKBENCH_DRIVER`, `TMUX`, `CODEX_ENV`, `CODEX_WRITABLE_ROOTS` (any case). Not for credentials: values are neither masked nor redacted from run logs. In the env file wrap the JSON in single quotes, without backslashes or `$`. |
| `CLAUDE_INSTALLED_PLUGINS` | `~/.claude/plugins/installed_plugins.json` | Claude Code's installed-plugins index of the service user. Roles with `runtime: codex` get the Codex overrides and their skill paths from the plugins it lists. |
| `CLAUDE_BINARY` | `claude` | Path to the `claude` CLI binary. Use absolute path if it isn't on the service user's `PATH`. Each workspace's `prompts_dir` and `agent_working_dir` come from its own YAML. |
| `WORKERS_FILE` | _(none)_ | Optional YAML listing `plane-worker` servers for workspaces with `execution.backend: worker`. See [`workers.md`](workers.md). |
| `WORKER_STATUS_TTL_SECONDS` | `5.0` | Cache TTL for `GET /status` load probes across configured workers. |

### Operations

| Var | Default | Purpose |
|---|---|---|
| `LOG_DIR` | `./logs` | Where per-run agent log files live. Shared across workspaces; filenames carry the workspace slug. |
| `LOG_LEVEL` | `INFO` | `DEBUG` / `INFO` / `WARNING` / `ERROR` / `CRITICAL`. |
| `LOG_FORMAT` | `pretty` | `pretty` (console renderer with colours) or `json` (one JSON object per line). |
| `MAX_CONCURRENT_SESSIONS` | `5` | **Host-wide** cap on simultaneously-running agents (across ALL workspaces). N+1th spawn is rejected with `CapacityFullError`. |
| `SESSION_TIMEOUT_SECONDS` | `3600` | Per-agent timeout. After that the supervisor kills the whole process group (SIGTERM, then SIGKILL after 5s). |
| `SHUTDOWN_GRACE_SECONDS` | `30` | On `systemctl stop`, how long to wait for in-flight agents to finish before SIGKILL. Keep below systemd's `TimeoutStopSec` (default 90s). |

### Reliability state (durable queue, handoff watcher, alerts)

Conductor keeps its operational state in one SQLite (WAL) file and guards it with a `flock`:
a second conductor on the same `STATE_DIR` refuses to start. Every retry and limit is
configurable; "N times" counts **retries after the first attempt**.

| Var | Default | Purpose |
|---|---|---|
| `STATE_DIR` | `<LOG_DIR>/state` | `conductor.db`, `conductor.lock` and `streams/<run>.ndjson` (the agent stream, journalled before parsing; credentials are redacted from free text, everything replay reads is kept as received). Must be writable under the unit sandbox (`LOG_DIR` already is). Mode `0700`. |
| `START_RETRIES` / `START_RETRY_BACKOFF_SECONDS` | `3` / `[5,15,45]` | A run that never reaches tower is restarted this many times with this backoff, then one `start_failed` comment to the initiator. |
| `START_NO_TOWER_TIMEOUT_SECONDS` | `180` | A start that reaches no tower call within this time is killed and treated as a failed start. |
| `HANDOFF_ACK_SECONDS` / `HANDOFF_RETRY_INTERVAL_SECONDS` / `HANDOFF_MAX_RETRIES` | `300` / `300` / `3` | A handoff addressed to an agent that no trigger covers after the first value is redelivered; after the retries, one `handoff_undelivered` alert. Handoffs to the initiator (gates) are never watched. |
| `QUEUE_MAX_AGE_SECONDS` | `5400` | A trigger waiting (queued / deferred) longer expires with one `queue_timeout` alert. Must exceed `SESSION_TIMEOUT_SECONDS`. |
| `SOURCE_WAIT_SECONDS` | `10` | How long a trigger waits for the tool result that identifies its source run before it is treated as foreign. |
| `READER_DRAIN_SECONDS` | `10` | Bound on waiting for the agent's stdout to hit EOF after the process group is gone. |
| `ALERT_MAX_ATTEMPTS` | `20` | Publish attempts (backoff 30 s → 300 s) before an alert is dropped with an ERROR. |
| `RETRY_AFTER_MAX_SECONDS` / `RETRY_TOTAL_MAX_SECONDS` / `REQUEST_DEADLINE_SECONDS` | `30` / `60` / `90` | Bounds on Plane `429 Retry-After` handling and on one request's wall-clock time. |
| `STATE_RETENTION_DAYS` / `DEDUPE_RETENTION_DAYS` / `USAGE_RETENTION_DAYS` | `14` / `365` / `365` | Retention of finished rows; triggers and per-run token usage (`run_usage`) are kept longest. |

Alerts are ordinary Plane comments that start with an initiator mention and end with a
`conductor-alert:<key>` marker; one cause gives one comment.

### Gate notifications to workbench (optional)

A Plane *gate* — a comment written by tower's `request_handoff(target_role='initiator', …)` — is
forwarded to a [workbench](https://github.com/volodchenkov/workbench) instance, which posts it to
Telegram. Off unless `WORKBENCH_NOTIFY_URL` is set. The workbench may run on the same host or on
another one. A workbench problem never fails or delays a Plane webhook: the event is written to a
local spool first and delivered by a background task (at-least-once; workbench dedupes on the Plane
comment id).

| Var | Default | Purpose |
|---|---|---|
| `WORKBENCH_NOTIFY_URL` | _(empty = off)_ | Base URL of the ingest, e.g. `http://127.0.0.1:8780` (same host) or `https://<ingest host>` (other host). Plain `http` is accepted only for a loopback **literal** (`127.0.0.0/8`, `::1`; `localhost` is a name and needs https). Anything else is logged as a config error and notifications stay off; the conductor still starts. Redirects are never followed. |
| `WORKBENCH_NOTIFY_TOKEN_FILE` | _(none)_ | File holding the ingest bearer. Re-read on every send, so a rotated token needs no restart. Never logged. |
| `WORKBENCH_NOTIFY_CA_FILE` | _(system store)_ | Private CA bundle for the workbench certificate. The certificate is always verified; verification cannot be turned off. |
| `WORKBENCH_NOTIFY_TIMEOUT` / `…_CONNECT_TIMEOUT` | `3` / `2` | Seconds, total and connect, per call. |
| `WORKBENCH_NOTIFY_SPOOL_DIR` | `<LOG_DIR>/workbench-notify-spool` | Failure spool; must be writable under the unit sandbox. |
| `WORKBENCH_NOTIFY_SPOOL_MAX` / `…_MAX_AGE` | `200` / `86400` | Bound by file count and by age in seconds; the oldest are dropped with an error log. |

Delivery rules: `202` deletes the file; `400`/`413` (the body is wrong) delete it without retry; every
other answer (`401`, `403`, `404`, `429`, `5xx`, TLS/DNS/connection errors, timeouts) **keeps** it — an
operator fixes those. Retries back off from 30 s to a 5 min cap with jitter, one attempt per cycle
whatever the spool size. Rotating the token on the workbench side makes the conductor see `401` and
keep its spool until the new token file is laid on the conductor host.

**Events and the session topic.** Two kinds are sent: `gate` (a handoff addressed to the initiator)
and `handoff` (a handoff whose first mention is another member; a short progress line). Both carry
`root_id`, the Plane root issue UUID: the sender looks the issue up in Plane (a sub-issue resolves
to its parent) just before delivery, never inside the webhook handler, and caches the answer.
Workbench uses it to put the event into the topic of the session that filed the task. A `404` on
the lookup (issue deleted) sends the event without `root_id`; any other lookup failure (5xx,
timeout of 15 s, `401`/`403`/`429`) keeps the spool file and retries with the same back-off.
Spool files written by an older conductor (plain body, no lookup context) are still delivered.

Independently of this setting, the runner starts agents with `WORKBENCH_DRIVER=runner` and without
`TMUX`, so workbench's terminal hooks ignore the conductor's own `claude -p` runs.

---

## `conductor.d/<slug>.yaml` — per-workspace config

One self-contained YAML per workspace. The filename stem **must equal**
`workspace_slug` (the loader rejects mismatches).

The shape is enforced by pydantic with `extra="forbid"` — typos fail loudly.

Ready-to-edit starters:
- [`examples/conductor.d/sdlc.yaml`](../examples/conductor.d/sdlc.yaml) —
  full SDLC pipeline (10 roles)
- [`examples/conductor.d/minimal.yaml`](../examples/conductor.d/minimal.yaml) —
  single dev agent
- [`examples/conductor.d/content.yaml`](../examples/conductor.d/content.yaml) —
  editorial pipeline (briefer → researcher → drafter → editor → SEO → fact-checker → publisher)

> **Important:** these files hold secrets (API key, webhook secret). Treat
> them like `.env`: chmod 640 (root:<service-group>), do **not** commit your edited copies. The
> versions in `examples/` are templates with placeholder credentials.

```yaml
# --- identity / Plane connection (required) ---
workspace_slug: qsale            # MUST match the filename stem
plane_base_url: https://plane.example.io
plane_api_key: plane_api_xxxxxxxxxxxxxxxxxxxxxxxx
project_id: 00000000-0000-0000-0000-000000000000
initiator_uuid: 00000000-0000-0000-0000-000000000099

# --- webhook (required) ---
webhook_secret: replace-me-with-openssl-rand-hex-32
webhook_signature_header: X-Plane-Signature   # optional, default shown

# --- agent invocation (required) ---
email_domain: example.io
prompts_dir: /home/you/Projects/yourproject/.claude/agents
agent_working_dir: /home/you/Projects/yourproject   # optional, defaults to cwd

# --- workflow (agents required, labels/states optional) ---
agents:
  - nickname: castor
    prompt_role: business-analyst
    display_name: Castor — BA

labels:
  artifacts: []
  roles: []

states: []

# --- behaviour (optional) ---
announce_spawn: true
allowed_nicknames: []      # empty = allow all configured agents
```

### Top-level fields

| Field | Required | Notes |
|---|---|---|
| `workspace_slug` | yes | Lowercase. Filename stem must equal this. Path segment of the webhook URL: `POST /<workspace_slug>/webhook`. |
| `plane_base_url` | yes | Plane base URL (cloud or self-hosted). Trailing slash stripped. |
| `plane_api_key` | yes¹ | Plane API token from Profile → Workspace settings → API tokens. |
| `plane_api_key_file` | yes¹ | Path to a file holding the token, instead of `plane_api_key`. Relative paths are taken from the YAML's directory; surrounding whitespace is stripped. |
| `project_id` | yes | Project UUID inside the workspace. |
| `initiator_uuid` | yes | Your Plane member UUID. Mentions of this UUID are silently ignored — we don't trigger you as an agent. |
| `webhook_secret` | yes¹ | Per-workspace HMAC secret. Generate with `openssl rand -hex 32`. Must match the secret in Plane → Webhooks for this workspace. |
| `webhook_secret_file` | yes¹ | Path to a file holding the secret, instead of `webhook_secret`. Same checks as the inline value. |
| `webhook_signature_header` | no | Default `X-Plane-Signature`. Adjust if your Plane build uses a different header. |
| `email_domain` | yes | Bot email domain. `setup` invites `<nickname>@<email_domain>`. |
| `prompts_dir` | yes | Absolute path to your Claude Code agent prompt files (`<role>.md`). |
| `agent_working_dir` | no | Working directory passed to the agent CLI. Defaults to the orchestrator's cwd. Usually your project root. |
| `agents` | yes | At least one entry. See below. |
| `labels` | no | `{artifacts: [...], roles: [...]}`. Each label is `{name, color?, description?}`. |

¹ Exactly one of `<name>` and `<name>_file` per credential. The file form keeps
the YAML value-free: the host lays the files out at start (for example from a
vault into a `RuntimeDirectory`) and the YAML can live in git. Validation and
YAML syntax errors never print credential values; `GET /health` reports
`credential_sources` (`file` / `inline` per workspace), never the values.
| `states` | no | List of `{name, group, color?}`. `group` ∈ `backlog`/`unstarted`/`started`/`completed`/`cancelled`. |
| `announce_spawn` | no | Default `true`. Posts a 'Picking up @nick…' comment on spawn and edits it on exit. |
| `allowed_nicknames` | no | Allow-list of nicknames. Empty = allow all configured agents. Use to gate access during testing. |

### `agents`

Each entry:

```yaml
agents:
  - nickname: castor             # email local-part = mention name (lowercased)
    prompt_role: business-analyst # filename stem in PROMPTS_DIR (→ business-analyst.md)
    display_name: Castor — BA    # optional, used by `setup` for the bot's Plane display
```

When a Plane mention resolves to email `castor@<email_domain>` and there's an
`agents` entry with `nickname: castor`, the orchestrator runs:

```bash
claude --agent business-analyst --print
```

…with the trigger prompt fed via stdin and `<prompt_role>.md` (here:
`business-analyst.md`) being read by Claude Code from `prompts_dir`.

Nicknames must be unique within the file (case-insensitive — lowercased on
load). Unknown YAML keys are rejected.

#### Direct Codex runtime

For a pilot, opt in one role in the workspace YAML:

```yaml
agents:
  - nickname: beck
    prompt_role: react-developer
    runtime: codex
    # model: <model ID available to the Codex account>
```

`prompt_role` is a stem in `prompts_dir` or `<plugin>:<name>` as `claude --agent` takes it
(`sdlc-agents:react-developer` reads `agents/react-developer.md` of the installed version from
`CLAUDE_INSTALLED_PLUGINS`). Conductor reads that file, strips the Claude frontmatter,
and passes the role and issue context to `codex exec --sandbox workspace-write --json`.
Two sandbox overrides go with it: `sandbox_workspace_write.network_access=true`
(dependency installs and the task stand's docker socket — the same reach the Claude
runtime has on the host) and the repository's git common dir as a writable root
(workspace-write keeps `.git` read-only, so `git worktree add` and `git commit` would fail),
followed by `CODEX_WRITABLE_ROOTS`; `CODEX_ENV` is added to the run's environment (never to the
git-dir probe's).
Narrowing both — docker to the task's compose project, writes to the task worktree — is a
separate task for both runtimes.
The prompt follows the claude-sdlc-agents Codex runtime contract (`runtimes/codex.md`,
plugin 0.7.8+):

- the trigger carries the line `Runtime: codex`;
- the plugin's `runtimes/codex.md` follows the role body;
- a `Skills:` block lists `<name>: <absolute path to SKILL.md>` for `agent-base`,
  `plane-operations`, `artifact-templates`, `step-execution-discipline`,
  `code-review-discipline` and the role's `skills_extra`.

Plugins and skills come from `CLAUDE_INSTALLED_PLUGINS`: each entry's `installPath`
(the installed version), skills at `<installPath>/skills/<name>/SKILL.md`. A
project- or local-scope install counts only when its `projectPath` is the workspace's
`agent_working_dir` or an ancestor of it, and then wins over the user-scope install.
The role's `skills_extra` is read from the fenced ```` ```yaml ```` declaration in its
prompt file; an item ending in `(optional)` is optional. A declaration that is not
valid YAML is a start failure. The
`sdlc-agents` plugin wins a skill-name collision; any other collision leaves the
skill unresolved. An unresolved skill is left out of the block (the agent reports it
as unavailable), logged as `codex_skill_unresolved` and listed in the run log. When
the index, the `sdlc-agents` install or its `runtimes/codex.md` cannot be read, the
run does not start: it is a start failure (`start_failed` alert after the retries).
The optional `model` field overrides the selected CLI's model. Without it, each
CLI uses its usual model configuration. Existing roles continue to use Claude.
`implementer: codex` still means Claude invokes Codex for PLAN steps and cannot
be combined with `runtime: codex`.

Before enabling the role:

- Set `agent_working_dir` to the trusted project checkout and ensure the service
  user can use Codex and create or reuse the role's task worktree there.
- Configure the `plane-tower` MCP server in that user's Codex configuration as an
  HTTP server (`http://127.0.0.1:8771/mcp/tower`, bearer token from
  `/run/plane-mcp-tower/token`, header `X-Plane-Workspace` from the run's `WORKSPACE_SLUG` — Codex's `env_http_headers` [unverified: not tried here], else every call names `workspace=`; see
  [MCP over HTTP](install.md#mcp-over-http)) and
  verify access under the Conductor service account. Claude's frontmatter
  tool list is not a Codex permission policy.
- Install the stand's managed Codex policy and make the project's verification
  commands available. A project that requires Docker or a separate task stand
  still needs a verification path usable from this runtime.

Codex Tower calls and results go through the same handoff journal and replay as
Claude. The role should call Tower early so the runner can verify startup: Tower
counts as up once a call gets an answer from it, including a tool error such as a
rejected argument. A first Tower call that gets no answer (connect, auth or MCP
startup error) or never completes within `START_NO_TOWER_TIMEOUT_SECONDS` is a
start failure, like a Claude run whose `plane-tower` server did not connect; the
alert's cause carries the call's error text. A Codex `turn.failed` or `error`
event (model, auth, quota) is written to the run log and added to the start-failure
cause; after Tower answered, it is the `agent_error` fact of a `no_handoff` or
`abnormal_exit` alert.
A start failure is not retried while a write of that attempt is in doubt (a handoff
that started but has no result, or a stream journal that never registered cleanly):
the run ends with the `start_failed` alert and `in_doubt_tool_calls` /
`registration_incomplete` instead.

### `labels`

Two conventional groups, both optional:

- **`artifacts:`** — one label per agent output type. Use them to mark
  sub-issues by what they contain (a SPEC, a backend plan, a UX test report,
  etc.), so agents can find each other's work.
- **`roles:`** — reserve. Useful when one agent comments inside another
  agent's sub-issue and wants to mark *whose voice* it is.

```yaml
labels:
  artifacts:
    - { name: "artifact:spec", color: "#3b82f6" }
    - { name: "artifact:backend", color: "#10b981", description: "Backend plan + CHANGES" }
```

`plane-conductor setup` creates whichever labels don't exist yet. Already-existing
labels are skipped silently (idempotent).

### `states`

Optional decorative project states (only created when you pass `--states` to
`setup`). Plane's stock states (Backlog, Todo, In Progress, Done, Cancelled)
are always present — this is for adding extras like Review or Blocked.

```yaml
states:
  - { name: Review, group: started, color: "#f59e0b" }
  - { name: Blocked, group: unstarted, color: "#ef4444" }
```

### `announce_spawn`

When `true` (default), the orchestrator posts an `<code>@nick</code>
picking up. Working on it…` comment to the issue the moment a
subprocess starts, and **updates that same comment** when the agent
exits (`done. Duration: 3m12s` or `exited 1. Duration: 0m04s`).

Why you want it on:

- **Instant feedback in Plane** — no "did anything happen?" pause while
  the agent thinks.
- **Surface signal independent of agent behaviour** — if the agent
  itself is slow / has a bug / never speaks, the human still sees
  *something happened*.
- **One comment per run, not three** — the announce comment doubles as
  the failure note (it gets edited to the error summary).

Set to `false` only if you specifically want the issue thread to look
"silent until the agent itself speaks".

---

## Two-workspace example

Directory layout on the host:

```text
/etc/plane-conductor/
  runtime.env                       # 640, root:<your-group>
  conductor.d/
    qsale.yaml                      # 600 — holds qsale Plane API key + secret
    aist.yaml                       # 600 — holds aist Plane API key + secret
```

`runtime.env`:

```bash
WEBHOOK_HOST=0.0.0.0
WEBHOOK_PORT=8000
CONDUCTOR_DIR=/etc/plane-conductor/conductor.d
LOG_DIR=/var/log/plane-conductor
MAX_CONCURRENT_SESSIONS=5
```

`conductor.d/qsale.yaml` (excerpted):

```yaml
workspace_slug: qsale
plane_base_url: https://plane.example.io
plane_api_key: plane_api_qsale_xxx
project_id: 11111111-...
initiator_uuid: 99999999-...
webhook_secret: <hex-32-bytes>
email_domain: example.io
prompts_dir: /home/you/Projects/qsale/.claude/agents
agents:
  - { nickname: castor, prompt_role: business-analyst }
  - { nickname: rinzler, prompt_role: python-developer }
  # ...
```

`conductor.d/aist.yaml` (excerpted):

```yaml
workspace_slug: aist
plane_base_url: https://plane.example.io
plane_api_key: plane_api_aist_xxx     # different API key
project_id: 22222222-...                # different project
initiator_uuid: 99999999-...
webhook_secret: <hex-32-bytes>          # different secret
email_domain: example.io
prompts_dir: /home/you/Projects/aist/.claude/agents
agents:
  - { nickname: brief, prompt_role: content-briefer }
  - { nickname: scribe, prompt_role: drafter }
```

In Plane, configure two webhooks:

- qsale workspace → `https://your-host/qsale/webhook` (secret = qsale's webhook_secret)
- aist workspace → `https://your-host/aist/webhook` (secret = aist's webhook_secret)

One process serves both. `MAX_CONCURRENT_SESSIONS` is the host-wide cap.

---

## Where the orchestrator looks at startup

```text
/etc/plane-conductor/runtime.env  ← system runtime config (loaded first)
/etc/plane-conductor/.env         ← legacy filename, still honoured
./runtime.env                     ← cwd runtime config (overrides)
./.env                            ← cwd fallback
process env                       ← overrides everything

$CONDUCTOR_DIR                    ← every *.yaml / *.yml inside is loaded as a workspace
```

On startup the loader validates:

- the directory exists and contains at least one workspace file
- every file's filename stem matches its `workspace_slug` (catches typos)
- slugs are unique across files

If anything required is missing or invalid, `plane-conductor serve` fails
fast at startup. Possible exceptions:

- `pydantic.ValidationError` — schema mismatch in a workspace YAML or in
  `runtime.env` / process env (typos, missing fields, weak secret,
  invalid slug pattern, etc.)
- `FileNotFoundError` — `conductor_dir` path doesn't exist or contains
  no `*.yaml`/`*.yml` files
- `NotADirectoryError` — `conductor_dir` is a file, not a directory
- `ValueError` — a file's `workspace_slug` doesn't match its filename
  stem, or two files declare the same slug

The error message names the offending file / field so you can fix and
restart.
