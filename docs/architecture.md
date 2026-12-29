# Architecture

Plane Conductor is a single-process FastAPI control plane that translates
Plane webhooks into agent runs (`claude`, `codex`, or `agy`) — either as
local host subprocesses or inside ephemeral Docker containers on a pool
of `plane-conductor-worker` hosts — supervises them to completion, tracks
token usage, and reports outcomes back into Plane.

Its operational state (triggers, slots, runs, handoffs, alert outbox,
and per-run token usage) lives in **one SQLite WAL file**
(`<state_dir>/conductor.db`) plus per-run logs and stream journals on
disk. No Redis or external database is required; all work artifacts stay
in Plane.

It serves **N workspaces from one process** (nginx-vhost style): each
workspace is one self-contained YAML in `conductor.d/` with its own Plane
creds, project, agents, and webhook secret. The webhook is dispatched by
URL path: `POST /<workspace_slug>/webhook`.

---

## What happens when you mention an agent

Sequence diagram of one mention, end-to-end:

```mermaid
sequenceDiagram
    autonumber
    actor Human
    participant Plane
    participant Tunnel as cloudflared / proxy
    participant Conductor
    participant PlaneAPI as Plane REST API
    participant Claude as claude --agent dev --print

    Human->>Plane: comment "@dev implement the cart drawer"
    Plane->>Tunnel: POST /<slug>/webhook (HMAC-signed body)
    Tunnel->>Conductor: forward
    Conductor->>Conductor: resolve workspace from URL slug<br/>verify HMAC with that workspace's secret<br/>parse mention UUID
    Conductor->>PlaneAPI: GET /workspaces/<slug>/members/
    PlaneAPI-->>Conductor: members list (find by UUID)
    Conductor->>PlaneAPI: POST comment "@dev picking up. Working…"
    PlaneAPI-->>Conductor: { id: c1 }
    Conductor->>Claude: spawn (start_new_session=True)
    Conductor-->>Plane: 200 OK
    Note over Conductor,Claude: stdin = trigger prompt<br/>stdout/stderr → log file
    Claude->>PlaneAPI: (agent uses MCP tools to read issue, write artifacts)
    Claude-->>Conductor: exit 0 (after Nm)
    Conductor->>PlaneAPI: PATCH comment c1 "done. Duration: Nm"
```

Key points:

- The webhook handler returns **200 immediately** after spawning. The
  agent's actual work runs in a supervisor task; Plane is not kept
  waiting on a long-lived HTTP request.
- The `picking up…` comment is posted *before* the subprocess inherits
  control, so the human sees instant feedback even if the agent itself is
  slow to produce output.
- That same comment is **updated** when the agent exits (success → done +
  duration; non-zero → error + duration). The conductor never posts a
  separate "failed" note when the announce flow is on; it edits the
  existing one.
- HMAC verification is **per workspace**: each workspace has its own
  secret in its YAML, so a leaked secret only compromises one tenant.

---

## Internal components

```mermaid
flowchart LR
    subgraph Conductor["Plane Conductor (single FastAPI process)"]
        Server["Server<br/><i>FastAPI app + lifespan</i>"]
        WebhookA["Webhook /qsale/webhook<br/><i>HMAC verify (qsale secret), dispatch</i>"]
        WebhookB["Webhook /aist/webhook<br/><i>HMAC verify (aist secret), dispatch</i>"]
        Dispatcher["Dispatcher<br/><i>resolve, claim, merge, defer, queue</i>"]
        Runner["Runner<br/><i>spawn, stream reader, watchdog, outcome</i>"]
        Watcher["Watcher<br/><i>handoff delivery, alert outbox</i>"]
        Store[("conductor.db<br/><i>SQLite WAL</i>")]
        PlaneA["PlaneClient (qsale)"]
        PlaneB["PlaneClient (aist)"]
        Loader["WorkspaceConfig loader<br/><i>scans conductor.d/*.yaml</i>"]
        Settings["Settings<br/><i>runtime.env</i>"]
    end

    Server --> WebhookA
    Server --> WebhookB
    Server --> Loader
    Server --> Settings
    WebhookA --> Store
    WebhookB --> Store
    Store --> Dispatcher
    Dispatcher --> Runner
    Runner --> Store
    Watcher --> Store
    Dispatcher --> PlaneA
    Dispatcher --> PlaneB
    Watcher --> PlaneA
    Watcher --> PlaneB

    Runner -->|spawn| Subprocess["claude --agent X --print"]
    Runner -. writes .-> Log["run log +<br/>stream journal"]
    PlaneA -->|HTTPS| PlaneREST["Plane REST API"]
    PlaneB -->|HTTPS| PlaneREST
```

### Server (`server.py`)

FastAPI app factory. On startup it loads every `*.yaml` in
`settings.conductor_dir` into a `dict[slug, WorkspaceConfig]`, builds one
`PlaneClient` per workspace, mounts a `/<slug>/webhook` route per
workspace, and exposes `GET /health` (which lists the loaded slugs and where each
workspace's credentials were read from — `file` or `inline`, never the values).
The `lifespan` runs [restart recovery](#restart-recovery) on startup and
waits for in-flight agents on shutdown (with a configurable grace
window), then closes every `PlaneClient`.

### Webhook receiver (`webhook.py`)

One route per workspace, mounted as `POST /<slug>/webhook`. It is **thin and
durable-first**: Plane retries only *transport* failures of a delivery (never a
non-2xx answer), so the receiver makes no Plane call on the request path.

1. Constant-time HMAC-SHA256 verification of the raw body against
   that workspace's `webhook_secret`.
2. Parse JSON; ignore everything except `issue_comment` events with
   `created` or `updated` action.
3. Hand gates / role handoffs to the workbench notifier (unchanged).
4. For every mentioned member (the initiator is skipped) `INSERT OR IGNORE` one
   `triggers` row, unique on `(comment_id, member_uuid)`: a redelivered webhook, or an
   edit that adds no addressee, creates nothing; an edit that adds one creates one. An
   initiator reply with no mention becomes an `auto_resume` row.
5. Wake the Dispatcher and answer `200` ("durably accepted"). A failed write answers
   `503` and logs `state_write_failed`.

### Dispatcher (`dispatcher.py`)

The single task that turns accepted triggers into runs. It resolves member →
nickname (allow-list), the **root issue** (top-level ancestor, so a sub-issue and its
root share a key) and the **source run** of the trigger (the run whose tower call created
the comment, read from the agent's stream). Then, per trigger and in one transaction:

| Situation | Result |
|---|---|
| source run already covered by the key's slot (or an earlier trigger of the same effect) | `merged` — no second process (COINEX-184) |
| a slot exists and the trigger comes from anyone else (another run, a human, the slot's own run = self-handoff) | `deferred` — exactly one rerun after the run |
| no slot, host at `MAX_CONCURRENT_SESSIONS` | `queued` — durable, FIFO, expires after `QUEUE_MAX_AGE_SECONDS` with one alert |
| otherwise | claim the slot (`slots` PK = the atomic claim), insert the run, start |

Before a start it re-validates destination, allow-list and project membership.

### Runner (`runner.py`)

Supervises one process group per slot:

- starts `claude --agent X --print --output-format stream-json --verbose`,
  `codex exec --json -` (`runtime: codex`), or `agy --output-format stream-json --print <prompt>`
  (`runtime: agy`) — either locally in its own process group with `CONDUCTOR_RUN_ID` in
  the environment, or remotely on the least-loaded `plane-conductor-worker` node via
  `WorkerPool` (`execution.backend: worker`, streaming NDJSON envelopes over HTTPS). For local runs, the prompt is written to stdin by a separate task, so a child that
  never reads it cannot stall the watchdog. Its stderr is copied to the run log line by line, redacted, and CLI error texts are redacted before the journal write. The agent's exit is taken from the process itself, not from its pipes closing, so a descendant holding stdout or stderr is handled by the group rules, not the session timeout. It reads stdout line by line (`stream.py`), tracking both handoffs and token usage (`UsageTracker`), and
  attempts to journal each line it keeps to `<state_dir>/streams/<run>.ndjson` before
  parsing it (an oversized line is dropped before the journal; a failed journal write does
  not stop the reader) — as received, except that credentials (registered secret values,
  credential shapes, and the values of credential-named fields such as `X-API-KEY`) are
  redacted from free text first: agent messages, other tools' input and output, error
  texts. What replay reads stays exact: tower calls and their results, ids, types — labels
  only on the event structure, never inside a tool's payload; an `outcome_unknown` marker
  survives the redaction of its error text. A line counts as lost for good only when that
  same line missed the journal and failed its live registration. A line that cannot be parsed (over the size limit, not JSON, stdout not
  drained) is recorded on the run (`runs.registration_dirty`) as soon as it happens, so the
  outcome — or recovery after a crash — reports the registration as incomplete. Agent text written to the human-readable
  run log (stderr, the final message) is redacted;
- **watchdog**: tower must be proven within `START_NO_TOWER_TIMEOUT_SECONDS`. Claude:
  `init` shows `plane-tower` as `connected`, or a tower tool call appears. Codex: a tower
  call *completes with an answer* (a tool error counts — tower answered); a started call
  is registered at once for the handoff journal but proves nothing, and a first call that
  gets no answer (connect / auth / MCP startup error) is a bad tower. Otherwise the group
  is killed and the start is retried (`START_RETRIES`, backoff) — then one `start_failed`
  alert. The cause names the tower error and, for Codex, the CLI's own `turn.failed` /
  `error` text (redacted, one line);
- **no retry while a write is in doubt**: the retry decision is taken after the stream
  drained and the journal was replayed. If the attempt has a handoff without a result, a
  result that said `outcome_unknown`, a handoff already posted, a stream line that was
  never parsed (oversized, stdout not drained) or lost from both journal and store, or a journal that never registered cleanly, it is not retried — a new attempt could repeat the write. The run
  ends with the `start_failed` alert carrying `in_doubt_tool_calls` /
  `registration_incomplete`;
- **outcome** in one transaction once the *whole process group* is gone and stdout hit EOF:
  no handoff and no message to the initiator → `no_handoff` alert (no auto-retry); non-zero
  exit / timeout after a handoff, or a clean exit after a handoff that still left a write
  in doubt or stream records unresolved → `abnormal_exit` alert (with the Codex CLI's failure
  text as `agent_error`, when it reported one); deferred triggers → one rerun in
  the same slot, else the slot is freed;
- timeout kills the whole group (SIGTERM, SIGKILL after 5 s).

### Watcher (`watcher.py`)

Three jobs. The **handoff watcher** compares the handoffs the stream reader saw (written the
moment tower's tool result was read, independent of the webhook) with the triggers that
exist: an unsettled one older than `HANDOFF_ACK_SECONDS` is redelivered (conductor inserts
the trigger itself), up to `HANDOFF_MAX_RETRIES`, then one `handoff_undelivered` alert.
Handoffs to the initiator (gates) are never watched. The **alert outbox** publishes the
`alerts` rows to Plane with retries, `external_id` idempotency and reconcile-by-marker after
an ambiguous failure. The **usage sync loop** (`usage_sync.py`) maintains one in-place
updated token-usage summary comment per dirty root issue (`root_usage_sync`).

### PlaneClient (`plane_client.py`)

Async `httpx.AsyncClient` wrapper. One instance per workspace (each
carries its own base URL + API key + workspace slug). Only uses Plane v1
endpoints that work with a **workspace API key**:

- `GET /workspaces/<slug>/projects/` — used by `ping()` (workspace check)
- `GET /workspaces/<slug>/members/` — used by member-by-UUID lookup
- `GET/POST /workspaces/<slug>/projects/<pid>/labels/`
- `GET/POST /workspaces/<slug>/projects/<pid>/states/`
- `GET /workspaces/<slug>/projects/<pid>/work-items/<id>/` and
  `POST/PATCH .../comments/` for the announce flow

### WorkspaceConfig + Settings (`conductor_config.py`, `config.py`)

Two separate configuration sources. See [`configuration.md`](configuration.md)
for the full schema.

- `Settings` (env-driven) — host-wide runtime: ports, log dir, capacity,
  timeouts, claude binary, conductor.d/ path.
- `WorkspaceConfig` (one YAML per workspace) — Plane creds, project,
  initiator UUID, webhook secret, prompts dir, agent working dir, agents,
  labels, states, behaviour flags.

---

## Resilience: what can go wrong, what defends

| Failure mode | Defence |
|---|---|
| Plane retries the same webhook (at-least-once delivery) or human double-mentions | Unique `(comment_id, member_uuid)` in `triggers`; one run per `(workspace, nickname, root issue)` via the `slots` primary key; triggers of the same source run merge, others defer to exactly one rerun. |
| Mention storm melts the box / blows the API quota | `MAX_CONCURRENT_SESSIONS` cap, host-wide across all workspaces — the N+1th trigger is **queued durably** and starts when a slot frees. |
| Agent (or its MCP server / helper procs) hangs past timeout | Process group spawned with `start_new_session=True`; on timeout `killpg(SIGTERM)` then SIGKILL after 5s — kills the whole tree. |
| Plane API has a transient hiccup during member lookup | The trigger is already stored (`received`); the Dispatcher retries on its next tick. (Plane never redelivers a non-2xx answer, so the old 503 contract was void.) |
| systemd `TimeoutStopSec` kills agents mid-flight | `SHUTDOWN_GRACE_SECONDS` (default 30s) lets them finish first; only after the grace window does `wait_idle()` SIGKILL the remaining process groups. |
| Conductor crashes / is restarted while an agent was running | Agents are children of conductor and die with it. On startup `recovery.py` kills any survivor (found by `CONDUCTOR_RUN_ID` in `/proc/*/environ`), clears the slots, marks the runs lost with one `conductor_restart` alert per run group — all start attempts of one trigger — carrying `in_doubt_tool_calls` summed over the attempts and `registration_incomplete` when any attempt recorded a stream gap or its journal could not be replayed, replays their stream journals (so a handoff committed just before the crash is still watched). The queue and accepted triggers survive. |
| Agent never reaches tower / ends without telling anyone | Start failure: killed and retried (not while a write of the attempt is in doubt), then one `start_failed` alert. Finished with no handoff and no message to the initiator: `no_handoff` alert. A handoff whose webhook was lost is redelivered by the Watcher, then alerted. |
| Agent slow to produce its own startup comment / falls over silently | `announce_spawn=true` posts a "picking up…" comment immediately on spawn and updates it on exit. Surface signal independent of agent behaviour. |
| Webhook secret leaks for one workspace | Each workspace has its own secret; the leak doesn't grant access to others. The URL path `/<slug>/webhook` is also workspace-scoped. |

### Restart recovery

See `recovery.py`. At start, before the Dispatcher: (a) kill every process marked
with a known `CONDUCTOR_RUN_ID` (independent of stored pids, immune to pid reuse); (b) delete
every slot; (c) replay each pending run's stream journal through the normal parser — first,
so the alert facts below see what it registered; (d) mark `starting|running` runs, and
`exited` attempts with `outcome_done=0` (an attempt that exited just before a crash in its
start-retry backoff), `lost`, their triggers `done` (not replayed — no duplicate work), and
raise one `conductor_restart` alert per run group. Its `in_doubt_tool_calls` is the sum of
`Store.in_doubt()` over the group's attempts; `registration_incomplete` is set when an attempt
has `registration_dirty` or this start saw its journal incomplete (even if writing that mark
failed); (e) alerts left `sending` become `unknown` and are
reconciled before any new POST. A restart **interrupts running agents** (they are children of
conductor, `KillMode=mixed`); restart when no agent runs. After a conductor outage longer than
~30 minutes check in Plane that the webhook is still active — Plane deactivates a webhook after
five transport failures.

---

## What's *not* in scope

- **Agent state** — Plane Conductor doesn't track conversation history,
  agent memory, or partial progress. Each spawn is fresh; the agent's
  own prompt + Plane's issue/comment thread are the source of truth.
- **Re-entry / continuation logic** — same reason. The orchestrator
  spawns; the agent decides whether this is a first run, a continuation,
  or a rework. See your `<role>.md` prompt for that logic.
- **Per-workspace isolation** (process / network / FS sandboxing) —
  multi-workspace is shared-process, shared-capacity. This is a
  pet-project orchestrator, not a multi-tenant SaaS; the host trusts
  every workspace it serves. Run separate hosts if you need isolation.
- **Persistence beyond operational state** — no Redis, no external DB. Work
  state lives in Plane; conductor keeps only its own operational state (triggers, slots,
  runs, handoffs, alert outbox) in one SQLite file, `<state_dir>/conductor.db`.
- **Multi-master control plane** — the control plane itself is a single
  SQLite-backed process. Agent *execution* scales horizontally across
  multiple servers via `plane-conductor-worker` and `WorkerPool`
  ([`workers.md`](workers.md)), without requiring Redis or Kubernetes.

---

## File layout

```
src/plane_conductor/
├── __main__.py            # python -m plane_conductor → cli
├── cli.py                 # typer app: serve / setup / verify / agents / usage / workers / worker
├── config.py              # Settings (env-driven, host-wide runtime concerns)
├── conductor_config.py    # WorkspaceConfig + ExecutionConfig + load_workspaces(dir)
├── dispatcher.py          # trigger resolution, root-issue locking, merge/defer/queue
├── runner.py              # local subprocess & remote worker supervision + stream parsing
├── stream.py              # stream-json parser & UsageTracker (claude / codex / agy)
├── store.py               # SQLite WAL state (triggers, slots, runs, handoffs, alerts, usage)
├── usage_sync.py          # in-place root-issue token summary comment sync
├── watcher.py             # handoff redelivery, alert outbox, usage sync tick
├── recovery.py            # startup orphan cleanup & stream journal replay
├── alerts.py              # structured operational alerts + idempotent Plane delivery
├── worker.py              # plane-conductor-worker HTTP daemon (ephemeral Docker runs)
├── worker_pool.py         # load-aware worker node selector & orphan cleanup
├── mcp_http.py            # stateless bearer-authenticated streamable HTTP MCP transport
├── mcp_tower.py           # plane-conductor-tower (agent-facing Plane MCP tools)
├── mcp_server.py          # plane-conductor-mcp (operator-facing conductor MCP tools)
├── plane_client.py        # async httpx wrapper for the Plane v1 REST API
├── redaction.py           # shared secret redaction for logs, journals, and alerts
├── server.py              # FastAPI app factory + lifespan (multi-workspace mount)
├── webhook.py             # POST /<slug>/webhook durable receivers
└── setup/plane/           # idempotent bootstrap (users, labels, states) per workspace

docker/agent-base/         # universal agent container image (Dockerfile + agent-entrypoint.sh)
setup/install.sh           # systemd installer
examples/
  runtime.env.example      # host-wide runtime template
  workers.yaml.example     # multi-host worker pool config template
  worker.env.example       # plane-conductor-worker daemon config template
  plane-conductor-worker.service
  conductor.d/             # per-workspace YAML templates (sdlc, minimal, content)
  Dockerfile, docker-compose.yml, nginx.conf
tests/                     # 700+ unit & integration tests + e2e (gated by PLANE_E2E=1)
```
