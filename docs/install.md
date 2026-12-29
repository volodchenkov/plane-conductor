# Installation

Three ways to run Plane Conductor:

1. [**Local development**](#local-development) — fastest path, runs in
   your shell. Use this for trying things out and for tests.
2. [**Production: systemd**](#production-systemd) — what you actually
   want on the host that runs your agents day-to-day. One install
   script, idempotent.
3. [**Production: Docker**](#production-docker) — containerised, useful
   if you have a Docker host but no systemd.

Whichever path you choose, you also need to make Plane reach the
service from outside — see [Exposing the webhook](#exposing-the-webhook).

---

## Prerequisites

- **Python 3.11+** on the host that will run Plane Conductor.
- **[`uv`](https://docs.astral.sh/uv/)** for local development only: the
  development environment is installed from `uv.lock`.
- **`claude` CLI** (Claude Code) installed and on `PATH` for the user
  the service runs as. Plane Conductor invokes it as
  `claude --agent <nick> --print`.
- **`~/.claude.json`** configured for that same user — particularly an
  `mcpServers.plane` entry pointing at a Plane MCP server (e.g.
  [`makeplane/plane-mcp-server`](https://github.com/makeplane/plane-mcp-server)).
  This is what lets your agents read/write Plane.
- **Plane workspace(s)** (cloud or self-hosted) — one or more. Each one
  needs an API key, a project to work in, and your own Plane member
  UUID for the workspace's `initiator_uuid` (so the orchestrator never
  tries to spawn an agent for you).
- **Agent prompts** in each workspace's `prompts_dir`. Plane Conductor
  itself ships none — it just spawns whatever Claude Code finds.

---

## Local development

```bash
git clone https://github.com/volodchenkov/plane-conductor.git
cd plane-conductor

# Environment: the locked dependencies, as in CONTRIBUTING.md «Development setup».
uv sync --locked --extra dev && source .venv/bin/activate

# Host-wide runtime config.
cp examples/runtime.env.example runtime.env
# Adjust WEBHOOK_PORT, LOG_DIR, MAX_CONCURRENT_SESSIONS, CONDUCTOR_DIR if needed.

# One YAML per workspace. Pick a starter and edit:
mkdir -p conductor.d
cp examples/conductor.d/minimal.yaml conductor.d/myws.yaml
# Then edit conductor.d/myws.yaml — fill in:
#   workspace_slug (must match the filename stem!), plane_base_url,
#   plane_api_key, project_id, initiator_uuid, webhook_secret
#   (openssl rand -hex 32), email_domain, prompts_dir.
# chmod 600 conductor.d/myws.yaml   (it has secrets)

# Tell the orchestrator where conductor.d/ is (cwd-relative for dev):
export CONDUCTOR_DIR=$(pwd)/conductor.d

# Smoke checks before spawning anything.
plane-conductor verify       # connectivity + roster sanity (all workspaces)
plane-conductor verify --workspace myws   # or just one
plane-conductor setup        # invite bots + create labels (all workspaces)

# Run.
plane-conductor serve        # binds to WEBHOOK_HOST:WEBHOOK_PORT
```

In a second terminal:

```bash
plane-conductor agents       # print configured nickname → role for every workspace
ls logs/                     # per-run log files (carry the workspace slug)
tail -f logs/<file>.log
curl http://localhost:8000/health
# {"status":"ok","version":"...","workspaces":["myws"]}
```

The full configuration reference (every env var + every YAML field) is
in [`configuration.md`](configuration.md).

---

## Production: systemd

The repo ships with an idempotent installer that does everything
expected for a systemd unit on a Linux host: creates a venv at a
prefix, lays down a config skeleton, sets up logrotate, installs the
unit file, runs it under your own user by default (so the spawned
agents see your `~/.claude.json` and your project trees).

```bash
# On a fresh Debian/Ubuntu server, install prerequisites first:
sudo apt-get update && sudo apt-get install -y --no-install-recommends git python3-venv rsync

git clone https://github.com/volodchenkov/plane-conductor.git
cd plane-conductor

sudo bash setup/install.sh
sudoedit /etc/plane-conductor/runtime.env             # host-wide runtime

# The installer drops a starter sdlc.yaml into conductor.d/. Rename it
# to match your real workspace slug, then edit. Add more files for more
# workspaces.
sudo mv /etc/plane-conductor/conductor.d/sdlc.yaml \
        /etc/plane-conductor/conductor.d/<your-slug>.yaml
# IMPORTANT: also set workspace_slug: <your-slug> inside the file —
# the filename stem must match the workspace_slug field (the loader
# rejects mismatches at startup).
sudoedit /etc/plane-conductor/conductor.d/<your-slug>.yaml

# (Once per workspace) provision Plane.
sudo -u "$USER" /opt/plane-conductor/.venv/bin/plane-conductor verify
sudo -u "$USER" /opt/plane-conductor/.venv/bin/plane-conductor setup

# Boot it.
sudo systemctl enable --now plane-conductor
journalctl -u plane-conductor -f
```

### `install.sh` flags

```text
sudo bash setup/install.sh                       # use $SUDO_USER (default)
sudo bash setup/install.sh --user alice          # use a specific existing user
sudo bash setup/install.sh --system-user         # create a hardened `conductor` user
sudo bash setup/install.sh --prefix /srv/conductor
sudo bash setup/install.sh --uninstall           # remove unit + logrotate
```

Default mode runs the service as `$SUDO_USER`. That's what you want on
a **single-developer machine**: the spawned `claude` processes need to
read your `~/.claude.json` and write into your project trees, which
only works if the service runs as you. `--system-user` is for
multi-tenant / shared boxes where you'd rather isolate.

### File layout after install

```
/opt/plane-conductor/         # source + venv (rsync'd from the repo, editable install)
/etc/plane-conductor/
  runtime.env                  # 640, root:<your-group>
  conductor.d/                 # 750, root:<your-group>
    qsale.yaml                 # 600 — holds Plane API key + webhook secret
    aist.yaml                  # 600 — second workspace
/var/log/plane-conductor/      # per-run agent logs; state/conductor.db — triggers and runs (SQLite)
/etc/systemd/system/plane-conductor.service
/etc/logrotate.d/plane-conductor   # daily, 14 days, gzip
```

To upgrade the code without touching config:

```bash
cd /home/you/Projects/plane-conductor && git pull
sudo bash setup/install.sh                      # idempotent — re-syncs source, leaves config alone
sudo systemctl restart plane-conductor
```

To add a new workspace later: drop another file into
`/etc/plane-conductor/conductor.d/<new-slug>.yaml`, restart the service,
point Plane at `https://<host>/<new-slug>/webhook`. No code changes.

---

## MCP over HTTP

`plane-conductor-tower` (plane-tower) and `plane-conductor-mcp` are streamable-HTTP MCP
servers behind a bearer token — the only way to reach them; there is no stdio mode. Each is
its own process with its own port and token, so one failing or leaked does not touch the other:

| Console script | Default port | Default path | Token file env |
|---|---|---|---|
| `plane-conductor-tower` | 8771 | `/mcp/tower` | `MCP_TOKEN_FILE` |
| `plane-conductor-mcp` | 8772 | `/mcp/conductor` | `MCP_TOKEN_FILE` |

Both bind `127.0.0.1` only. Stateless JSON mode: no server session, so a restart or a network
drop never invalidates a client. Every request must carry `Authorization: Bearer <token>`
(missing, wrong or duplicated → 401, the tool is not called; a non-POST → 405).

Environment: `MCP_TOKEN_FILE` (required, no default; the file holds one token of at least 32
characters — a missing, empty or short one stops the process), `MCP_HTTP_PORT`,
`MCP_HTTP_PATH`, `MCP_ALLOWED_HOSTS` (comma-separated `Host` values, default
`127.0.0.1:*,localhost:*`; a proxy that forwards the public `Host` needs it listed — the xenon units set it), and for the tower `MCP_REGISTRY_REFRESH_SECONDS`
(default 300) plus `CONDUCTOR_DIR`.

**Workspace.** The tower is one shared process. A call names its workspace with the `workspace`
argument; when it is omitted the request's `X-Plane-Workspace` header is used (agents get it
from `WORKSPACE_SLUG`); with neither the call fails with the list of known slugs. Nothing about
the process (cwd, env, project identifier) is guessed. The registry (labels, states, members,
keys) is rebuilt every `MCP_REGISTRY_REFRESH_SECONDS`; a change in Plane or `conductor.d` shows
up within that time, or at once after `systemctl restart plane-mcp-tower` (restart while no
agent is writing: a write in flight may be answered with `outcome_unknown` or with only a transport error — the client then does not know whether Plane committed it: read before repeating, never retry a create blindly). A workspace
removed from `conductor.d` or re-keyed is dropped at the next refresh even when Plane is down; removing
the *last* workspace, or a `conductor.d` file that does not load, keeps the old registry until the
unit is restarted (the refresh logs a warning).

**Local run.**

```bash
umask 077; openssl rand -base64 32 | tr '+/' '-_' | tr -d '=\n' > /tmp/mcp-token
MCP_TOKEN_FILE=/tmp/mcp-token CONDUCTOR_DIR=./conductor.d plane-conductor-tower
```

**Clients.** On xenon (production) the units `plane-mcp-tower` / `plane-mcp-conductor` and the
client entries are installed from the `ops` repo (`hosts/xenon`, role `xenon_mcp`): agents use
`http://127.0.0.1:8771/mcp/tower` and `http://127.0.0.1:8772/mcp/conductor` with the helper
`/usr/local/bin/plane-mcp-headers <tower|conductor>`, which prints the `Authorization` header
(and `X-Plane-Workspace` from `WORKSPACE_SLUG`). The laptop uses
`https://<xenon-host>/mcp/tower` and `/mcp/conductor` through nginx, which lets only the
addresses in `xenon_mcp_clients` through; its token files are `~/.config/plane-mcp/{tower,conductor}.token` (0600).
A laptop whose address changed gets 403 until the list is updated (ops MR).

**Token rotation.** No schedule and no lifetime: when the owner decides or a leak is suspected.
Put the new token of the server into the vault (`kv/ops/plane-mcp-tower` or `kv/ops/plane-mcp-conductor`,
field `token`, 32 random bytes in base64url), run `systemctl restart plane-mcp-<name>` for **that** server
(each process reads its token only at start; the unit fetches the new one, the old one answers 401 at
once, in an open client too), then write the new token to the laptop file of that server. Agents on xenon read `/run/plane-mcp-<name>/token` on every connection and need
nothing. A failed rotation (vault down, empty or short value) leaves the unit retrying every 10 s,
nginx answers 502, the other server is untouched; fix the vault value and the unit comes up by itself.
Check that no token reached the journal: `journalctl -u 'plane-mcp-*' | grep -Fc -f /run/plane-mcp-<name>/token` is 0 (the pattern is read from the file, the value is never typed or put in argv).

**Switching a host to this release.** Agents read the MCP config at session start, so a run that
started before the switch keeps its old stdio processes, while a new run with an old config would start
`plane-conductor-tower` as an HTTP server and be left without tower. Switch in one window with the
conductor stopped: wait until no run is active (the MCP tool `list_active_agents` shows no run with `pid_alive: true` —
a run left open by a crash stays listed with `false` until the conductor's next start — and
`pgrep -fa 'claude .*--agent'` finds nothing), `systemctl stop plane-conductor`, install the release
(`pip install -e '.[mcp]'` in `/opt/plane-conductor`), let the `ops` pipeline converge `hosts/xenon`,
check both servers on loopback (`tools/list` with the helper's headers), `systemctl start plane-conductor`.

**Rollback** is a revert of the `ops` MR and of the release, then putting the client entries back by hand
(the ops task only sets the HTTP ones). On xenon, as the service user:

```bash
claude mcp add-json --scope user plane-tower '{"type":"stdio","command":"/opt/plane-conductor/.venv/bin/plane-conductor-tower","args":[],"env":{"CONDUCTOR_DIR":"/etc/plane-conductor/conductor.d"}}'
claude mcp add-json --scope user plane-conductor '{"type":"stdio","command":"/opt/plane-conductor/.venv/bin/plane-conductor-mcp","args":[],"env":{"CONDUCTOR_DIR":"/etc/plane-conductor/conductor.d"}}'
```

(these entries work only with the previous release). Until the entries are back, agents and the laptop
have no tower; the window runs from the revert to this step — keep the conductor stopped.

---

## Production: Docker

```bash
git clone https://github.com/volodchenkov/plane-conductor.git
cd plane-conductor

cp examples/runtime.env.example runtime.env       # fill in
mkdir -p conductor.d
cp examples/conductor.d/sdlc.yaml conductor.d/myws.yaml   # rename to your slug, edit

# Build + run via the example compose file:
docker compose -f examples/docker-compose.yml up -d
docker compose -f examples/docker-compose.yml logs -f
```

Caveat: in Docker your spawned `claude` runs *inside the container*. It
won't see your host `~/.claude.json` or your local repos unless you
mount them in. For most setups the **systemd path** is simpler — the
container path makes sense if you're already shipping things via Docker
on a server you don't develop on.

---

## Exposing the webhook

Plane needs to reach `https://your-host/<workspace-slug>/webhook`. Three
common ways:

### (a) Cloudflare Tunnel — recommended for laptop / home setup

```bash
# One-time:
cloudflared tunnel login                    # opens browser, picks your zone
cloudflared tunnel create plane-conductor
cloudflared tunnel route dns plane-conductor pc.your-domain.dev

# Persistent config at ~/.cloudflared/config.yml:
#   tunnel: <UUID>
#   credentials-file: ~/.cloudflared/<UUID>.json
#   ingress:
#     - hostname: pc.your-domain.dev
#       service: http://localhost:8000
#     - service: http_status:404

# Install as a systemd service:
sudo cloudflared service install
```

After that `https://pc.your-domain.dev/<slug>/webhook` is your stable URL
for each workspace.

### (b) Reverse proxy on a real server

If you already have nginx/Caddy/Traefik fronting your apps, point one
hostname at `localhost:8000`. The shipped
[`examples/nginx.conf`](../examples/nginx.conf) is a starting point.

### (c) Quick tunnel for a one-shot test

```bash
cloudflared tunnel --url http://localhost:8000
# Prints a temporary trycloudflare.com URL. Dies when the process stops.
```

---

## Configure Plane to send the webhook

For each workspace you've added to `conductor.d/`, in Plane → **Workspace
settings → Webhooks → Add webhook**:

- **URL**: `https://your-host/<workspace_slug>/webhook` (the slug must
  match the workspace's `workspace_slug` in `conductor.d/<slug>.yaml`)
- **Secret**: copy the value of `webhook_secret` from that workspace's YAML
- **Events**: at minimum `Issue Comment`

Save. Plane signs each webhook body with that secret using HMAC-SHA256;
Plane Conductor verifies it before doing anything. Each workspace has
its own secret — leaks are isolated.

---

## Provisioning bot accounts

Plane Conductor doesn't create user accounts (the public Plane API
deliberately can't). The `setup` command sends *invitations*; the
underlying users have to exist or be allowed to sign up.

If you're on a self-hosted Plane and need to bootstrap fresh bot
accounts in one shot, see the cookbook in
[`docs/internals/`](internals/) for the signup-then-accept flow we
used. Cloud Plane users invite real teammates the normal way.

---

## Verifying everything works

```bash
# 1. Service is alive (and lists every loaded workspace).
curl https://your-host/health
# → {"status":"ok","version":"...","workspaces":["qsale","aist"]}

# 2. Mention a configured agent in any Plane issue comment.
# 3. Watch the journal:
journalctl -u plane-conductor -f
# → "POST /qsale/webhook 200"
# → "agent_spawned workspace=qsale nickname=<nick> issue=<uuid>"
# → … (agent works) …
# → "agent_exited workspace=qsale exit_code=0 duration_s=N"
```

If you don't see the POST coming in: check the Plane webhook delivery
log in the UI (it'll show 4xx/5xx if the secret is wrong, the URL is
wrong, or the workspace slug doesn't match a file in `conductor.d/`),
and check that your tunnel/proxy is up.
