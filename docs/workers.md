# Ephemeral Container Workers (`plane-worker`)

Run agent sessions inside disposable Docker containers on `xenon` or any fresh Linux
server/VM with **zero per-project host preparation**. Every worker host runs only Docker and
the lightweight `plane-conductor-worker` daemon; `plane-conductor` automatically picks the
**least-loaded** eligible server for each run.

---

## Quickstart: fresh Ubuntu / Debian server from scratch (5 minutes)

Follow these steps on any clean VM (`worker-2`, Hetzner box, home server, or `xenon` itself).

### Step 1. Install Docker + `uv` (or Python 3.11+)

```bash
# Docker Engine
curl -fsSL https://get.docker.com | sudo sh

# Dedicated unprivileged service user with Docker access
sudo useradd --system --create-home --shell /usr/sbin/nologin plane-worker || true
sudo usermod -aG docker plane-worker

# Optional (recommended for projects that run Docker Compose test stands):
# Install Sysbox so containers get isolated Docker-in-Docker without host docker.sock:
#   https://github.com/nestybox/sysbox/blob/master/docs/user-guide/install-package.md
```

### Step 2. Install `plane-conductor-worker`

```bash
sudo apt-get update && sudo apt-get install -y --no-install-recommends git python3-venv curl jq
sudo git clone https://github.com/volodchenkov/plane-conductor.git /opt/plane-conductor
sudo python3 -m venv /opt/plane-conductor/.venv
sudo /opt/plane-conductor/.venv/bin/pip install --upgrade pip
sudo /opt/plane-conductor/.venv/bin/pip install -e /opt/plane-conductor
```

### Step 3. Build (or pull) the universal `agent-base` image

On the worker (or build once in CI and `docker pull ghcr.io/<org>/plane-agent-base:latest`):

```bash
sudo docker build -t plane-agent-base:latest /opt/plane-conductor/docker/agent-base
```

By default this installs `claude` and `codex` CLIs plus `git`, `uv`, `node`, `pnpm`, `ripgrep`.
To also bake Antigravity (`agy`) into the image:

```bash
sudo docker build --build-arg INSTALL_AGY=1 -t plane-agent-base:latest /opt/plane-conductor/docker/agent-base
```

Heavy projects can extend this image (`FROM plane-agent-base:latest`) in their own CI and
set `execution.image` (or per-role `agents[].image`) without touching any worker server.

### Step 4. Create token, caches, and (optional) CLI subscription auth bundle

```bash
# 1. Bearer token (32+ chars) protecting this worker's HTTP API
#    Keep /etc/plane-conductor 0755 root:root so plane-conductor and plane-worker
#    can coexist on the same host; individual secret files stay 0640.
sudo install -d -m 0755 -o root -g root /etc/plane-conductor
sudo sh -c 'umask 077; openssl rand -base64 32 | tr "+/" "-_" | tr -d "=\n" > /etc/plane-conductor/worker.token'
sudo chown root:plane-worker /etc/plane-conductor/worker.token
sudo chmod 0640 /etc/plane-conductor/worker.token

# 2. Universal shared caches (speeds up every repo clone to ~0.5s and uv/pnpm to ~5s).
#    plane-conductor-worker automatically passes `--group-add <plane-worker-gid>` to
#    `docker run`, so the unprivileged container user (uid 10001) can read git mirrors
#    (0750) and write shared package caches (2770, setgid) without opening them world-wide.
sudo install -d -m 0750 -o plane-worker -g plane-worker /var/cache/plane-worker/git
sudo install -d -m 2770 -o plane-worker -g plane-worker /var/cache/plane-worker/pkg

# 3. Optional: copy CLI subscription credentials once (mounted read-only into containers;
#    each container copies them into its own ephemeral $HOME so parallel runs never collide).
#    Directories 0750 and files 0640 owned by root:plane-worker are readable inside containers
#    via `--group-add <plane-worker-gid>`.
sudo install -d -m 0750 -o root -g plane-worker /etc/plane-conductor/agent-auth
# Layout expected inside /etc/plane-conductor/agent-auth:
#   claude/     -> contents of ~/.claude  (e.g. .credentials.json, plugins/ for plugin roles)
#   claude.json -> ~/.claude.json (optional; plane-tower is injected automatically)
#   codex/      -> contents of ~/.codex   (e.g. auth.json)
#   agy/        -> contents of ~/.gemini/antigravity-cli
#   agy-config/ -> contents of ~/.gemini/config (e.g. plugins/ built by build_agy_plugin.py)
# Note: Claude roles resolve either from `.claude/agents/<role>.md` in the cloned repo
# or from installed plugins copied into `agent-auth/claude/plugins/`.
```

### Step 5. Configure and start the systemd service

```bash
sudo cp /opt/plane-conductor/examples/worker.env.example /etc/plane-conductor/worker.env
sudo chmod 0640 /etc/plane-conductor/worker.env
sudo chown root:plane-worker /etc/plane-conductor/worker.env
sudoedit /etc/plane-conductor/worker.env
```

Minimal `/etc/plane-conductor/worker.env`:

```bash
WORKER_NAME=worker-2
# Same host as conductor -> 127.0.0.1; remote host -> Tailscale IP (behind TLS/Caddy/nginx)
WORKER_HOST=127.0.0.1
WORKER_PORT=8790
WORKER_TOKEN_FILE=/etc/plane-conductor/worker.token
WORKER_MAX_CONCURRENT=4
WORKER_TAGS='["docker","heavy"]'
WORKER_GIT_CACHE_DIR=/var/cache/plane-worker/git
WORKER_PKG_CACHE_DIR=/var/cache/plane-worker/pkg
WORKER_AUTH_DIR=/etc/plane-conductor/agent-auth
# Uncomment if Sysbox is installed for isolated Docker-in-Docker test stands:
# WORKER_DOCKER_RUNTIME=sysbox-runc
```

Install and enable the systemd unit:

```bash
sudo cp /opt/plane-conductor/examples/plane-conductor-worker.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now plane-conductor-worker
sudo journalctl -u plane-conductor-worker -f
```

Smoke-check locally on the worker:

```bash
TOKEN=$(sudo cat /etc/plane-conductor/worker.token)
curl -sf -H "Authorization: Bearer ${TOKEN}" http://127.0.0.1:8790/status | jq
```

> **Remote servers (HTTPS requirement):** `plane-conductor` enforces `https://` for any
> non-loopback worker URL. On a remote VM, either put a tiny Caddy/nginx TLS proxy in front
> of `127.0.0.1:8790` (or `tailscale serve --https=8790 http://127.0.0.1:8790` if both hosts
> are on Tailscale — zero certificate management!).

---

## Connect the worker to `plane-conductor`

### 1. Register the server in `workers.yaml` (on the `plane-conductor` host)

Copy [`examples/workers.yaml.example`](../examples/workers.yaml.example) to
`/etc/plane-conductor/workers.yaml` and copy each worker's token into its `token_file` (`0600`):

```yaml
workers:
  - name: xenon
    url: http://127.0.0.1:8790
    token_file: /etc/plane-conductor/tokens/xenon.token
    tags: [docker, heavy]

  - name: worker-2
    url: https://worker-2.tailnet.ts.net:8790
    token_file: /etc/plane-conductor/tokens/worker-2.token
    tags: [docker, light]
```

Point `runtime.env` at it:

```bash
WORKERS_FILE=/etc/plane-conductor/workers.yaml
```

Verify live connectivity and load across all servers:

```bash
plane-conductor workers
```

### 2. Enable `backend: worker` in a workspace YAML

```yaml
execution:
  backend: worker
  image: plane-agent-base:latest
  repo_url: https://github.com/org/repo.git
  git_ref: main
  git_token_file: /etc/plane-conductor/tokens/repo-git.token
  setup_cmd: "uv sync --frozen"
  setup_roles: [python-developer, api-tester]   # skip heavy installs for BA/SA/reviewer
  tower_url: https://xenon.tailnet.ts.net/mcp/tower
  tower_token_file: /run/plane-mcp-tower/token
  worker_tags: [docker]
  cpus: 4
  memory_mb: 8192
```

Restart `plane-conductor`. Existing workspaces without an `execution:` block continue running
on `backend: host` with no changes — you can migrate one project at a time.

---

## How load-aware scheduling works

Before every containerized run, `WorkerPool` checks cached `/status` snapshots across all
configured workers (`WORKER_STATUS_TTL_SECONDS`, default `5s`), filters out:

- unreachable / non-200 workers,
- workers missing any required `worker_tags`,
- workers with no free slots or below `min_free_ram_mb` / `min_free_disk_gb`,

and picks the **least-loaded** candidate by:

1. lowest slot utilization (`active_runs / max_concurrent`),
2. lowest normalized CPU load (`cpu_load_1m / cpu_count`),
3. highest free RAM (`free_ram_mb`).

During bursty spawns, local in-flight slot reservations immediately spread concurrent tasks
across servers without waiting for the next `/status` poll.
