# Ephemeral Container Workers (`plane-worker`)

Run agent sessions inside disposable Docker containers on `xenon` or any other Linux server
without per-project host preparation. Each server needs only **Docker** and the lightweight
`plane-conductor-worker` daemon; `plane-conductor` automatically picks the **least-loaded**
eligible worker for every run.

## Architecture

1. **Control Plane (`plane-conductor` + `plane-tower`)** stays on one host: receives Plane
   webhooks, holds `conductor.db`, runs `Dispatcher` / `Watcher`, and serves `plane-tower`
   over stateless HTTP.
2. **Workers (`plane-conductor-worker`)** run on one or more Linux hosts behind a bearer
   token (loopback on the same host, or HTTPS over Tailscale/VPN for remote servers):
   - `GET /status` — live slots, CPU load, free RAM, free disk, tags
   - `POST /runs` — launches `docker run --rm --init ...` and streams NDJSON back over HTTP
   - `DELETE /runs/{run_id}` — force-removes the container on timeout, shutdown, or recovery
   - `GET /runs` — lists active managed containers for crash recovery
3. **Ephemeral containers (`docker/agent-base`)** dynamically generate MCP configs for
   `claude` / `codex` / `agy`, clone the repository (optionally via a shared read-only bare
   git mirror cache), run optional `setup_cmd` using shared package caches, execute the
   agent CLI, and vanish cleanly on exit (`--rm`).

## 1. Build the base agent image

```bash
docker build -t plane-agent-base:latest docker/agent-base
```

Heavy projects can extend it (`FROM plane-agent-base:latest`) in their own CI and set
`execution.image` (or per-role `agents[].image`).

## 2. Start `plane-conductor-worker` on a server

```bash
# Generate a 32+ char bearer token
umask 077
openssl rand -base64 32 | tr '+/' '-_' | tr -d '=\n' > /run/plane-worker/token

# Optional shared caches (universal across projects)
mkdir -p /var/cache/plane-worker/git /var/cache/plane-worker/pkg

# Run the worker daemon
WORKER_NAME=xenon \
WORKER_HOST=127.0.0.1 \
WORKER_PORT=8790 \
WORKER_TOKEN_FILE=/run/plane-worker/token \
WORKER_MAX_CONCURRENT=4 \
WORKER_TAGS='["docker","heavy"]' \
WORKER_GIT_CACHE_DIR=/var/cache/plane-worker/git \
WORKER_PKG_CACHE_DIR=/var/cache/plane-worker/pkg \
WORKER_AUTH_DIR=/etc/plane-worker/auth \
plane-conductor-worker
```

For isolated Docker-in-Docker test stands (Postgres/Redis/Compose without mounting the host
Docker socket), install [Sysbox](https://github.com/nestybox/sysbox) and set
`WORKER_DOCKER_RUNTIME=sysbox-runc`.

## 3. Point `plane-conductor` at your worker pool

Set `WORKERS_FILE=/etc/plane-conductor/workers.yaml` in `runtime.env` (see
[`examples/workers.yaml.example`](../examples/workers.yaml.example)), then verify live load:

```bash
plane-conductor workers
```

## 4. Enable `backend: worker` in a workspace YAML

```yaml
execution:
  backend: worker
  image: plane-agent-base:latest
  repo_url: https://github.com/org/repo.git
  git_ref: main
  git_token_file: /run/plane-conductor/repo-git.token
  setup_cmd: "uv sync --frozen"
  setup_roles: [python-developer, api-tester]   # skip heavy installs for BA/SA/reviewer
  tower_url: http://host.docker.internal:8771/mcp/tower
  tower_token_file: /run/plane-mcp-tower/token
  worker_tags: [docker]
  cpus: 4
  memory_mb: 8192
```

Existing workspaces without an `execution:` block continue running on `backend: host` with
no changes.
