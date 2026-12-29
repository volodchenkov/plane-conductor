#!/usr/bin/env bash
# Ephemeral container entrypoint for plane-worker agent runs.
#
# Lifecycle:
#   1. Copy any read-only mounted CLI auth bundle into ephemeral $HOME (so concurrent
#      containers never race on host OAuth files).
#   2. Generate runtime MCP config (plane-tower over HTTP + Bearer + X-Plane-Workspace).
#   3. Clone GIT_REPO_URL into /work (using bare mirror under /cache/git if available;
#      GIT_TOKEN is passed via an ephemeral GIT_ASKPASS script, never embedded in URLs).
#   4. Run optional SETUP_CMD (e.g. `uv sync --frozen`) against shared /cache/pkg caches.
#   5. Exec the selected agent CLI (claude | codex | agy), streaming NDJSON on stdout.
set -euo pipefail

: "${AGENT_RUNTIME:=claude}"
: "${AGENT_ROLE:?AGENT_ROLE is required}"
: "${WORKSPACE_SLUG:?WORKSPACE_SLUG is required}"

# Ensure ephemeral writable HOME exists (even under read-only rootfs or random UID).
export HOME="${HOME:-/tmp/agent-home}"
mkdir -p "${HOME}"

# 1. Copy optional mounted CLI credentials into ephemeral $HOME so parallel runs do not collide.
copy_auth_tree() {
    local src="$1"
    local dst="$2"
    if [[ -d "${src}" ]]; then
        mkdir -p "${dst}"
        cp -a "${src}/." "${dst}/" 2>/dev/null || true
        # Host auth trees are often mounted read-only (0444/0555); ensure the
        # ephemeral container copy is writable so MCP config injection succeeds.
        chmod -R u+rwX "${dst}" 2>/dev/null || true
    fi
}

if [[ -d /run/agent-auth ]]; then
    copy_auth_tree /run/agent-auth/claude "${HOME}/.claude"
    copy_auth_tree /run/agent-auth/codex "${HOME}/.codex"
    copy_auth_tree /run/agent-auth/agy "${HOME}/.gemini/antigravity-cli"
    copy_auth_tree /run/agent-auth/agy-config "${HOME}/.gemini/config"
    if [[ -f /run/agent-auth/claude.json && ! -f "${HOME}/.claude.json" ]]; then
        cp -a /run/agent-auth/claude.json "${HOME}/.claude.json" 2>/dev/null || true
        chmod u+rw "${HOME}/.claude.json" 2>/dev/null || true
    fi
fi

# 2. Dynamically configure plane-tower MCP over HTTP if TOWER_URL is provided.
if [[ -n "${TOWER_URL:-}" ]]; then
    TOWER_TOKEN_VAL="${TOWER_TOKEN:-}"
    if [[ -z "${TOWER_TOKEN_VAL}" && -n "${TOWER_TOKEN_FILE:-}" && -r "${TOWER_TOKEN_FILE}" ]]; then
        TOWER_TOKEN_VAL="$(tr -d '\r\n' < "${TOWER_TOKEN_FILE}")"
    fi

    # Claude Code (~/.claude.json)
    python3 - "${HOME}/.claude.json" "${TOWER_URL}" "${TOWER_TOKEN_VAL}" "${WORKSPACE_SLUG}" <<'PY'
import json, pathlib, sys
cfg_path, url, token, slug = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
data = {}
if cfg_path.exists():
    try:
        loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            data = loaded
    except Exception:
        data = {}
headers = {"X-Plane-Workspace": slug}
if token:
    headers["Authorization"] = f"Bearer {token}"
servers = data.setdefault("mcpServers", {})
if isinstance(servers, dict):
    servers["plane-tower"] = {"type": "http", "url": url, "headers": headers}
cfg_path.parent.mkdir(parents=True, exist_ok=True)
cfg_path.write_text(json.dumps(data, indent=2), encoding="utf-8")
PY
    chmod 0600 "${HOME}/.claude.json" || true

    # Codex (~/.codex/config.toml)
    mkdir -p "${HOME}/.codex"
    python3 - "${HOME}/.codex/config.toml" "${TOWER_URL}" "${TOWER_TOKEN_VAL}" "${WORKSPACE_SLUG}" <<'PY'
import json, pathlib, re, sys
cfg_path, url, token, slug = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
existing = cfg_path.read_text(encoding="utf-8") if cfg_path.exists() else ""
# Strip any previous plane-tower table to keep config idempotent.
existing = re.sub(
    r"(?ms)^\[mcp_servers\.plane-tower(?:\.[^\]]+)?\].*?(?=^\[|\Z)",
    "",
    existing,
).rstrip()
headers = {"X-Plane-Workspace": slug}
if token:
    headers["Authorization"] = f"Bearer {token}"
block = [
    "[mcp_servers.plane-tower]",
    f"url = {json.dumps(url)}",
    'default_tools_approval_mode = "approve"',
    "",
    "[mcp_servers.plane-tower.http_headers]",
]
for k, v in headers.items():
    block.append(f"{json.dumps(k)} = {json.dumps(v)}")
content = (existing + "\n\n" if existing else "") + "\n".join(block) + "\n"
cfg_path.write_text(content, encoding="utf-8")
PY
    chmod 0600 "${HOME}/.codex/config.toml" || true

    # Antigravity CLI (~/.gemini/config/mcp_config.json)
    mkdir -p "${HOME}/.gemini/config"
    python3 - "${HOME}/.gemini/config/mcp_config.json" "${TOWER_URL}" "${TOWER_TOKEN_VAL}" "${WORKSPACE_SLUG}" <<'PY'
import json, pathlib, sys
cfg_path, url, token, slug = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
data = {}
if cfg_path.exists():
    try:
        loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            data = loaded
    except Exception:
        data = {}
headers = {"X-Plane-Workspace": slug}
if token:
    headers["Authorization"] = f"Bearer {token}"
servers = data.setdefault("mcpServers", {})
if isinstance(servers, dict):
    servers["plane-tower"] = {"disabled": False, "headers": headers, "serverUrl": url}
cfg_path.write_text(json.dumps(data, indent=2), encoding="utf-8")
PY
    chmod 0600 "${HOME}/.gemini/config/mcp_config.json" || true
fi

# 3. Clone repository into /work (never leak GIT_TOKEN into argv or .git/config).
WORKDIR="${AGENT_WORKDIR:-/work}"
mkdir -p "${WORKDIR}"
cd "${WORKDIR}"

if [[ -n "${GIT_REPO_URL:-}" && ! -d "${WORKDIR}/.git" ]]; then
    ASKPASS_SCRIPT=""
    if [[ -n "${GIT_TOKEN:-}" ]]; then
        ASKPASS_SCRIPT="$(mktemp /tmp/git-askpass.XXXXXX)"
        chmod 0700 "${ASKPASS_SCRIPT}"
        cat > "${ASKPASS_SCRIPT}" <<'EOF'
#!/usr/bin/env bash
case "$1" in
    *Username*) printf '%s\n' "${GIT_USERNAME:-x-access-token}" ;;
    *)          printf '%s\n' "${GIT_TOKEN}" ;;
esac
EOF
        export GIT_ASKPASS="${ASKPASS_SCRIPT}"
        export GIT_TERMINAL_PROMPT=0
    fi

    CLONE_ARGS=(clone)
    if [[ -n "${GIT_MIRROR_PATH:-}" && -d "${GIT_MIRROR_PATH}" ]]; then
        CLONE_ARGS+=(--reference-if-able "${GIT_MIRROR_PATH}")
    fi
    if [[ -n "${GIT_REF:-}" ]]; then
        CLONE_ARGS+=(--branch "${GIT_REF}")
    fi
    CLONE_ARGS+=("${GIT_REPO_URL}" "${WORKDIR}")
    git "${CLONE_ARGS[@]}" >&2
fi

# Configure git identity for commits if not already set.
if [[ -d "${WORKDIR}/.git" ]]; then
    git config user.name >/dev/null 2>&1 || git config user.name "${GIT_AUTHOR_NAME:-Plane Agent}"
    git config user.email >/dev/null 2>&1 || git config user.email "${GIT_AUTHOR_EMAIL:-agent@plane-conductor.local}"
fi

# 4. Optional project setup command (e.g. `uv sync --frozen`, `pnpm install --frozen-lockfile`).
if [[ -n "${SETUP_CMD:-}" ]]; then
    bash -lc "${SETUP_CMD}" >&2
fi

# 5. Materialize trigger prompt from base64 env or stdin.
PROMPT_FILE="$(mktemp /tmp/agent-prompt.XXXXXX)"
chmod 0600 "${PROMPT_FILE}"
if [[ -n "${AGENT_PROMPT_B64:-}" ]]; then
    python3 -c 'import base64, os, sys; sys.stdout.buffer.write(base64.b64decode(os.environ["AGENT_PROMPT_B64"]))' > "${PROMPT_FILE}"
else
    cat > "${PROMPT_FILE}"
fi

# Scrub one-shot bootstrap env secrets before exec'ing the agent when no longer needed.
unset AGENT_PROMPT_B64

# 6. Exec the requested agent CLI (stdout = NDJSON stream directly to plane-worker).
case "${AGENT_RUNTIME}" in
    claude)
        CMD=("${CLAUDE_BINARY:-claude}" --agent "${AGENT_ROLE}" --permission-mode auto --print --output-format stream-json --verbose)
        if [[ -n "${AGENT_MODEL:-}" ]]; then
            CMD+=(--model "${AGENT_MODEL}")
        fi
        exec "${CMD[@]}" < "${PROMPT_FILE}"
        ;;
    codex)
        CMD=("${CODEX_BINARY:-codex}" exec --sandbox workspace-write -c sandbox_workspace_write.network_access=true -c 'mcp_servers.plane-tower.default_tools_approval_mode="approve"' --json --skip-git-repo-check)
        if [[ -n "${AGENT_MODEL:-}" ]]; then
            CMD+=(--model "${AGENT_MODEL}")
        fi
        CMD+=(-)
        exec "${CMD[@]}" < "${PROMPT_FILE}"
        ;;
    agy)
        PROMPT_TEXT="$(cat "${PROMPT_FILE}")"
        AGY_AGENT="${AGENT_ROLE##*:}"
        CMD=("${AGY_BINARY:-agy}" --agent "${AGY_AGENT}" --dangerously-skip-permissions --output-format stream-json)
        if [[ -n "${AGENT_MODEL:-}" ]]; then
            CMD+=(--model "${AGENT_MODEL}")
        fi
        CMD+=(--print "${PROMPT_TEXT}")
        exec "${CMD[@]}" </dev/null
        ;;
    *)
        echo "unsupported AGENT_RUNTIME: ${AGENT_RUNTIME}" >&2
        exit 2
        ;;
esac
