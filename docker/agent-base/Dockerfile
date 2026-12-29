# Universal ephemeral agent base image for plane-worker.
#
# Contains git, Python (uv), Node.js (pnpm), common CLI tools, and optional
# Claude Code / Codex / Antigravity CLIs. Per-project images can extend this
# image (`FROM ghcr.io/<org>/plane-agent-base:latest`) to pre-bake heavy
# toolchains (Playwright, Android SDK, Rust, etc.) without touching any host.
#
# Build:
#   docker build -t plane-agent-base:local docker/agent-base
#
# Optional build args to toggle CLI installs:
#   --build-arg INSTALL_CLAUDE=1
#   --build-arg INSTALL_CODEX=1
#   --build-arg INSTALL_AGY=0

FROM debian:bookworm-slim AS base

ARG INSTALL_CLAUDE=1
ARG INSTALL_CODEX=1
ARG INSTALL_AGY=0
ARG NODE_MAJOR=22

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    PIP_NO_CACHE_DIR=0 \
    UV_CACHE_DIR=/cache/pkg/uv \
    PIP_CACHE_DIR=/cache/pkg/pip \
    PNPM_STORE_DIR=/cache/pkg/pnpm \
    npm_config_cache=/cache/pkg/npm \
    GOMODCACHE=/cache/pkg/go \
    CARGO_HOME=/cache/pkg/cargo

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        curl \
        git \
        gnupg \
        jq \
        openssh-client \
        python3 \
        python3-venv \
        ripgrep \
        tini \
    && mkdir -p /etc/apt/keyrings \
    && curl -fsSL "https://deb.nodesource.com/gpgkey/nodesource-repo.gpg.key" \
        | gpg --dearmor -o /etc/apt/keyrings/nodesource.gpg \
    && echo "deb [signed-by=/etc/apt/keyrings/nodesource.gpg] https://deb.nodesource.com/node_${NODE_MAJOR}.x nodistro main" \
        > /etc/apt/sources.list.d/nodesource.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends nodejs \
    && corepack enable \
    && corepack prepare pnpm@latest --activate \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Install uv (fast Python package & virtualenv manager)
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

# Install agent CLIs according to build flags
RUN if [ "${INSTALL_CLAUDE}" = "1" ]; then \
        npm install -g @anthropic-ai/claude-code; \
    fi \
    && if [ "${INSTALL_CODEX}" = "1" ]; then \
        npm install -g @openai/codex; \
    fi \
    && if [ "${INSTALL_AGY}" = "1" ]; then \
        curl -fsSL https://antigravity.google/install.sh | bash || true; \
    fi

# Non-root unprivileged agent user
RUN useradd --create-home --shell /bin/bash --uid 10001 agent \
    && mkdir -p /work /cache/git /cache/pkg /opt/plane-agent \
    && chown -R agent:agent /work /opt/plane-agent

COPY agent-entrypoint.sh /usr/local/bin/agent-entrypoint
RUN chmod 0755 /usr/local/bin/agent-entrypoint

USER agent
WORKDIR /work

ENTRYPOINT ["/usr/bin/tini", "-s", "--", "/usr/local/bin/agent-entrypoint"]
