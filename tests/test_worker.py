# mypy: disable-error-code="arg-type, dict-item, unused-ignore, attr-defined"
"""Tests for ephemeral Docker worker daemon, load-aware WorkerPool, and Runner integration."""

from __future__ import annotations

import base64
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from typer.testing import CliRunner

from plane_conductor.cli import app as cli_app
from plane_conductor.conductor_config import ExecutionConfig, WorkspaceConfig
from plane_conductor.config import Settings
from plane_conductor.worker import (
    WorkerRunRequest,
    WorkerSettings,
    container_name_for,
    create_worker_app,
)
from plane_conductor.worker_pool import (
    WorkerNodeConfig,
    WorkerPool,
    WorkerSnapshot,
    format_workers_table,
    load_workers,
)
from tests.helpers import (
    ROOT,
    SUB,
    Harness,
    good_run,
    handoff_lines,
)

TOKEN = "w" * 40


def _fake_docker(
    tmp: Path,
    *,
    stdout_lines: list[str] | None = None,
    stderr_lines: list[str] | None = None,
    exit_code: int = 0,
    ps_rows: list[str] | None = None,
    sleep_s: float = 0.0,
) -> tuple[str, Path]:
    """Fake ``docker`` CLI recording argv + env-file snapshot and handling run/ps/rm."""
    record = tmp / "docker-calls.jsonl"
    cfg = tmp / "docker-spec.json"
    cfg.write_text(
        json.dumps(
            {
                "stdout": stdout_lines or [],
                "stderr": stderr_lines or [],
                "exit": exit_code,
                "ps": ps_rows or [],
                "sleep": sleep_s,
            }
        )
    )
    script = tmp / "fake_docker"
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys, time\n"
        f"spec = json.load(open({str(cfg)!r}))\n"
        f"rec_path = {str(record)!r}\n"
        "args = sys.argv[1:]\n"
        "env_dump = {}\n"
        "if '--env-file' in args:\n"
        "    idx = args.index('--env-file')\n"
        "    p = args[idx + 1]\n"
        "    mode = os.stat(p).st_mode & 0o777\n"
        "    for line in open(p).read().splitlines():\n"
        "        if '=' in line:\n"
        "            k, v = line.split('=', 1)\n"
        "            env_dump[k] = v\n"
        "    env_dump['__mode__'] = oct(mode)\n"
        "    env_dump['__path__'] = p\n"
        "with open(rec_path, 'a') as fh:\n"
        "    fh.write(json.dumps({'args': args, 'env': env_dump}) + '\\n')\n"
        "cmd = args[0] if args else ''\n"
        "if cmd == 'ps':\n"
        "    for r in spec['ps']:\n"
        "        sys.stdout.write(r + '\\n')\n"
        "    sys.exit(0)\n"
        "if cmd == 'rm':\n"
        "    sys.exit(0)\n"
        "if cmd == 'run':\n"
        "    for l in spec['stderr']:\n"
        "        sys.stderr.write(l + '\\n'); sys.stderr.flush()\n"
        "    for l in spec['stdout']:\n"
        "        sys.stdout.write(l + '\\n'); sys.stdout.flush()\n"
        "    if spec['sleep']:\n"
        "        time.sleep(spec['sleep'])\n"
        "    sys.exit(spec['exit'])\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return str(script), record


# ---------------------------------------------------------------------------
# Worker daemon API tests
# ---------------------------------------------------------------------------


def test_worker_auth_and_status(tmp_path: Path) -> None:
    docker, _ = _fake_docker(tmp_path)
    ws = WorkerSettings(
        worker_name="xenon-test",
        worker_max_concurrent=4,
        worker_tags=["Docker", "heavy"],
        worker_docker_binary=docker,
    )
    client = TestClient(create_worker_app(ws, token=TOKEN))

    assert client.get("/status").status_code == 401
    assert client.get("/status", headers={"Authorization": "Bearer wrong"}).status_code == 401

    resp = client.get("/status", headers={"Authorization": f"Bearer {TOKEN}"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["name"] == "xenon-test"
    assert body["active_runs"] == 0
    assert body["max_concurrent"] == 4
    assert body["available_slots"] == 4
    assert body["tags"] == ["docker", "heavy"]
    assert body["cpu_count"] >= 1


def test_worker_run_streams_ndjson_keeps_secrets_out_of_argv_and_cleans_env_file(
    tmp_path: Path,
) -> None:
    docker, record = _fake_docker(
        tmp_path,
        stdout_lines=good_run(*handoff_lines("t1", "c-1")),
        stderr_lines=["debug stderr line"],
        exit_code=0,
    )
    pkg_cache = tmp_path / "pkg"
    pkg_cache.mkdir()
    auth_dir = tmp_path / "auth"
    auth_dir.mkdir()
    ws = WorkerSettings(
        worker_name="xenon",
        worker_max_concurrent=2,
        worker_docker_binary=docker,
        worker_docker_runtime="sysbox-runc",
        worker_pkg_cache_dir=pkg_cache,
        worker_auth_dir=auth_dir,
    )
    client = TestClient(create_worker_app(ws, token=TOKEN))
    payload = {
        "run_id": "run_abc12345",
        "workspace": "qsale",
        "runtime": "agy",
        "role": "python-developer",
        "model": "gemini-neon",
        "prompt": "hello prompt",
        "image": "plane-agent-base:latest",
        "repo_url": "https://github.com/org/repo.git",
        "git_token": "ghp_super_secret_token_999",
        "tower_url": "http://host.docker.internal:8771/mcp/tower",
        "tower_token": "tower_super_secret_token_888",
        "cpus": 2.0,
        "memory_mb": 4096,
        "pids_limit": 256,
    }
    resp = client.post(
        "/runs",
        json=payload,
        headers={"Authorization": f"Bearer {TOKEN}"},
    )
    assert resp.status_code == 200
    frames = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
    channels = [f["ch"] for f in frames]
    assert "stdout" in channels and "stderr" in channels
    assert frames[-1] == {"ch": "exit", "exit_code": 0}

    # Verify docker argv & env-file hygiene.
    call = json.loads(record.read_text().splitlines()[0])
    argv: list[str] = call["args"]
    argv_joined = " ".join(argv)
    assert "ghp_super_secret_token_999" not in argv_joined
    assert "tower_super_secret_token_888" not in argv_joined
    assert "--rm" in argv and "--init" in argv
    assert "--runtime" in argv and "sysbox-runc" in argv
    assert "conductor.run_id=run_abc12345" in argv
    assert f"{pkg_cache}:/cache/pkg" in argv
    assert f"{auth_dir}:/run/agent-auth:ro" in argv
    if os.getegid() != 0:
        assert "--group-add" in argv and str(os.getegid()) in argv

    env = call["env"]
    assert env["__mode__"] == "0o600"
    assert not Path(env["__path__"]).exists()  # temp env-file removed after exit
    assert env["GIT_TOKEN"] == "ghp_super_secret_token_999"
    assert env["TOWER_TOKEN"] == "tower_super_secret_token_888"
    assert base64.b64decode(env["AGENT_PROMPT_B64"]).decode() == "hello prompt"


def test_worker_list_and_delete_runs(tmp_path: Path) -> None:
    docker, record = _fake_docker(
        tmp_path,
        ps_rows=["deadbeef1234\trun_1111\tqsale\tUp 5 minutes"],
    )
    ws = WorkerSettings(worker_name="xenon", worker_docker_binary=docker)
    client = TestClient(create_worker_app(ws, token=TOKEN))
    hdrs = {"Authorization": f"Bearer {TOKEN}"}

    r = client.get("/runs", headers=hdrs)
    assert r.status_code == 200
    assert r.json()["runs"] == [
        {
            "container_id": "deadbeef1234",
            "run_id": "run_1111",
            "workspace": "qsale",
            "status": "Up 5 minutes",
        }
    ]

    d = client.delete("/runs/run_1111", headers=hdrs)
    assert d.status_code == 200 and d.json()["removed"] is True
    last_call = json.loads(record.read_text().splitlines()[-1])
    assert last_call["args"] == ["rm", "-f", container_name_for("run_1111")]


def test_worker_request_rejects_bad_run_id_and_reserved_env() -> None:
    with pytest.raises(ValidationError):
        WorkerRunRequest(
            run_id="../bad", workspace="ws", role="dev", prompt="p", image="img:latest"
        )
    with pytest.raises(ValidationError):
        WorkerRunRequest(
            run_id="good_1234",
            workspace="ws",
            role="dev",
            prompt="p",
            image="img:latest",
            env={"TOWER_TOKEN": "override"},
        )


# ---------------------------------------------------------------------------
# WorkerPool load-aware selection & config validation
# ---------------------------------------------------------------------------


def test_worker_node_config_requires_https_except_loopback(tmp_path: Path) -> None:
    tok = tmp_path / "tok"
    tok.write_text(TOKEN)
    # Loopback literal allowed over http
    n1 = WorkerNodeConfig(name="local", url="http://127.0.0.1:8790", token_file=tok)
    assert n1.url == "http://127.0.0.1:8790"
    # Remote host over plain http rejected
    with pytest.raises(ValidationError, match="plain http"):
        WorkerNodeConfig(name="remote", url="http://node2.internal:8790", token_file=tok)
    # Remote host over https accepted
    n2 = WorkerNodeConfig(name="remote", url="https://node2.internal:8790/", token_file=tok)
    assert n2.url == "https://node2.internal:8790"


def test_load_workers_yaml(tmp_path: Path) -> None:
    tok = tmp_path / "w.token"
    tok.write_text(TOKEN)
    cfg = tmp_path / "workers.yaml"
    cfg.write_text(
        "workers:\n"
        "  - name: xenon\n"
        "    url: http://127.0.0.1:8790\n"
        "    token_file: w.token\n"
        "    tags: [Docker, heavy]\n"
    )
    nodes = load_workers(cfg)
    assert len(nodes) == 1
    assert nodes[0].name == "xenon"
    assert nodes[0].token_file == tok
    assert nodes[0].tags == ["docker", "heavy"]


async def test_worker_pool_picks_least_loaded_matching_tags() -> None:
    n_busy = WorkerNodeConfig(name="busy", url="https://busy:8790", token=TOKEN)  # type: ignore[arg-type]
    n_idle_cpu = WorkerNodeConfig(name="idle-high-cpu", url="https://a:8790", token=TOKEN)  # type: ignore[arg-type]
    n_best = WorkerNodeConfig(name="best", url="https://best:8790", token=TOKEN)  # type: ignore[arg-type]
    n_down = WorkerNodeConfig(name="down", url="https://down:8790", token=TOKEN)  # type: ignore[arg-type]

    pool = WorkerPool([n_busy, n_idle_cpu, n_best, n_down])
    now = pool._clock()
    pool._cache = {
        "busy": WorkerSnapshot(
            node=n_busy,
            healthy=True,
            active_runs=3,
            max_concurrent=4,
            available_slots=1,
            cpu_load_1m=1.0,
            cpu_count=8,
            free_ram_mb=16000,
            free_disk_gb=100.0,
            tags=frozenset({"docker"}),
            fetched_at=now,
        ),
        "idle-high-cpu": WorkerSnapshot(
            node=n_idle_cpu,
            healthy=True,
            active_runs=1,
            max_concurrent=4,
            available_slots=3,
            cpu_load_1m=6.0,
            cpu_count=8,
            free_ram_mb=16000,
            free_disk_gb=100.0,
            tags=frozenset({"docker"}),
            fetched_at=now,
        ),
        "best": WorkerSnapshot(
            node=n_best,
            healthy=True,
            active_runs=1,
            max_concurrent=4,
            available_slots=3,
            cpu_load_1m=0.5,
            cpu_count=8,
            free_ram_mb=16000,
            free_disk_gb=100.0,
            tags=frozenset({"docker", "gpu"}),
            fetched_at=now,
        ),
        "down": WorkerSnapshot(
            node=n_down,
            healthy=False,
            error="ConnectError",
            tags=frozenset({"docker"}),
            fetched_at=now,
        ),
    }

    chosen = await pool.select_worker(required_tags=["docker"])
    assert chosen is not None and chosen.node.name == "best"

    # Reserving slots on `best` shifts the next burst spawn to `idle-high-cpu`.
    pool._reserved["best"] = 2
    chosen2 = await pool.select_worker(required_tags=["docker"])
    assert chosen2 is not None and chosen2.node.name == "idle-high-cpu"

    # Tag filter that only `best` satisfies still picks `best`.
    chosen_gpu = await pool.select_worker(required_tags=["gpu"])
    assert chosen_gpu is not None and chosen_gpu.node.name == "best"

    table = format_workers_table(list(pool._cache.values()))
    assert "best" in table and "down (ConnectError)" in table


# ---------------------------------------------------------------------------
# End-to-end Runner <-> WorkerPool <-> real worker FastAPI app
# ---------------------------------------------------------------------------


async def test_runner_dispatches_to_worker_and_records_handoff_and_usage(
    tmp_path: Path, settings: Settings, workspace_config: WorkspaceConfig
) -> None:
    claude_fixture = (
        (Path(__file__).parent / "fixtures" / "claude_stream_2.1.317.ndjson")
        .read_text()
        .splitlines()
    )
    docker, record = _fake_docker(tmp_path, stdout_lines=claude_fixture, exit_code=0)
    worker_app = create_worker_app(
        WorkerSettings(
            worker_name="xenon-worker",
            worker_max_concurrent=4,
            worker_tags=["docker"],
            worker_docker_binary=docker,
        ),
        token=TOKEN,
    )
    node = WorkerNodeConfig(name="xenon-worker", url="http://127.0.0.1:8790", token=TOKEN)  # type: ignore[arg-type]

    def make_client(_n: WorkerNodeConfig) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=worker_app),
            base_url="http://127.0.0.1:8790",
        )

    pool = WorkerPool([node], client_factory=make_client)

    tower_tok = tmp_path / "tower.token"
    tower_tok.write_text("tower_secret_token_" + "x" * 30)
    git_tok = tmp_path / "git.token"
    git_tok.write_text("git_secret_token_" + "y" * 30)

    ws = workspace_config.model_copy(
        update={
            "prompts_dir": None,
            "announce_spawn": True,
            "execution": ExecutionConfig(
                backend="worker",
                image="plane-agent-base:latest",
                repo_url="https://github.com/org/repo.git",
                git_token_file=git_tok,
                setup_cmd="uv sync --frozen",
                setup_roles=["python-developer"],
                tower_url="http://host.docker.internal:8771/mcp/tower",
                tower_token_file=tower_tok,
                worker_tags=["docker"],
            ),
        }
    )

    h = Harness(tmp_path, settings, ws)
    h.runner.worker_pool = pool
    h.plane.parents[SUB] = ROOT
    h.add_trigger("rinzler", issue=SUB, root=ROOT)
    await h.settle()

    assert h.alert_reasons() == []
    assert h.slots() == 0
    handoff = h.store.one("SELECT state, comment_id FROM handoffs")
    assert handoff["state"] == "posted" and handoff["comment_id"] == "c-fixture-1"

    usage = h.store.one("SELECT * FROM run_usage")
    assert usage is not None
    assert usage["model"] == "claude-opus-5-5"
    assert usage["cache_write_tokens"] == 26070
    assert usage["status"] == "ok"

    # Docker received setup_cmd because rinzler is python-developer (in setup_roles).
    call = json.loads(record.read_text().splitlines()[0])
    assert call["env"]["SETUP_CMD"] == "uv sync --frozen"
    assert call["env"]["TOWER_URL"] == "http://host.docker.internal:8771/mcp/tower"

    # Orphan cleanup kills known runs on workers.
    orph_dir = tmp_path / "orph"
    orph_dir.mkdir()
    docker_orph, rec_orph = _fake_docker(
        orph_dir,
        ps_rows=["cid1\tknown_run_1\ttestws\tUp 1m", "cid2\tother_run_2\ttestws\tUp 1m"],
    )
    orph_app = create_worker_app(
        WorkerSettings(worker_name="xenon-worker", worker_docker_binary=docker_orph),
        token=TOKEN,
    )
    orph_pool = WorkerPool(
        [node],
        client_factory=lambda _n: httpx.AsyncClient(
            transport=httpx.ASGITransport(app=orph_app), base_url="http://127.0.0.1:8790"
        ),
    )
    killed = await orph_pool.kill_orphans({"known_run_1"})
    assert killed == 1
    rm_calls = [
        json.loads(line)["args"]
        for line in rec_orph.read_text().splitlines()
        if json.loads(line)["args"][0] == "rm"
    ]
    assert rm_calls == [["rm", "-f", container_name_for("known_run_1")]]


# ---------------------------------------------------------------------------
# Entrypoint script smoke test (real bash execution, zero Docker required)
# ---------------------------------------------------------------------------


def test_agent_entrypoint_configures_mcp_clones_repo_and_execs_cli(tmp_path: Path) -> None:
    entrypoint = (
        Path(__file__).resolve().parent.parent / "docker" / "agent-base" / "agent-entrypoint.sh"
    )
    assert entrypoint.is_file()

    # Create a tiny local git repo to clone.
    src_repo = tmp_path / "src-repo"
    src_repo.mkdir()
    git_env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "t@test.local",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "t@test.local",
    }
    subprocess.run(["git", "init", "-q", str(src_repo)], check=True, env=git_env)
    (src_repo / "README.md").write_text("hello\n")
    subprocess.run(["git", "-C", str(src_repo), "add", "."], check=True, env=git_env)
    subprocess.run(
        ["git", "-C", str(src_repo), "commit", "-q", "-m", "init"], check=True, env=git_env
    )

    # Fake claude CLI that prints received prompt + checks cloned file.
    fake_claude = tmp_path / "fake-claude"
    fake_claude.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, sys\n"
        "prompt = sys.stdin.read()\n"
        "print(json.dumps({'argv': sys.argv[1:], 'prompt': prompt, 'readme': pathlib.Path('README.md').read_text()}))\n"
    )
    fake_claude.chmod(0o755)

    home_dir = tmp_path / "home"
    work_dir = tmp_path / "work"
    env = {
        **os.environ,
        "HOME": str(home_dir),
        "AGENT_WORKDIR": str(work_dir),
        "AGENT_RUNTIME": "claude",
        "AGENT_ROLE": "python-developer",
        "AGENT_MODEL": "claude-sonnet-4-6",
        "WORKSPACE_SLUG": "qsale",
        "TOWER_URL": "http://host.docker.internal:8771/mcp/tower",
        "TOWER_TOKEN": "tok_test_value",
        "GIT_REPO_URL": str(src_repo),
        "SETUP_CMD": "touch .setup-ran",
        "AGENT_PROMPT_B64": base64.b64encode(b"Triggered as @rinzler").decode(),
        "CLAUDE_BINARY": str(fake_claude),
    }
    proc = subprocess.run(
        ["bash", str(entrypoint)],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    out = json.loads(proc.stdout.strip())
    assert out["prompt"] == "Triggered as @rinzler"
    assert out["readme"] == "hello\n"
    assert "--model" in out["argv"] and "claude-sonnet-4-6" in out["argv"]
    assert (work_dir / ".setup-ran").exists()

    # All three MCP configs dynamically generated with tower URL + headers.
    claude_cfg = json.loads((home_dir / ".claude.json").read_text())
    assert (
        claude_cfg["mcpServers"]["plane-tower"]["url"]
        == "http://host.docker.internal:8771/mcp/tower"
    )
    assert claude_cfg["mcpServers"]["plane-tower"]["headers"]["X-Plane-Workspace"] == "qsale"
    assert "plane-tower" in (home_dir / ".codex" / "config.toml").read_text()
    agy_cfg = json.loads((home_dir / ".gemini" / "config" / "mcp_config.json").read_text())
    assert (
        agy_cfg["mcpServers"]["plane-tower"]["serverUrl"]
        == "http://host.docker.internal:8771/mcp/tower"
    )
    assert agy_cfg["mcpServers"]["plane-tower"]["headers"]["X-Plane-Workspace"] == "qsale"


def test_cli_workers_when_unconfigured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("WORKERS_FILE", raising=False)
    runner = CliRunner()
    res = runner.invoke(cli_app, ["workers", "--json"])
    assert res.exit_code == 0 and json.loads(res.output) == []
