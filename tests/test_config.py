"""Reliability settings (QSALE-55 NFR-2): every retry and limit is configurable and validated."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from plane_conductor.config import Settings


def test_state_dir_defaults_to_an_absolute_dir_under_log_dir(tmp_path: Path) -> None:
    s = Settings(_env_file=None, log_dir=tmp_path / "logs")  # type: ignore[call-arg]
    assert s.state_dir == tmp_path / "logs" / "state" and s.state_dir.is_absolute()


def test_explicit_state_dir_is_kept_absolute(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    s = Settings(_env_file=None, state_dir=Path("st"))  # type: ignore[call-arg]
    assert s.state_dir == tmp_path / "st"


def test_queue_age_must_exceed_session_timeout() -> None:
    with pytest.raises(ValidationError, match="queue_max_age_seconds"):
        Settings(_env_file=None, queue_max_age_seconds=100, session_timeout_seconds=3600)  # type: ignore[call-arg]


def test_documented_defaults() -> None:
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert s.start_retries == 3 and s.start_retry_backoff_seconds == [5, 15, 45]
    assert s.start_no_tower_timeout_seconds == 180
    assert (s.handoff_ack_seconds, s.handoff_max_retries) == (300, 3)
    assert s.queue_max_age_seconds == 5400 and s.alert_max_attempts == 20


def test_codex_sandbox_settings_load_from_the_env_file_as_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for var in ("CODEX_WRITABLE_ROOTS", "CODEX_ENV"):
        monkeypatch.delenv(var, raising=False)
    env_file = tmp_path / "runtime.env"
    env_file.write_text(
        'CODEX_WRITABLE_ROOTS=\'["/home/u/e2e-stands", "/run/user/1000/fnm"]\'\n'
        'CODEX_ENV=\'{"GIT_SSH_COMMAND": "ssh -F /home/u/.ssh/config"}\'\n'
    )
    s = Settings(_env_file=env_file)  # type: ignore[call-arg]
    assert s.codex_writable_roots == [Path("/home/u/e2e-stands"), Path("/run/user/1000/fnm")]
    assert s.codex_env == {"GIT_SSH_COMMAND": "ssh -F /home/u/.ssh/config"}


def test_codex_sandbox_settings_default_to_nothing_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in ("CODEX_WRITABLE_ROOTS", "CODEX_ENV"):
        monkeypatch.delenv(var, raising=False)
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert s.codex_writable_roots == [] and s.codex_env == {}


def test_codex_writable_roots_must_be_absolute() -> None:
    with pytest.raises(ValidationError, match="must be absolute"):
        Settings(_env_file=None, codex_writable_roots=[Path("e2e-stands")])  # type: ignore[call-arg]


@pytest.mark.parametrize(
    "key",
    [
        "CONDUCTOR_RUN_ID",
        "WORKSPACE_SLUG",
        "WORKBENCH_DRIVER",
        "TMUX",
        "CODEX_ENV",
        "codex_writable_roots",
    ],
)
def test_codex_env_cannot_replace_the_run_markers(key: str) -> None:
    with pytest.raises(ValidationError, match="codex_env cannot set"):
        Settings(_env_file=None, codex_env={key: "x"})  # type: ignore[call-arg]


def test_codex_env_error_never_echoes_the_values() -> None:
    with pytest.raises(ValidationError) as err:
        Settings(_env_file=None, codex_env={"TMUX": "x", "API_TOKEN": "s3cret"})  # type: ignore[call-arg]
    assert "s3cret" not in str(err.value) and "s3cret" not in repr(err.value)


@pytest.mark.parametrize(
    "env",
    [{"": "x"}, {"A=B": "x"}, {"A": "x\0y"}, {"A": "x\ud800"}],
    ids=["empty-key", "eq-in-key", "nul-in-value", "lone-surrogate"],
)
def test_codex_env_rejects_what_a_process_environment_cannot_hold(env: dict[str, str]) -> None:
    with pytest.raises(ValidationError, match="cannot hold"):
        Settings(_env_file=None, codex_env=env)  # type: ignore[call-arg]
