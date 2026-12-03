"""Skill paths for ``runtime: codex`` roles, resolved from Claude Code's installed plugins."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from plane_conductor.plugin_skills import (
    PluginIndexError,
    SkillRef,
    installed_plugin_roots,
    parse_skills_extra,
    skill_index,
)
from tests.helpers import fake_plugins


def test_parse_skills_extra_handles_quotes_comments_and_optional() -> None:
    text = (
        "# Role\n\n```yaml\nrole_slug: django-developer\nskills_extra:\n"
        '  - "documentation-discipline"\n'
        '  - "insecure-defaults"             # Trail of Bits — fail-open (external)\n'
        "  - secure-code-guardian\n"
        "  - 'django-models (optional)'\n"
        '  - "insecure-defaults"\n'
        'artifact_label:  "artifact:backend"\n```\n\n'
        "Prose after the block:\nskills_extra:\n  - not-a-skill\n"
    )
    assert parse_skills_extra(text) == [
        SkillRef("documentation-discipline", False),
        SkillRef("insecure-defaults", False),
        SkillRef("secure-code-guardian", False),
        SkillRef("django-models", True),
    ]


def test_parse_skills_extra_reads_the_fenced_declaration_only() -> None:
    text = (
        "```yaml\nrole_slug: designer\n```\n"
        '```yaml\nskills_extra:\n  - "ux-design-discipline"\n'
        "# Optional: open-design skills are not listed here\n"
        'artifact_label: "artifact:design"\n```\n'
    )
    assert parse_skills_extra(text) == [SkillRef("ux-design-discipline", False)]
    assert parse_skills_extra('```yml\nskills_extra: ["a", b]  # note\n```\n') == [
        SkillRef("a", False),
        SkillRef("b", False),
    ]
    assert parse_skills_extra("# no declaration\nskills_extra:\n  - x\n") == []
    assert parse_skills_extra("```yaml\nskills_extra:\n```\n") == []


@pytest.mark.parametrize(
    "block", ["skills_extra: [a\n", "skills_extra: a-string\n", "skills_extra:\n  - {a: 1}\n"]
)
def test_malformed_declaration_raises(block: str) -> None:
    with pytest.raises(ValueError, match="role declaration"):
        parse_skills_extra(f"```yaml\n{block}```\n")


def test_roots_use_install_path_and_mark_ambiguous_names(tmp_path: Path) -> None:
    index = tmp_path / "installed_plugins.json"
    index.write_text(
        json.dumps(
            {
                "version": 2,
                "plugins": {
                    "sdlc-agents@m": [
                        {"scope": "user", "installPath": "/p/sdlc/0.7.8"},
                    ],
                    "dup@one": [{"scope": "user", "installPath": "/p/dup/1"}],
                    "dup@two": [{"scope": "user", "installPath": "/p/dup/2"}],
                    "two-users@m": [
                        {"scope": "managed", "installPath": "/p/a"},
                        {"scope": "managed", "installPath": "/p/b"},
                    ],
                },
            }
        )
    )
    assert installed_plugin_roots(index, tmp_path) == {
        "sdlc-agents": Path("/p/sdlc/0.7.8"),
        "dup": None,
        "two-users": None,
    }


def test_project_scope_counts_only_for_its_project_and_wins_there(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = repo / ".claude" / "worktrees" / "task"
    other = tmp_path / "other"
    for d in (worktree, other):
        d.mkdir(parents=True)
    index = tmp_path / "installed_plugins.json"
    index.write_text(
        json.dumps(
            {
                "version": 2,
                "plugins": {
                    "sdlc-agents@m": [
                        {"scope": "user", "installPath": "/p/sdlc/user"},
                        {"scope": "project", "projectPath": str(repo), "installPath": "/p/repo"},
                        {"scope": "local", "projectPath": str(other), "installPath": "/p/other"},
                    ],
                    "only-project@m": [
                        {"scope": "project", "projectPath": str(other), "installPath": "/p/op"},
                    ],
                    "nested@m": [
                        {"scope": "project", "projectPath": str(repo), "installPath": "/p/n1"},
                        {"scope": "local", "projectPath": str(worktree), "installPath": "/p/n2"},
                    ],
                    "clash@m": [
                        {"scope": "project", "projectPath": str(repo), "installPath": "/p/c1"},
                        {"scope": "local", "projectPath": str(repo), "installPath": "/p/c2"},
                    ],
                },
            }
        )
    )
    assert installed_plugin_roots(index, repo) == {
        "sdlc-agents": Path("/p/repo"),
        "only-project": None,
        "nested": Path("/p/n1"),
        "clash": None,
    }
    in_worktree = installed_plugin_roots(index, worktree)
    assert in_worktree["sdlc-agents"] == Path("/p/repo")  # an ancestor project counts
    assert in_worktree["nested"] == Path("/p/n2")  # the closest project wins
    assert installed_plugin_roots(index, tmp_path)["sdlc-agents"] == Path("/p/sdlc/user")
    assert installed_plugin_roots(index, other)["only-project"] == Path("/p/op")


@pytest.mark.parametrize("content", [None, "not json", '{"version": 2}', "[]"])
def test_unusable_index_raises(tmp_path: Path, content: str | None) -> None:
    index = tmp_path / "installed_plugins.json"
    if content is not None:
        index.write_text(content)
    with pytest.raises(PluginIndexError):
        installed_plugin_roots(index, tmp_path)


def test_skill_index_prefers_the_agent_plugin_and_drops_other_collisions(
    tmp_path: Path,
) -> None:
    index = tmp_path / "installed_plugins.json"
    roots = fake_plugins(
        index,
        tmp_path / "cache",
        sdlc_skills=("agent-base", "shared"),
        other={"a": ("shared", "clash", "only-a"), "b": ("clash",)},
    )
    (roots["b"] / "skills" / "no-skill-md").mkdir()
    skills = skill_index(installed_plugin_roots(index, tmp_path))
    assert skills == {
        "agent-base": roots["sdlc-agents"] / "skills" / "agent-base" / "SKILL.md",
        "shared": roots["sdlc-agents"] / "skills" / "shared" / "SKILL.md",
        "clash": None,
        "only-a": roots["a"] / "skills" / "only-a" / "SKILL.md",
    }


def test_out_of_scope_install_under_another_marketplace_does_not_shadow_the_user_install(
    tmp_path: Path,
) -> None:
    repo, other = tmp_path / "repo", tmp_path / "other"
    index = tmp_path / "installed_plugins.json"
    index.write_text(
        json.dumps(
            {
                "version": 2,
                "plugins": {
                    "sdlc-agents@main": [{"scope": "user", "installPath": "/p/user"}],
                    "sdlc-agents@fork": [
                        {"scope": "project", "projectPath": str(other), "installPath": "/p/fork"}
                    ],
                    "tool@a": [{"scope": "user", "installPath": "/p/tool-a"}],
                    "tool@b": [
                        {"scope": "project", "projectPath": str(repo), "installPath": "/p/tool-b"}
                    ],
                },
            }
        )
    )
    roots = installed_plugin_roots(index, repo)
    assert roots["sdlc-agents"] == Path("/p/user")
    # an applicable project install under another marketplace wins like one under the same key
    assert roots["tool"] == Path("/p/tool-b")
    assert installed_plugin_roots(index, other)["sdlc-agents"] == Path("/p/fork")


def test_yaml_error_reports_the_position_not_the_input() -> None:
    with pytest.raises(ValueError) as info:
        parse_skills_extra('```yaml\nskills_extra: [a\ntoken: "s3cr3t-value\n```\n')
    message = str(info.value)
    assert "line" in message and "column" in message
    assert "s3cr3t" not in message and info.value.__cause__ is None


def test_index_errors_carry_bounded_diagnostics(tmp_path: Path) -> None:
    index = tmp_path / "installed_plugins.json"
    with pytest.raises(PluginIndexError) as missing:
        installed_plugin_roots(index, tmp_path)
    assert str(missing.value).endswith("No such file or directory")
    index.write_text('{"plugins": {"secret-value-xyz": ')
    with pytest.raises(PluginIndexError) as broken:
        installed_plugin_roots(index, tmp_path)
    message = str(broken.value)
    assert "line 1, column" in message and "secret-value-xyz" not in message
    assert broken.value.__cause__ is None


@pytest.mark.parametrize(
    ("plugins", "expected"),
    [
        pytest.param(None, "'plugins' missing", id="no-plugins"),
        pytest.param([], "'plugins' malformed", id="plugins-not-object"),
        pytest.param(
            {"p@m": {}}, "'p@m' malformed: Input should be a valid list", id="entries-not-list"
        ),
        pytest.param({"p@m": ["x"]}, "'p@m'[0] malformed", id="entry-not-object"),
        pytest.param({"p@m": [{"scope": "user"}]}, "'p@m'[0].installPath missing", id="no-path"),
        pytest.param(
            {"p@m": [{"installPath": "rel/secret-ish"}]},
            "'p@m'[0].installPath malformed: not an absolute path",
            id="relative-path",
        ),
        pytest.param(
            {"p@m": [{"installPath": "/p", "scope": 3}]},
            "'p@m'[0].scope malformed",
            id="scope-not-string",
        ),
        pytest.param(
            {"p@m": [{"installPath": "/p", "scope": "project"}]},
            "'p@m'[0] projectPath missing",
            id="project-without-path",
        ),
    ],
)
def test_index_fields_are_validated_at_load(tmp_path: Path, plugins: object, expected: str) -> None:
    index = tmp_path / "installed_plugins.json"
    data: dict[str, object] = {"version": 2}
    if plugins is not None:
        data["plugins"] = plugins
    index.write_text(json.dumps(data))
    with pytest.raises(PluginIndexError) as info:
        installed_plugin_roots(index, tmp_path)
    assert expected in str(info.value)
    assert "secret-ish" not in str(info.value)
