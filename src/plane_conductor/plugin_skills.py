"""Claude Code plugin skills for roles that run under ``runtime: codex``.

Codex has no ``Skill`` tool: the agent reads each ``SKILL.md`` by path. The conductor
resolves those paths from the plugins Claude Code installed for the service user
(``installed_plugins.json``), so a Codex role reads exactly the skill versions a Claude
role would load. Shape of that file (Claude Code, ``version: 2``)::

    {"version": 2, "plugins": {"<plugin>@<marketplace>": [{"installPath": "/abs/<version>",
                                                           "version": "...", "scope": "user"}]}}

Only each entry's ``installPath`` is used (the installed version, never a glob over the
plugin cache).
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from plane_conductor.conductor_config import yaml_error_position
from plane_conductor.exceptions import PluginIndexError

#: Plugin that ships the pipeline roles, their skills and ``runtimes/{codex,agy}.md``.
SDLC_PLUGIN = "sdlc-agents"
#: Skills every pipeline role needs (agent-base §3 plus the ones later rules name).
BASE_SKILLS = (
    "agent-base",
    "plane-operations",
    "artifact-templates",
    "step-execution-discipline",
    "code-review-discipline",
)
CODEX_RUNTIME_FILE = Path("runtimes") / "codex.md"
AGY_RUNTIME_FILE = Path("runtimes") / "agy.md"
#: Install scopes bound to one project (``projectPath``); others (``user``) apply everywhere.
PROJECT_SCOPES = frozenset({"project", "local"})

_YAML_FENCE = re.compile(r"^```ya?ml[^\n]*\n(.*?)^```", re.MULTILINE | re.DOTALL)
_DECLARES_SKILLS = re.compile(r"^skills_extra\s*:", re.MULTILINE)
#: The plugin marks an optional skill inside the item: ``- "django-models (optional)"``.
_OPTIONAL = re.compile(r"\s*\(optional\)\s*$", re.IGNORECASE)


@dataclass(frozen=True)
class SkillRef:
    name: str
    optional: bool


def installed_plugin_roots(index_path: Path, cwd: Path) -> dict[str, Path | None]:
    """Plugin name → its install path for an agent working in ``cwd``.

    ``None`` when the index is ambiguous for that name. An entry with a project scope
    counts only when its ``projectPath`` is ``cwd`` or an ancestor of it and then wins over
    the user-scope entry (the closest project wins); other entries apply everywhere.
    Entries of one plugin name are pooled across marketplaces; two applicable install
    paths that cannot be told apart leave the name unresolved. Raises :class:`PluginIndexError` when
    the file is missing, unreadable or not the known shape.
    """
    # bounded diagnostics, as for workspace YAML: the OS reason or the parser position,
    # never the parser's message (it can quote the file)
    try:
        raw = index_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise PluginIndexError(
            f"installed plugins index {index_path} unreadable: {exc.strerror}"
        ) from None
    except UnicodeDecodeError:
        raise PluginIndexError(f"installed plugins index {index_path} is not UTF-8") from None
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise PluginIndexError(
            f"installed plugins index {index_path}: invalid JSON at line {exc.lineno},"
            f" column {exc.colno}"
        ) from None
    # one plugin may be listed under several marketplaces: choose among all its entries
    by_name: dict[str, list[_Install]] = {}
    for key, entries in _parse_index(data, index_path).items():
        name = key.rsplit("@", 1)[0] if "@" in key else key
        by_name.setdefault(name, []).extend(entries)
    where = cwd.resolve()
    return {name: _entry_path(entries, where) for name, entries in by_name.items()}


class _Install(BaseModel):
    """One entry of ``installed_plugins.json``: only the fields this module reads."""

    # extra="ignore" on purpose: this is Claude Code's file, not our config; a field it adds
    # must not stop agents from starting
    model_config = ConfigDict(extra="ignore", frozen=True, hide_input_in_errors=True)

    install_path: str = Field(alias="installPath")
    scope: str | None = None
    project_path: str | None = Field(default=None, alias="projectPath")

    @field_validator("install_path", "project_path")
    @classmethod
    def _absolute(cls, value: str | None) -> str | None:
        if value is not None and not (value and Path(value).is_absolute()):
            raise ValueError("malformed: not an absolute path")
        return value

    @model_validator(mode="after")
    def _project_scope_has_a_project(self) -> _Install:
        if self.scope in PROJECT_SCOPES and self.project_path is None:
            raise ValueError(f"projectPath missing (required for scope {self.scope!r})")
        return self


class _Index(BaseModel):
    # extra="ignore": Claude Code's format (see _Install)
    model_config = ConfigDict(extra="ignore", hide_input_in_errors=True)

    plugins: dict[str, list[_Install]]

    @field_validator("plugins")
    @classmethod
    def _keys(cls, value: dict[str, list[_Install]]) -> dict[str, list[_Install]]:
        if any(not key for key in value):
            raise ValueError("malformed: empty plugin key")
        return value


def _parse_index(data: Any, index_path: Path) -> dict[str, list[_Install]]:
    """Validate the consumed fields once, at the load boundary (Pydantic, inputs hidden).

    An absent field is reported as *missing*, one of the wrong type or shape as
    *malformed*; both name the place (plugin key, entry index, field), never a value.
    """
    try:
        return _Index.model_validate(data).plugins
    except ValidationError as exc:
        err = exc.errors(include_input=False, include_url=False)[0]
        raise PluginIndexError(
            f"installed plugins index {index_path}: {_where(err['loc'])} {_problem(err)}"
        ) from None


def _where(loc: tuple[int | str, ...]) -> str:
    """``('plugins', 'p@m', 0, 'installPath')`` → ``'p@m'[0].installPath``."""
    if not loc:
        return "top level"
    parts = loc[1:] if loc[0] == "plugins" and len(loc) > 1 else loc
    out = ""
    for part in parts:
        if isinstance(part, int):
            out += f"[{part}]"
        elif not out:
            out = repr(part)
        else:
            out += f".{part}"
    return out


def _problem(err: Any) -> str:
    """Pydantic's own codes → ``missing`` / ``malformed: <reason>``; our validators already
    say which (their messages carry field names, never values)."""
    if err["type"] == "missing":
        return "missing"
    if err["type"] == "value_error":
        return str(err["msg"]).removeprefix("Value error, ")
    return f"malformed: {err['msg']}"


def _entry_path(entries: list[_Install], cwd: Path) -> Path | None:
    """Install path among the entries that apply to ``cwd``; ``None`` when none applies or
    the applicable ones disagree. Entries for other projects are dropped before the
    ambiguity check, so they never shadow a valid install."""
    #: (project depth or -1 for a global entry, install path, scope)
    found: list[tuple[int, Path, str | None]] = []
    for entry in entries:
        install = Path(entry.install_path)
        if entry.scope in PROJECT_SCOPES and entry.project_path is not None:
            project_path = Path(entry.project_path).resolve()
            if project_path != cwd and project_path not in cwd.parents:
                continue
            found.append((len(project_path.parts), install, entry.scope))
        else:
            found.append((-1, install, entry.scope))
    if not found:
        return None
    best = max(depth for depth, _, _ in found)
    paths = {p for depth, p, _ in found if depth == best}
    if len(paths) == 1:
        return paths.pop()
    if best >= 0:
        return None  # one project, two installs
    user = {p for depth, p, scope in found if depth == best and scope == "user"}
    return user.pop() if len(user) == 1 else None


def skill_index(roots: dict[str, Path | None]) -> dict[str, Path | None]:
    """Skill name → absolute ``SKILL.md`` over every installed plugin.

    On a name collision the :data:`SDLC_PLUGIN` skill wins; any other collision leaves the
    name unresolved (``None``) — guessing would hand the agent the wrong instructions.
    """
    own: dict[str, Path] = {}
    other: dict[str, Path | None] = {}
    for plugin, root in sorted(roots.items()):
        if root is None:
            continue
        skills_dir = root / "skills"
        try:
            children = sorted(skills_dir.iterdir())
        except OSError:
            continue
        for child in children:
            skill_md = child / "SKILL.md"
            if not skill_md.is_file():
                continue
            if plugin == SDLC_PLUGIN:
                own[child.name] = skill_md
            elif child.name in other:
                other[child.name] = None
            else:
                other[child.name] = skill_md
    return {**other, **own}


def parse_skills_extra(text: str) -> list[SkillRef]:
    """The role's ``skills_extra`` from the fenced ```` ```yaml ```` declaration in its prompt.

    The first fenced YAML block with a top-level ``skills_extra:`` is loaded with
    ``yaml.safe_load``. An item may end with ``(optional)``. No declaration → ``[]``; a
    declaration that is not valid YAML or not a list of strings raises ``ValueError``
    (the run then fails to start visibly instead of silently losing the role's skills).
    """
    for block in _YAML_FENCE.findall(text):
        if not _DECLARES_SKILLS.search(block):
            continue
        try:
            data = yaml.safe_load(block)
        except yaml.YAMLError as exc:
            # position only, as for workspace YAML: the message would quote the input
            raise ValueError(
                f"role declaration is not valid YAML{yaml_error_position(exc)}"
            ) from None
        items = data.get("skills_extra") if isinstance(data, dict) else None
        if items is None:
            return []
        if not isinstance(items, list) or not all(isinstance(i, str) for i in items):
            raise ValueError("role declaration: skills_extra must be a list of skill names")
        return _refs(items)
    return []


def _refs(raw_items: list[str]) -> list[SkillRef]:
    refs: list[SkillRef] = []
    seen: set[str] = set()
    for raw in raw_items:
        value = raw.strip()
        optional = bool(_OPTIONAL.search(value))
        name = _OPTIONAL.sub("", value).strip()
        if name and name not in seen:
            seen.add(name)
            refs.append(SkillRef(name, optional))
    return refs
