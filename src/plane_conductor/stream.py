"""Reader of the claude ``stream-json`` output (QSALE-55 SPEC §3.1, ADR-1).

Conductor is the parent of every agent and starts ``claude --output-format stream-json
--verbose``; this module turns that NDJSON into durable facts, with **no channel between
tower and conductor**:

- ``system/init`` ``mcp_servers`` → is ``plane-tower`` up (FR-2 watchdog);
- ``assistant`` ``tool_use`` + ``user`` ``tool_result`` of tower tools → the ``handoffs``
  table (FR-4), the run's "message to initiator" (FR-5) and the ``comment_id`` that later
  identifies the *source run* of a webhook trigger (FR-3).

External contract: Claude Code CLI 2.1.317, captured in
``tests/fixtures/claude_stream_2.1.317.ndjson``. Unknown shapes are ignored, never fatal;
an unknown ``init`` status falls back to "wait for the first tower call".

Registration is idempotent by ``tool_use_id`` so the journal can be replayed after a crash.
"""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Callable, Container
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from plane_conductor.conductor_config import WorkspaceConfig
from plane_conductor.exceptions import OUTCOME_UNKNOWN, TOWER_ERROR_PREFIXES
from plane_conductor.logging_config import get_logger
from plane_conductor.redaction import (
    diagnostic_text,
    error_detail,
    is_credential_field,
    redact,
)
from plane_conductor.store import Store, loads

log = get_logger(__name__)

TOWER_SERVER = "plane-tower"
TOWER_PREFIX = f"mcp__{TOWER_SERVER}__"

#: tower tool → (issue argument, target-role argument). Every one of them writes a comment
#: that mentions the initiator (``request_handoff`` only when ``target_role='initiator'``).
HANDOFF_TOOLS: dict[str, tuple[str, str]] = {
    "request_handoff": ("sub_uuid", "target_role"),
    "escalate_upstream_gap": ("my_sub_uuid", "upstream_role"),
    "post_review": ("sub_uuid", "next_role"),
    "mark_spec_approved": ("spec_sub_uuid", "next_role"),
    "post_changes": ("sub_uuid", "next_role"),
    "post_bug_report": ("test_sub_uuid", "next_role"),
}

BAD_TOWER_STATUSES = frozenset({"failed", "needs-auth", "disconnected"})

#: Events the runner reacts to (returned by :meth:`StreamRegistrar.feed`).
EV_TOWER_UP = "tower_up"
EV_TOWER_BAD = "tower_bad"
EV_TOWER_CALL = "tower_call"
#: the agent CLI reported its own failure (detail: short, redacted, one line)
EV_AGENT_ERROR = "agent_error"


def _non_neg_int(value: Any) -> int:
    """Coerce a JSON token counter to a non-negative int (0 on missing/invalid)."""
    if isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return max(0, value)
    if isinstance(value, float):
        return max(0, int(value))
    return 0


@dataclass
class TokenUsage:
    """Normalized token counts for one model or run.

    ``input_tokens`` is always **uncached** input (for Codex/OpenAI, where raw
    ``input_tokens`` includes ``cached_input_tokens``, we subtract cached input on ingest).
    ``thinking_tokens`` is an informational subset of ``output_tokens`` when reported.
    """

    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    thinking_tokens: int = 0

    @property
    def total_tokens(self) -> int:
        return (
            self.input_tokens
            + self.cache_read_tokens
            + self.cache_write_tokens
            + self.output_tokens
        )

    def add(self, other: TokenUsage) -> None:
        self.input_tokens += other.input_tokens
        self.output_tokens += other.output_tokens
        self.cache_read_tokens += other.cache_read_tokens
        self.cache_write_tokens += other.cache_write_tokens
        self.thinking_tokens += other.thinking_tokens

    def to_dict(self) -> dict[str, int]:
        return {
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_read_tokens": self.cache_read_tokens,
            "cache_write_tokens": self.cache_write_tokens,
            "thinking_tokens": self.thinking_tokens,
        }


@dataclass(frozen=True)
class UsageSummary:
    """Aggregated token usage extracted from a run's stream."""

    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    thinking_tokens: int = 0
    model: str = ""
    by_model: dict[str, dict[str, int]] = field(default_factory=dict)
    has_usage: bool = False

    @property
    def total_tokens(self) -> int:
        return (
            self.input_tokens
            + self.cache_read_tokens
            + self.cache_write_tokens
            + self.output_tokens
        )


class UsageTracker:
    """Tracks token usage across Claude, Codex, and Antigravity (``agy``) streams.

    Handles both incremental per-turn/per-step updates (so killed/timed-out runs keep partial
    usage) and authoritative final ``result`` totals (which may include subagents).
    """

    def __init__(self, default_model: str = "") -> None:
        self.default_model = default_model
        self.seen_model: str = ""
        # Claude assistant messages deduplicated by message.id -> (model, TokenUsage)
        self._claude_msgs: dict[str, tuple[str, TokenUsage]] = {}
        self._claude_anon: list[tuple[str, TokenUsage]] = []
        # Claude authoritative result (modelUsage or result.usage)
        self._claude_final_by_model: dict[str, TokenUsage] | None = None
        # Codex per-turn completed usage
        self._codex_turns: list[TokenUsage] = []
        # Antigravity per-step usage deduplicated by step_index
        self._agy_steps: dict[int, TokenUsage] = {}
        self._agy_anon: list[TokenUsage] = []
        self._agy_final: TokenUsage | None = None

    def set_model(self, model: Any) -> None:
        if isinstance(model, str) and model.strip():
            self.seen_model = model.strip()

    def record_claude_assistant(self, message: dict[str, Any]) -> None:
        model = message.get("model")
        if isinstance(model, str) and model.strip():
            self.set_model(model)
            mname = model.strip()
        else:
            mname = self.seen_model or self.default_model
        raw = message.get("usage")
        if not isinstance(raw, dict):
            return
        usage = self._parse_claude_usage(raw)
        msg_id = message.get("id")
        if isinstance(msg_id, str) and msg_id:
            self._claude_msgs[msg_id] = (mname, usage)
        else:
            self._claude_anon.append((mname, usage))

    def record_claude_result(self, event: dict[str, Any]) -> None:
        model_usage = event.get("modelUsage")
        if isinstance(model_usage, dict) and model_usage:
            by_model: dict[str, TokenUsage] = {}
            for mname, raw in model_usage.items():
                if not isinstance(mname, str) or not isinstance(raw, dict):
                    continue
                canonical = raw.get("canonicalModel")
                key = str(canonical).strip() if isinstance(canonical, str) and canonical else mname
                u = TokenUsage(
                    input_tokens=_non_neg_int(raw.get("inputTokens")),
                    output_tokens=_non_neg_int(raw.get("outputTokens")),
                    cache_read_tokens=_non_neg_int(raw.get("cacheReadInputTokens")),
                    cache_write_tokens=_non_neg_int(raw.get("cacheCreationInputTokens")),
                    thinking_tokens=_non_neg_int(raw.get("thinkingTokens")),
                )
                if key in by_model:
                    by_model[key].add(u)
                else:
                    by_model[key] = u
            if by_model:
                self._claude_final_by_model = by_model
                return
        raw = event.get("usage")
        if isinstance(raw, dict):
            mname = self.seen_model or self.default_model
            self._claude_final_by_model = {mname: self._parse_claude_usage(raw)}

    def record_codex_turn(self, raw: Any) -> None:
        if not isinstance(raw, dict):
            return
        raw_in = _non_neg_int(raw.get("input_tokens"))
        cache_read = _non_neg_int(raw.get("cached_input_tokens"))
        cache_write = _non_neg_int(raw.get("cache_write_input_tokens"))
        self._codex_turns.append(
            TokenUsage(
                input_tokens=max(0, raw_in - cache_read),
                output_tokens=_non_neg_int(raw.get("output_tokens")),
                cache_read_tokens=cache_read,
                cache_write_tokens=cache_write,
                thinking_tokens=_non_neg_int(raw.get("reasoning_output_tokens")),
            )
        )

    def record_agy_step(self, step_index: Any, raw: Any) -> None:
        if not isinstance(raw, dict):
            return
        usage = self._parse_agy_usage(raw)
        if isinstance(step_index, int) and not isinstance(step_index, bool):
            self._agy_steps[step_index] = usage
        else:
            self._agy_anon.append(usage)

    def record_agy_result(self, result: dict[str, Any]) -> None:
        self.set_model(result.get("model"))
        raw = result.get("usage")
        if isinstance(raw, dict):
            self._agy_final = self._parse_agy_usage(raw)

    @staticmethod
    def _parse_claude_usage(raw: dict[str, Any]) -> TokenUsage:
        out_details = raw.get("output_tokens_details")
        thinking = (
            _non_neg_int(out_details.get("thinking_tokens"))
            if isinstance(out_details, dict)
            else _non_neg_int(raw.get("thinking_tokens"))
        )
        return TokenUsage(
            input_tokens=_non_neg_int(raw.get("input_tokens")),
            output_tokens=_non_neg_int(raw.get("output_tokens")),
            cache_read_tokens=_non_neg_int(raw.get("cache_read_input_tokens")),
            cache_write_tokens=_non_neg_int(raw.get("cache_creation_input_tokens")),
            thinking_tokens=thinking,
        )

    @staticmethod
    def _parse_agy_usage(raw: dict[str, Any]) -> TokenUsage:
        return TokenUsage(
            input_tokens=_non_neg_int(raw.get("input_tokens")),
            output_tokens=_non_neg_int(raw.get("output_tokens")),
            cache_read_tokens=_non_neg_int(raw.get("cache_read_tokens")),
            cache_write_tokens=_non_neg_int(raw.get("cache_write_tokens")),
            thinking_tokens=_non_neg_int(raw.get("thinking_tokens")),
        )

    def summary(self) -> UsageSummary:
        by_model: dict[str, TokenUsage] = {}
        has_usage = False

        if self._claude_final_by_model is not None:
            has_usage = True
            for m, u in self._claude_final_by_model.items():
                by_model.setdefault(m, TokenUsage()).add(u)
        elif self._claude_msgs or self._claude_anon:
            has_usage = True
            for m, u in [*self._claude_msgs.values(), *self._claude_anon]:
                by_model.setdefault(m, TokenUsage()).add(u)

        if self._codex_turns:
            has_usage = True
            m = self.seen_model or self.default_model
            for u in self._codex_turns:
                by_model.setdefault(m, TokenUsage()).add(u)

        if self._agy_final is not None:
            has_usage = True
            m = self.seen_model or self.default_model
            by_model.setdefault(m, TokenUsage()).add(self._agy_final)
        elif self._agy_steps or self._agy_anon:
            has_usage = True
            m = self.seen_model or self.default_model
            for u in [*self._agy_steps.values(), *self._agy_anon]:
                by_model.setdefault(m, TokenUsage()).add(u)

        total = TokenUsage()
        for u in by_model.values():
            total.add(u)

        non_empty_models = [m for m in by_model if m]
        if len(non_empty_models) == 1:
            model = non_empty_models[0]
        elif len(non_empty_models) > 1:
            # pick the model with the most tokens as primary, keeping full breakdown in by_model
            model = max(non_empty_models, key=lambda k: by_model[k].total_tokens)
        else:
            model = self.seen_model or self.default_model

        return UsageSummary(
            input_tokens=total.input_tokens,
            output_tokens=total.output_tokens,
            cache_read_tokens=total.cache_read_tokens,
            cache_write_tokens=total.cache_write_tokens,
            thinking_tokens=total.thinking_tokens,
            model=model,
            by_model={k: v.to_dict() for k, v in by_model.items() if k},
            has_usage=has_usage,
        )


def _agy_tower_call(step: dict[str, Any]) -> tuple[str, dict[str, Any]] | None:
    """If an Antigravity ``step_update`` is a ``plane-tower`` MCP call, return ``(tool, args)``.

    Supports both direct MCP tool names (``mcp__plane-tower__<tool>``,
    ``plane-tower__<tool>``, ``plane-tower:<tool>``) and the generic ``call_mcp_tool``
    wrapper (``ServerName='plane-tower'``, ``ToolName='<tool>'``, ``Arguments={...}``).
    """
    if step.get("step_type") != "tool":
        return None
    tool_info = step.get("tool_info")
    info = tool_info if isinstance(tool_info, dict) else {}
    tool_name = str(step.get("tool_name") or info.get("name") or "")
    params = info.get("parameters")
    params_dict: dict[str, Any] = params if isinstance(params, dict) else {}

    for prefix in (TOWER_PREFIX, f"{TOWER_SERVER}__", f"{TOWER_SERVER}:"):
        if tool_name.startswith(prefix):
            return tool_name[len(prefix) :], params_dict

    if tool_name == "call_mcp_tool":
        server = (
            params_dict.get("ServerName")
            or params_dict.get("server_name")
            or params_dict.get("server")
        )
        if server == TOWER_SERVER:
            inner_tool = (
                params_dict.get("ToolName")
                or params_dict.get("tool_name")
                or params_dict.get("tool")
            )
            if isinstance(inner_tool, str) and inner_tool:
                raw_args = (
                    params_dict.get("Arguments")
                    or params_dict.get("arguments")
                    or params_dict.get("args")
                )
                return inner_tool, raw_args if isinstance(raw_args, dict) else {}
    return None


def is_tower_node(node: dict[str, Any], tower_calls: Container[str]) -> bool:
    """Is this stream object a Tower call or a Tower call's result?

    Claude: a ``tool_use`` block of a ``mcp__plane-tower__*`` tool, or the ``tool_result``
    of a call in ``tower_calls``. Codex: an ``mcp_tool_call`` item on the tower server.
    Antigravity: a ``step_update`` tool step targeting ``plane-tower``.
    The one classification registration and journal redaction share.
    """
    kind = node.get("type")
    if kind == "tool_use":
        return str(node.get("name", "")).startswith(TOWER_PREFIX)
    if kind == "tool_result":
        return str(node.get("tool_use_id", "")) in tower_calls
    if kind == "mcp_tool_call" and node.get("server") == TOWER_SERVER:
        return True
    return _agy_tower_call(node) is not None


@dataclass(frozen=True)
class ReplayResult:
    """What a journal replay left undone; the one check of the runner and recovery.

    The two are independent: a malformed line never stops the retries of a transient
    store failure on another line, and a successful retry never hides the gap.
    """

    #: a journal line is not JSON, or the parser fails on it: no replay can register it
    #: (report it); the lines after it are still registered
    gap: bool
    #: a store write failed: another replay may still register it (retry)
    retryable: bool


def replay_result(reg: StreamRegistrar) -> ReplayResult:
    return ReplayResult(gap=reg.unparsed, retryable=reg.dirty)


def record_incomplete_registration(store: Store, run_id: str, *, cause: str) -> None:
    """Best-effort durable mark that ``run_id``'s registration cannot be complete (a stream
    event was lost, or its journal cannot be fully replayed), for the outcome and recovery.
    A failed write is logged and never raised into a reader or recovery."""
    try:
        store.record_incomplete_registration(run_id)
    except sqlite3.Error as exc:
        log.error(
            "incomplete_registration_not_recorded",
            run_id=run_id,
            cause=cause,
            error=type(exc).__name__,
        )


def role_to_nickname(ws: WorkspaceConfig, role: str) -> str | None:
    """Pipeline role → nickname (same match tower uses: ``prompt_role`` minus namespace)."""
    target = role.strip().rsplit(":", 1)[-1].lower()
    for agent in ws.agents:
        if agent.prompt_role.rsplit(":", 1)[-1].lower() == target:
            return agent.nickname
    return None


def _result_text(content: Any) -> str:
    """Text of a ``tool_result`` ``content`` (a string or a list of text blocks)."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(
            str(b.get("text", ""))
            for b in content
            if isinstance(b, dict) and b.get("type") == "text"
        )
    return ""


#: Longest error text carried into a start-failure cause.
ERROR_DETAIL_MAX = 200


def _error_text(error: Any) -> str:
    """Short single-line, redacted text of an error (``{"message": ...}`` or anything).

    Every agent-error text the runner emits (start-failure cause, alert facts, run log)
    goes through here.
    """
    if error is None:
        return ""
    if isinstance(error, dict) and isinstance(error.get("message"), str):
        text = error["message"]
    elif isinstance(error, str):
        text = error
    else:
        text = json.dumps(error, default=str)
    return diagnostic_text(text, ERROR_DETAIL_MAX)


def codex_error_holder(event: dict[str, Any]) -> dict[str, Any] | None:
    """The object holding the free-text ``message`` of a Codex error, or ``None``.

    ``error`` → the event itself; ``turn.failed`` → ``event.error``; an item event →
    ``item.error`` (an MCP call that got no answer). The one place that knows where Codex
    puts error texts: the registrar reads them, the journal redacts them.
    """
    etype = event.get("type")
    if etype == "error":
        holder: Any = event
    elif etype == "turn.failed":
        holder = event.get("error")
    elif etype in ("item.started", "item.completed"):
        item = event.get("item")
        holder = item.get("error") if isinstance(item, dict) else None
    else:
        return None
    return holder if isinstance(holder, dict) else None


class StreamRegistrar:
    """Feeds one run's stream lines into the store. One instance per run attempt.

    ``dirty`` is set when a store write failed: the reader keeps draining, the runner
    replays the journal before the outcome is computed (SPEC §4.2 "registration failure").
    """

    def __init__(
        self,
        store: Store,
        run_id: str,
        workspaces: dict[str, WorkspaceConfig],
        *,
        clock: Callable[[], float] = time.time,
        default_model: str = "",
    ) -> None:
        self.store = store
        self.run_id = run_id
        self.workspaces = workspaces
        self._clock = clock
        self.tower_seen = False
        self.tower_status: str | None = None
        self.dirty = False
        self.result: dict[str, Any] | None = None
        #: last fatal agent CLI error (Codex ``turn.failed`` / ``error``, agy ``result/ERROR``)
        self.codex_error: str | None = None
        self._usage = UsageTracker(default_model=default_model)
        #: a line could not be registered by any replay: not valid JSON (its content is
        #: unknown), or the parser itself failed on it (it would fail the same way again)
        self.unparsed = False
        #: the last fed line was not registered (store error, unparseable, parser failure):
        #: the caller pairs it with that line's journal write
        self.line_failed = False
        #: ``type[/subtype]`` of the last parsed line (for the human-readable run log).
        self.last_type = ""
        self._calls: dict[str, tuple[str, dict[str, Any]]] = {}
        #: handoff calls not registered on purpose (unknown workspace or role: tower refuses
        #: them too) — their results are no registration failure
        self._skipped: set[str] = set()
        #: runner events of the line being fed; kept even when a later store write fails, so
        #: the watchdog learns about tower whatever happens to the persistence
        self._out: list[tuple[str, str]] = []
        row = store.one(
            "SELECT workspace, plane_base_url, project_id FROM runs WHERE run_id=?", (run_id,)
        )
        self._dest = (
            (row["workspace"], row["plane_base_url"], row["project_id"])
            if row is not None
            else None
        )

    # -- public ----------------------------------------------------------------

    @property
    def tower_call_ids(self) -> frozenset[str]:
        """Ids of the tower calls seen so far (their results are journaled exactly)."""
        return frozenset(self._calls)

    @property
    def usage(self) -> UsageSummary:
        """Current aggregated token usage for this run."""
        return self._usage.summary()

    def feed(self, raw: bytes | str) -> list[tuple[str, str]]:
        """Parse one NDJSON line, register what it says, return runner events."""
        text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
        text = text.strip()
        self.last_type = ""
        self.line_failed = False
        if not text:
            return []
        try:
            event = json.loads(text)
        except (ValueError, RecursionError):
            # not JSON, or nested past the parser's depth: whatever it said (a write
            # event?) was not registered
            self.unparsed = self.line_failed = True
            log.warning("stream_line_unparseable", run_id=self.run_id)
            return []
        if not isinstance(event, dict):
            return []
        self._out = []
        try:
            etype = event.get("type")
            agy_event = event.get("event") if etype is None else None
            if agy_event is not None:
                self._on_agy_event(event, str(agy_event))
            else:
                sub = event.get("subtype")
                self.last_type = f"{etype}/{sub}" if sub else str(etype)
                if etype == "system" and event.get("subtype") == "init":
                    self._on_init(event)
                elif etype == "assistant":
                    self._on_assistant(event)
                elif etype == "user":
                    self._on_blocks(event, "tool_result")
                elif etype == "result":
                    self.result = event
                    self._usage.record_claude_result(event)
                elif etype in ("item.started", "item.completed"):
                    self._on_codex_item(event, completed=etype == "item.completed")
                elif etype == "turn.completed":
                    self._usage.record_codex_turn(event.get("usage"))
                elif etype in ("turn.failed", "error"):
                    self._on_codex_error(event, turn=etype == "turn.failed")
        except (sqlite3.Error, OSError) as exc:
            self._persist_failed(exc)
        except Exception as exc:
            # a parser bug on this line: it fails a replay the same way, so it is a gap (like
            # a line that is not JSON) — never retried, never stopping the lines after it
            self.unparsed = self.line_failed = True
            log.error("stream_feed_crashed", run_id=self.run_id, error=error_detail(exc))
        return self._out

    def _persist_failed(self, exc: BaseException) -> None:
        self.dirty = self.line_failed = True
        log.error("stream_registration_failed", run_id=self.run_id, error=type(exc).__name__)

    def seed_calls(self) -> None:
        """Know the tower calls this run already registered (``handoffs``), so a result whose
        call line never reached the journal still resolves on replay."""
        for row in self.store.all(
            "SELECT tool, tool_use_id FROM handoffs WHERE run_id=?", (self.run_id,)
        ):
            self._calls.setdefault(str(row["tool_use_id"]), (str(row["tool"]), {}))

    # -- events ----------------------------------------------------------------

    def _on_codex_item(self, event: dict[str, Any], *, completed: bool) -> None:
        """``codex exec --json`` items: the final message and tower MCP calls.

        A call is registered when it starts (the handoff journal must know it even if the
        result never comes), but tower counts as working only once it *answered*. Shape of
        ``McpToolCallItem`` (codex-rs ``exec/src/exec_events.rs``, same in 0.164 and 0.172):
        ``status`` completed / failed, ``result`` (``content``, ``structured_content``) when
        the server answered — also for a tool error, which is ``status: failed`` with a
        result — and ``error.message`` with no result when the call never got an answer
        (connect, auth, MCP startup, timeout). Only that last case, before tower ever
        answered, is a bad tower; a call that hangs never completes and hits the start limit.
        """
        item = event.get("item")
        if not isinstance(item, dict):
            return
        if completed and item.get("type") == "agent_message":
            self.result = {"result": item.get("text", "")}
            self.last_type = "result/codex"
            return
        if not is_tower_node(item, self._calls):
            return
        item_id, tool = item.get("id"), item.get("tool")
        if not isinstance(item_id, str) or not item_id or not isinstance(tool, str):
            return
        # Codex item ids restart in every session; handoff ids must be unique.
        call_id = f"codex:{self.run_id}:{item_id}"
        if call_id not in self._calls:
            try:
                self._on_tool_use(
                    {
                        "type": "tool_use",
                        "name": TOWER_PREFIX + tool,
                        "id": call_id,
                        "input": item.get("arguments"),
                    },
                    confirmed=False,
                )
            except (sqlite3.Error, OSError) as exc:
                # the completion below must still reach the runner; replay re-registers
                self._persist_failed(exc)
        if not completed:
            return
        result = item.get("result")
        error = item.get("error")
        failed = item.get("status") == "failed" or error is not None
        answered = isinstance(result, dict) or not failed
        content = result.get("content") if isinstance(result, dict) else None
        if isinstance(result, dict) and isinstance(result.get("structured_content"), dict):
            content = json.dumps(result["structured_content"])
        if error is not None:
            content = json.dumps(error)
        if answered:
            self._confirm_tower_call(tool)
        elif not self.tower_seen:
            detail = f"first call failed: {tool}"
            holder = codex_error_holder(event)
            reason = _error_text(holder.get("message") if holder else None)
            self._out.append((EV_TOWER_BAD, f"{detail}: {reason}" if reason else detail))
        self._on_tool_result(
            {
                "tool_use_id": call_id,
                "content": content,
                "is_error": failed,
                # the one classification readiness uses too: a result object is tower's
                # answer; without one tower never answered, whatever the error text quotes
                "tower_answered": answered,
            }
        )

    def _on_codex_error(self, event: dict[str, Any], *, turn: bool) -> None:
        """Codex ``turn.failed`` (``{"error": {"message"}}``) / critical ``error``
        (``{"message"}``): keep a short cause for the start failure and the run log.

        ``turn.failed`` is the final word on the turn and replaces an earlier ``error``.
        """
        holder = codex_error_holder(event)
        text = _error_text(holder.get("message") if holder else None)
        if not text:
            return
        line = f"codex {'turn failed' if turn else 'error'}: {text}"
        if turn or self.codex_error is None:
            self.codex_error = line
        self._out.append((EV_AGENT_ERROR, line))

    def _on_agy_event(self, event: dict[str, Any], kind: str) -> None:
        """Antigravity CLI (``agy --output-format stream-json``) events.

        Top-level shape uses ``"event": "init" | "step_update" | "result"`` with the
        corresponding payload object under the same key.
        """
        self.last_type = f"agy/{kind}"
        if kind == "init":
            init_obj = event.get("init")
            if isinstance(init_obj, dict):
                self._usage.set_model(init_obj.get("model"))
                if isinstance(init_obj.get("mcp_servers"), list):
                    self._on_init(init_obj)
            return
        if kind == "step_update":
            step = event.get("step_update")
            if not isinstance(step, dict):
                return
            self._on_agy_step(step)
            return
        if kind == "result":
            res = event.get("result")
            if not isinstance(res, dict):
                return
            self.last_type = "result/agy"
            self.result = {"result": res.get("response", ""), "status": res.get("status")}
            self._usage.record_agy_result(res)
            status = str(res.get("status") or "").upper()
            err = res.get("error")
            if status == "ERROR" or err:
                text = _error_text(err or f"status {status}")
                if text:
                    line = f"agy error: {text}"
                    self.codex_error = line
                    self._out.append((EV_AGENT_ERROR, line))
            return
        if kind == "error":
            text = _error_text(event.get("error") or event.get("message"))
            if text:
                line = f"agy error: {text}"
                if self.codex_error is None:
                    self.codex_error = line
                self._out.append((EV_AGENT_ERROR, line))

    def _on_agy_step(self, step: dict[str, Any]) -> None:
        state = str(step.get("state") or "").upper()
        if "usage" in step:
            self._usage.record_agy_step(step.get("step_index"), step.get("usage"))
        tower_call = _agy_tower_call(step)
        if tower_call is None:
            return
        tool, args = tower_call
        step_idx = step.get("step_index")
        if step_idx is None:
            return
        call_id = f"agy:{self.run_id}:{step_idx}"
        if call_id not in self._calls:
            try:
                self._on_tool_use(
                    {
                        "type": "tool_use",
                        "name": TOWER_PREFIX + tool,
                        "id": call_id,
                        "input": args,
                    },
                    confirmed=False,
                )
            except (sqlite3.Error, OSError) as exc:
                self._persist_failed(exc)
        if state not in ("DONE", "ERROR", "FAILED"):
            return
        info = step.get("tool_info")
        info_dict = info if isinstance(info, dict) else {}
        error = info_dict.get("error") or step.get("error")
        output = info_dict.get("output")
        failed = state in ("ERROR", "FAILED") or error is not None
        has_output = output is not None and output != ""
        answered = has_output or not failed
        content: Any = output
        if error is not None and not has_output:
            content = json.dumps(error) if not isinstance(error, str) else error
        if answered:
            self._confirm_tower_call(tool)
        elif not self.tower_seen:
            detail = f"first call failed: {tool}"
            reason = _error_text(error)
            self._out.append((EV_TOWER_BAD, f"{detail}: {reason}" if reason else detail))
        self._on_tool_result(
            {
                "tool_use_id": call_id,
                "content": content,
                "is_error": failed,
                "tower_answered": answered,
            }
        )

    def _on_init(self, event: dict[str, Any]) -> None:
        self._usage.set_model(event.get("model"))
        servers = event.get("mcp_servers")
        if not isinstance(servers, list):
            return  # older CLI: fall back to the first tower call
        for srv in servers:
            if isinstance(srv, dict) and srv.get("name") == TOWER_SERVER:
                status = str(srv.get("status", ""))
                self.tower_status = status
                if status == "connected":
                    self._confirm_tower((EV_TOWER_UP, status))
                elif status in BAD_TOWER_STATUSES:
                    self._out.append((EV_TOWER_BAD, status))
                # unknown status (e.g. pending): wait for the first tower call
                return
        # tower missing from the list entirely: treat as not connected
        self.tower_status = "missing"
        self._out.append((EV_TOWER_BAD, "missing"))

    def _on_assistant(self, event: dict[str, Any]) -> None:
        message = event.get("message")
        if isinstance(message, dict):
            self._usage.record_claude_assistant(message)
        self._on_blocks(event, "tool_use")

    def _on_blocks(self, event: dict[str, Any], kind: str) -> None:
        message = event.get("message")
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, list):
            return
        for block in content:
            if not isinstance(block, dict) or block.get("type") != kind:
                continue
            if kind == "tool_use":
                self._on_tool_use(block)
            else:
                self._on_tool_result(block)

    def _confirm_tower(self, event: tuple[str, str]) -> None:
        """Tower proven to work: tell the runner first, then persist ``tower_seen``.

        The event and the in-memory flag never depend on the store write; a failed write
        marks the registrar dirty and the journal replay persists it later.
        """
        self.tower_seen = True
        self._out.append(event)
        try:
            self.store.execute("UPDATE runs SET tower_seen=1 WHERE run_id=?", (self.run_id,))
        except (sqlite3.Error, OSError) as exc:
            self._persist_failed(exc)

    def _confirm_tower_call(self, tool: str) -> None:
        """A tower call that proves tower works (Claude: the call; Codex: its success)."""
        self._confirm_tower((EV_TOWER_CALL, tool))

    def _on_tool_use(self, block: dict[str, Any], *, confirmed: bool = True) -> None:
        """Register a tower call. ``confirmed=False``: the call only started (Codex) — tower
        is not proven to work yet, so no ``tower_seen`` and no event."""
        if not is_tower_node({**block, "type": "tool_use"}, self._calls):
            return
        tool = str(block.get("name", ""))[len(TOWER_PREFIX) :]
        tool_use_id = str(block.get("id", ""))
        raw_args = block.get("input")
        args: dict[str, Any] = raw_args if isinstance(raw_args, dict) else {}
        self._calls[tool_use_id] = (tool, args)
        if confirmed:
            self._confirm_tower_call(tool)
        if tool in HANDOFF_TOOLS and tool_use_id:
            self._insert_call(tool, tool_use_id, args)

    def _insert_call(self, tool: str, tool_use_id: str, args: dict[str, Any]) -> None:
        if self._dest is None:
            return
        slug, base_url, project_id = self._dest
        override = args.get("workspace")
        if isinstance(override, str) and override:
            ws = self.workspaces.get(override)
            if ws is None:
                log.warning("handoff_workspace_unknown", run_id=self.run_id, workspace=override)
                self._skipped.add(tool_use_id)
                return
            slug, base_url, project_id = ws.workspace_slug, ws.plane_base_url, str(ws.project_id)
        ws = self.workspaces.get(slug)
        issue_arg, role_arg = HANDOFF_TOOLS[tool]
        issue_id = args.get(issue_arg)
        role = args.get(role_arg)
        target: str | None = None
        if isinstance(role, str) and role.strip() and role.strip().lower() != "initiator":
            target = role_to_nickname(ws, role) if ws is not None else None
            if target is None:
                log.warning("handoff_role_unknown", run_id=self.run_id, tool=tool, role=role)
                self._skipped.add(tool_use_id)
                return  # tower refused the call too; nothing to register
        self.store.execute(
            "INSERT OR IGNORE INTO handoffs(run_id, tool, tool_use_id, workspace, plane_base_url,"
            " project_id, issue_id, target_nickname, state, created_at)"
            " VALUES(?,?,?,?,?,?,?,?, 'called', ?)",
            (
                self.run_id,
                tool,
                tool_use_id,
                slug,
                base_url,
                project_id,
                str(issue_id) if issue_id else None,
                target,
                self._clock(),
            ),
        )

    def _on_tool_result(self, block: dict[str, Any]) -> None:
        tool_use_id = str(block.get("tool_use_id", ""))
        if not is_tower_node({**block, "type": "tool_result"}, self._calls):
            return
        call = self._calls[tool_use_id]
        if call[0] not in HANDOFF_TOOLS:
            return
        text = _result_text(block.get("content"))
        if block.get("is_error"):
            if not _tower_answered_error(text, block.get("tower_answered")):
                # no answer from tower (a client timeout, a dropped connection): Plane may
                # have committed the write. The handoff stays 'called' — in doubt (Store.in_doubt)
                log.warning("handoff_result_unknown", run_id=self.run_id, tool_use_id=tool_use_id)
                return
            with self.store.tx() as c:
                cur = c.execute(
                    "UPDATE handoffs SET state='failed' WHERE tool_use_id=? AND state='called'",
                    (tool_use_id,),
                )
                if cur.rowcount and OUTCOME_UNKNOWN in text:
                    c.execute("UPDATE runs SET in_doubt=in_doubt+1 WHERE run_id=?", (self.run_id,))
                if not cur.rowcount:
                    self._check_call_row(c, tool_use_id)
            return
        data = loads(text, None)
        comment_id = data.get("comment_id") if isinstance(data, dict) else None
        if not comment_id:
            # A "successful" result without a comment id cannot be tracked: in doubt.
            return
        with self.store.tx() as c:
            cur = c.execute(
                "UPDATE handoffs SET state='posted', comment_id=?, created_at=?"
                " WHERE tool_use_id=? AND state='called'",
                (str(comment_id), self._clock(), tool_use_id),
            )
            if cur.rowcount:
                backfill_provenance(c, str(comment_id), self.run_id)
                log.info(
                    "handoff_registered",
                    run_id=self.run_id,
                    tool=call[0],
                    comment_id=str(comment_id),
                )
            else:
                self._check_call_row(c, tool_use_id)

    def _check_call_row(self, c: sqlite3.Connection, tool_use_id: str) -> None:
        """A result matched no 'called' row. Already settled (a replay): nothing to do. No
        row at all — the call's own insert failed: this result was not registered either
        (``line_failed``), and a replay must retry it."""
        if self._dest is None or tool_use_id in self._skipped:
            return  # nothing to register: no run row, or a call skipped on purpose
        if c.execute("SELECT 1 FROM handoffs WHERE tool_use_id=?", (tool_use_id,)).fetchone():
            return
        self.dirty = self.line_failed = True
        log.error("handoff_result_without_call", run_id=self.run_id, tool_use_id=tool_use_id)


#: Keys whose values replay reads or that only name things: never redacted — on the event
#: structure only (events, items, content blocks), never inside a tool's payload.
_JOURNAL_KEEP_KEYS = frozenset(
    {
        "type",
        "subtype",
        "event",
        "id",
        "tool_use_id",
        "name",
        "server",
        "tool",
        "tool_name",
        "step_type",
        "step_index",
        "state",
        "status",
        "is_error",
        "model",
        "canonicalModel",
    }
)
#: Keys holding structured token-usage telemetry. Keys inside them frequently contain the
#: substring ``token`` (e.g. ``output_tokens_details``), which must not trip
#: :func:`is_credential_field` on dicts/lists while string values still get redacted.
_USAGE_KEYS = frozenset(
    {
        "usage",
        "modelUsage",
        "model_usage_since_last_result",
        "input_tokens_details",
        "output_tokens_details",
        "cache_creation",
    }
)
#: Keys that hold a tool's payload (arguments, input, output): everything under them is
#: free text, its keys included — ``name`` there is an argument, not the tool's name.
_PAYLOAD_KEYS = frozenset(
    {
        "input",
        "arguments",
        "parameters",
        "output",
        "aggregated_output",
        "result",
        "stdout",
        "stderr",
    }
)


def _tower_answered_error(text: str, answered: bool | None = None) -> bool:
    """``True``: the error is tower's own answer (every one carries a
    :data:`TOWER_ERROR_PREFIXES` prefix) — the write's fate is known, or flagged
    ``outcome_unknown``. ``False``: no proof tower answered (client timeout, transport, a
    client-side decoding error): the write may have happened.

    ``answered``: the CLI's own word, where its event says it (Codex: a ``result`` object
    came back) — it settles the question either way."""
    if answered is not None:
        return answered
    # tower's text *is* the error (the tool result's content): it starts with the prefix.
    # A transport error that merely quotes one is no answer.
    return text.lstrip().startswith(TOWER_ERROR_PREFIXES)


#: Tower call arguments replay reads (``_insert_call``): the issue and role of each handoff
#: tool, and the workspace override. Every other argument is free text.
_TOWER_ARGS_READ = frozenset(
    {arg for pair in HANDOFF_TOOLS.values() for arg in pair} | {"workspace"}
)


def journal_line(raw: bytes, tower_calls: Container[str] = frozenset()) -> bytes:
    """``raw`` as written to the run journal: newline-terminated, with credentials redacted
    from free text (registered secret values and the shared credential shapes).

    Kept exact — what replay reads: event / item types and ids, tool names, the MCP server
    list and, in tower calls (:func:`is_tower_node`), the handoff arguments ``_insert_call``
    reads (issue, role, workspace) and the result's ``comment_id``. Every other string —
    agent messages, other tools' input and output, the rest of a tower call's arguments
    and result, error texts — is redacted. A line with nothing to redact is kept byte for byte;
    a line that is not JSON is redacted as text (replay cannot read it anyway).
    """
    line = raw if raw.endswith(b"\n") else raw + b"\n"
    try:
        event = json.loads(line)
    except (ValueError, RecursionError):
        event = None
    if not isinstance(event, dict):
        # not an event replay reads (not JSON, too deep, a bare string or array): text
        text = line.decode("utf-8", "replace")
        clean = redact(text)
        return line if clean == text else clean.encode("utf-8", "backslashreplace")
    changed = [False]

    def scrub(node: Any, payload: bool = False, in_usage: bool = False) -> Any:
        """``payload``: inside a tool's input or output, where no key is a label."""
        if isinstance(node, str):
            clean = redact(node)
            if clean != node:
                changed[0] = True
                if OUTCOME_UNKNOWN in node and OUTCOME_UNKNOWN not in clean:
                    # a credential shape swallowed the marker replay counts doubt by
                    clean = f"{clean} {OUTCOME_UNKNOWN}"
            return clean
        if isinstance(node, list):
            return [scrub(v, payload, in_usage) for v in node]
        if not isinstance(node, dict):
            return node
        if not payload and not in_usage and is_tower_node(node, tower_calls):
            return scrub_tower(node)
        out: dict[str, Any] = {}
        for k, v in node.items():
            if in_usage:
                # Inside usage telemetry: keep known telemetry sub-objects (including keys
                # containing "token" like output_tokens_details) and numeric counters, while
                # still masking credential-named fields such as api_key or secret.
                if k in _USAGE_KEYS or k == "iterations":
                    out[k] = scrub(v, False, True)
                else:
                    out[k] = field(k, v, False, in_usage=True)
            elif not payload and (k in _JOURNAL_KEEP_KEYS or k == "mcp_servers"):
                # exact, unless a label itself carries a secret (an unknown event's subtype)
                out[k] = scrub(v) if isinstance(v, str) and redact(v) != v else v
            elif not payload and k in _USAGE_KEYS:
                out[k] = scrub(v, False, True)
            elif payload:
                # inside a payload a key is free text too (a secret can be a key)
                out[scrub(k, True)] = field(k, v, True)
            else:
                # Antigravity top-level {"event": "result", "result": {"usage": ..., "status": ...}}
                # is a structured result wrapper, not a free-text tool payload.
                is_agy_result = k == "result" and node.get("event") == "result"
                out[k] = field(k, v, k in _PAYLOAD_KEYS and not is_agy_result)
        return out

    def field(key: str, value: Any, payload: bool, *, in_usage: bool = False) -> Any:
        """A credential-named field is masked whole whatever its value (a string, or an
        object / list holding one); numbers and flags (token counts) stay. The rest is
        scrubbed."""
        if isinstance(value, str | dict | list) and value and is_credential_field(key):
            changed[0] = True
            return "[redacted]"
        return scrub(value, payload, in_usage)

    def scrub_tower(node: dict[str, Any]) -> dict[str, Any]:
        """A tower call or result: everything is scrubbed except what replay reads."""
        out: dict[str, Any] = {}
        for k, v in node.items():
            if k in _JOURNAL_KEEP_KEYS:
                # exact: replay classifies and matches tower calls by these (is_tower_node)
                out[k] = v
            elif k in ("input", "arguments") and isinstance(v, dict):
                # what replay reads stays exact; any other argument is free text, its key too
                out[k] = dict(
                    (a, x) if a in _TOWER_ARGS_READ else (scrub(a, True), field(a, x, True))
                    for a, x in v.items()
                )
            elif k == "tool_info" and isinstance(v, dict):  # Antigravity tower tool step
                out[k] = scrub_agy_tool_info(v)
            elif k == "content":  # Claude tool_result / Codex result content blocks
                out[k] = scrub_result_text(v)
            elif k == "result" and isinstance(v, dict):  # Codex
                out[k] = {
                    rk: scrub_result_obj(rv)
                    if rk == "structured_content"
                    else scrub_result_text(rv)
                    if rk == "content"
                    else field(rk, rv, True)
                    for rk, rv in v.items()
                }
            else:
                out[k] = field(k, v, True)
        return out

    def scrub_agy_tool_info(info: dict[str, Any]) -> dict[str, Any]:
        """Antigravity tower ``tool_info``: keep MCP routing keys, handoff args, comment_id."""
        out: dict[str, Any] = {}
        for k, v in info.items():
            if k == "name":
                out[k] = v
            elif k == "parameters" and isinstance(v, dict):
                params_out: dict[str, Any] = {}
                for pk, pv in v.items():
                    if pk in (
                        "ServerName",
                        "server_name",
                        "server",
                        "ToolName",
                        "tool_name",
                        "tool",
                    ):
                        params_out[pk] = pv
                    elif pk in ("Arguments", "arguments", "args") and isinstance(pv, dict):
                        params_out[pk] = dict(
                            (a, x) if a in _TOWER_ARGS_READ else (scrub(a, True), field(a, x, True))
                            for a, x in pv.items()
                        )
                    elif pk in _TOWER_ARGS_READ:
                        params_out[pk] = pv
                    else:
                        params_out[scrub(pk, True)] = field(pk, pv, True)
                out[k] = params_out
            elif k == "output":
                out[k] = scrub_result_text(v)
            else:
                out[k] = field(k, v, True)
        return out

    def scrub_result_obj(value: Any) -> Any:
        """A tower result object: ``comment_id`` stays, the rest is free text."""
        if not isinstance(value, dict):
            return scrub(value, True)
        return {k: v if k == "comment_id" else field(k, v, True) for k, v in value.items()}

    def scrub_result_text(value: Any) -> Any:
        """Result text replay parses: a JSON object keeps its ``comment_id``; plain text
        (an error, ``outcome_unknown`` included) is redacted as text."""
        if isinstance(value, list):
            return [
                {
                    bk: scrub_result_text(bv)
                    if bk == "text"
                    else bv
                    if bk == "type"
                    else field(bk, bv, True)
                    for bk, bv in b.items()
                }
                if isinstance(b, dict) and isinstance(b.get("text"), str)
                else scrub(b, True)
                for b in value
            ]
        if not isinstance(value, str):
            return scrub(value)
        try:
            data = json.loads(value)
        except ValueError:
            return scrub(value)
        if not isinstance(data, dict):
            return scrub(value)
        before = changed[0]
        changed[0] = False
        clean = scrub_result_obj(data)
        dirty, changed[0] = changed[0], before or changed[0]
        return json.dumps(clean, ensure_ascii=False) if dirty else value

    cleaned = scrub(event)
    if not changed[0]:
        return line
    # a lone surrogate (valid escaped JSON) is not UTF-8: keep it escaped, never fail
    return json.dumps(cleaned, ensure_ascii=False).encode("utf-8", "backslashreplace") + b"\n"


def backfill_provenance(conn: sqlite3.Connection, comment_id: str, run_id: str) -> None:
    """A tool result registered *after* its webhook arrived: give the trigger its source run.

    Unstarted triggers get ``source_run_id`` (the Dispatcher applies merge/defer rules on its
    next tick); an already started one adds the source to its slot's ``covered_sources``.
    """
    conn.execute(
        "UPDATE triggers SET source_run_id=? WHERE comment_id=? AND source_run_id IS NULL"
        " AND state IN ('received','new','deferred','queued')",
        (run_id, comment_id),
    )
    for row in conn.execute(
        "SELECT id, workspace, nickname, root_id FROM triggers"
        " WHERE comment_id=? AND source_run_id IS NULL AND state='running'",
        (comment_id,),
    ).fetchall():
        conn.execute("UPDATE triggers SET source_run_id=? WHERE id=?", (run_id, row["id"]))
        slot = conn.execute(
            "SELECT covered_sources FROM slots WHERE workspace=? AND nickname=? AND root_id=?",
            (row["workspace"], row["nickname"], row["root_id"]),
        ).fetchone()
        if slot is not None:
            covered = loads(slot["covered_sources"], [])
            if run_id not in covered:
                covered.append(run_id)
                conn.execute(
                    "UPDATE slots SET covered_sources=? WHERE workspace=? AND nickname=?"
                    " AND root_id=?",
                    (json.dumps(covered), row["workspace"], row["nickname"], row["root_id"]),
                )


def replay_journal(
    store: Store,
    run_id: str,
    workspaces: dict[str, WorkspaceConfig],
    journal: Path,
    *,
    default_model: str = "",
) -> StreamRegistrar:
    """Re-register everything the journal of ``run_id`` says (idempotent). Used after a crash
    and for runs whose live registration hit a store error."""
    reg = StreamRegistrar(store, run_id, workspaces, default_model=default_model)
    try:
        reg.seed_calls()
    except sqlite3.Error as exc:
        # a store error like any line's: the replay is retryable, the lines still go
        reg._persist_failed(exc)
    try:
        with journal.open("rb") as fh:
            for line in fh:
                reg.feed(line)
    except FileNotFoundError:
        pass
    return reg
