from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

from .codex_accounts import CodexAccountPool, CodexAccountSlot
from .codex_adapter import NativeCliAdapter, _SessionState
from .engine import (
    AdapterError,
    CapabilitySupport,
    JobRuntime,
    ProcessRunnerError,
    ProviderCapability,
    ProviderHealth,
    ProviderHealthState,
    RuntimeEvent,
    RuntimeEventKind,
    _reject_json_constant,
    _unique_json_object,
    run_process,
)
from .logging_setup import redact_text

_READ_TOOLS = ("Read", "Grep", "Glob")
_WRITE_TOOLS = ("Edit", "Write")
_PROTECTED = (".git", ".claude", ".codex", ".agents", ".mcp.json", ".env")
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}\Z")
_FLAGS = (
    "--restricted",
    "--safe-mode",
    "--strict-mcp-config",
    "--mcp-config",
    "--settings",
    "--tools",
    "--permission-mode",
    "--disable-slash-commands",
    "--no-chrome",
    "--output-format",
    "--resume",
    "--json-schema",
)


class ClaudeProtocolError(RuntimeError):
    """Claude did not honor its expected stream or session contract."""


def _object(data: bytes) -> dict:
    value = json.loads(
        data, object_pairs_hook=_unique_json_object, parse_constant=_reject_json_constant
    )
    if not isinstance(value, dict):
        raise ValueError("Claude response is invalid.")
    return value


def _tools(state: _SessionState) -> tuple[str, ...]:
    if not state.workspace_tools:
        return ()
    return _READ_TOOLS + (_WRITE_TOOLS if state.writable_roots else ())


class ClaudeEventTranslator:
    def __init__(self, state: _SessionState, max_line_bytes: int) -> None:
        self.state = state
        self.max_line_bytes = max_line_bytes
        self.session_id: str | None = None
        self.completion_status: str | None = None
        self.next_sequence = state.next_sequence
        self.calls: dict[str, str] = {}
        self.seen_text = False

    def event(self, kind: RuntimeEventKind, payload: Mapping) -> RuntimeEvent:
        event = RuntimeEvent(
            self.state.job_id,
            self.next_sequence,
            JobRuntime.CLAUDE,
            datetime.now(UTC),
            kind,
            payload,
        )
        self.next_sequence += 1
        return event

    def error(self, code: str, message: str) -> tuple[RuntimeEvent, ...]:
        return (
            self.event(
                RuntimeEventKind.ERROR, {"code": code, "message": message, "retryable": False}
            ),
        )

    def complete(self, status: str) -> tuple[RuntimeEvent, ...]:
        if self.completion_status is not None:
            return ()
        self.completion_status = status
        return (self.event(RuntimeEventKind.COMPLETION, {"status": status}),)

    def feed(self, line: bytes) -> tuple[RuntimeEvent, ...]:
        if not line.strip() or self.completion_status is not None:
            return ()
        if len(line) > self.max_line_bytes:
            raise ClaudeProtocolError("Claude stream envelope is too large.")
        value = _object(line)
        kind = value.get("type")
        if kind == "system" and value.get("subtype") == "init":
            identity, tools = value.get("session_id"), value.get("tools")
            previous = self.state.session
            if (
                self.session_id is not None
                or not isinstance(identity, str)
                or not _ID.fullmatch(identity)
                or (previous is not None and previous.session_id != identity)
                or value.get("cwd") != str(self.state.worktree)
                or not isinstance(tools, list)
                or any(tool not in _tools(self.state) for tool in tools)
                or value.get("mcp_servers")
                or value.get("plugins")
            ):
                raise ClaudeProtocolError("Claude session does not match its scoped launch.")
            self.session_id = identity
            return ()
        if kind not in {"assistant", "user", "result"}:
            return ()
        if self.session_id is None or value.get("session_id") != self.session_id:
            raise ClaudeProtocolError("Claude stream has no matching session.")
        if kind == "result":
            return self.result(value)
        message = value.get("message")
        if not isinstance(message, dict) or not isinstance(message.get("content"), list):
            raise ClaudeProtocolError("Claude message is invalid.")
        return tuple(event for part in message["content"] for event in self.content(kind, part))

    def content(self, kind: str, part: object) -> tuple[RuntimeEvent, ...]:
        if not isinstance(part, dict):
            raise ClaudeProtocolError("Claude content block is invalid.")
        if kind == "assistant" and part.get("type") == "text":
            content = part.get("text")
            if isinstance(content, str) and content and not self.state.structured:
                self.seen_text = True
                return (
                    self.event(
                        RuntimeEventKind.TEXT, {"text": redact_text(content.replace("\0", " "))}
                    ),
                )
        if kind == "assistant" and part.get("type") == "tool_use":
            call_id, name = part.get("id"), part.get("name")
            if (
                not isinstance(call_id, str)
                or not _ID.fullmatch(call_id)
                or call_id in self.calls
                or name not in _tools(self.state)
            ):
                raise ClaudeProtocolError("Claude reported a tool outside its grant.")
            self.calls[call_id] = name
            return (
                self.event(
                    RuntimeEventKind.TOOL, {"call_id": call_id, "name": name, "status": "started"}
                ),
            )
        if kind == "user" and part.get("type") == "tool_result":
            call_id = part.get("tool_use_id")
            if isinstance(call_id, str) and call_id in self.calls:
                name = self.calls.pop(call_id)
                status = "failed" if part.get("is_error") is True else "completed"
                return (
                    self.event(
                        RuntimeEventKind.TOOL, {"call_id": call_id, "name": name, "status": status}
                    ),
                )
        return ()

    def result(self, value: dict) -> tuple[RuntimeEvent, ...]:
        if value.get("subtype") != "success" or value.get("is_error") is not False:
            return (
                *self.error("claude_turn_failed", "Claude reported an unsuccessful turn."),
                *self.complete("failed"),
            )
        events = []
        if self.state.structured:
            structured = value.get("structured_output")
            if not isinstance(structured, dict):
                raise ClaudeProtocolError("Claude did not return the required JSON object.")
            events.append(
                self.event(
                    RuntimeEventKind.TEXT,
                    {"text": redact_text(json.dumps(structured, ensure_ascii=False))},
                )
            )
        elif not self.seen_text and isinstance(value.get("result"), str) and value["result"]:
            events.append(
                self.event(
                    RuntimeEventKind.TEXT, {"text": redact_text(value["result"].replace("\0", " "))}
                )
            )
        usage = value.get("usage")
        if isinstance(usage, dict):
            counts = {field: usage.get(field) for field in ("input_tokens", "output_tokens")}
            counts = {
                field: count if type(count) is int and count >= 0 else None
                for field, count in counts.items()
            }
            events.append(self.event(RuntimeEventKind.USAGE, {**counts, "cost_usd": None}))
        return (*events, *self.complete("completed"))


class ClaudeAdapter(NativeCliAdapter):
    """Run an operator installed Claude Code CLI with explicit scoped tools."""

    runtime = JobRuntime.CLAUDE
    provider_name = "Claude"
    _protocol_error = ClaudeProtocolError
    _support = {
        capability: CapabilitySupport.SUPPORTED
        for capability in (
            ProviderCapability.PLAN,
            ProviderCapability.TOOLS,
            ProviderCapability.FILES,
            ProviderCapability.STREAMING,
            ProviderCapability.STRUCTURED_OUTPUT,
        )
    }

    def __init__(
        self,
        accounts: CodexAccountPool,
        *,
        executable: str = "claude",
        max_turns: int | None = None,
        **options,
    ) -> None:
        super().__init__(accounts, executable=executable, **options)
        self._max_turns = max_turns

    def _environment(self, slot: CodexAccountSlot) -> dict[str, str]:
        environment = {
            key: os.environ[key]
            for key in ("HOME", "PATH", "LANG", "LC_ALL", "TMPDIR")
            if key in os.environ
        }
        environment.setdefault("PATH", os.defpath)
        environment.update(
            CLAUDE_CONFIG_DIR=str(slot.home),
            ENABLE_CLAUDEAI_MCP_SERVERS="false",
            DISABLE_TELEMETRY="1",
            DISABLE_AUTOUPDATER="1",
        )
        return environment

    async def check_compatibility(self) -> bool:
        try:
            probe = await run_process(
                (self._executable, "--help"),
                cwd=Path.cwd(),
                env=self._environment(self._accounts.slots[0]),
                timeout=self._login_timeout,
            )
        except ProcessRunnerError:
            return False
        return probe.returncode == 0 and all(flag.encode() in probe.stdout for flag in _FLAGS)

    async def health(self) -> ProviderHealth:
        match = await self._authenticated(self._accounts.slots[0])
        return ProviderHealth(
            ProviderHealthState.AVAILABLE if match else ProviderHealthState.UNAVAILABLE,
            datetime.now(UTC),
        )

    async def _authenticated(self, slot: CodexAccountSlot) -> bool:
        if not slot.home.is_dir() or slot.home.resolve() != slot.home:
            return False
        try:
            status = await run_process(
                (self._executable, "auth", "status"),
                cwd=slot.home,
                env=self._environment(slot),
                timeout=self._login_timeout,
            )
            value = _object(status.stdout)
        except (ProcessRunnerError, ValueError, RecursionError):
            return False
        return (
            status.returncode == 0
            and value.get("loggedIn") is True
            and value.get("authMethod") == "claude.ai"
            and value.get("configDirectory") == str(slot.home)
        )

    def _translator(self, state: _SessionState) -> ClaudeEventTranslator:
        return ClaudeEventTranslator(state, self._max_line_bytes)

    def _start_command(self, state: _SessionState) -> tuple[str, ...]:
        deny = ["Bash", "PowerShell", "WebFetch", "WebSearch", "Agent", "mcp__*"]
        allow = []
        if state.workspace_tools:
            if any(
                any(character in str(path) for character in "*?[]()\\")
                for path in (state.worktree, *state.writable_roots, *state.preserved)
            ):
                raise AdapterError("Claude requires literal paths for its file rules.")
            protected = [state.worktree / name for name in _PROTECTED]
            for path in protected:
                deny += [
                    f"Read(/{path})",
                    f"Read(/{path}/**)",
                    f"Edit(/{path})",
                    f"Edit(/{path}/**)",
                ]
            for path in state.preserved:
                deny += [f"Edit(/{path})", f"Edit(/{path}/**)"]
            allow.append(f"Read(/{state.worktree}/**)")
            allow += [f"Edit(/{path}/**)" for path in state.writable_roots]
        settings = json.dumps(
            {
                "disableAllHooks": True,
                "disableClaudeAiConnectors": True,
                "permissions": {
                    "allow": allow,
                    "deny": deny,
                    "blockReadsOutsideWorkingDirectories": True,
                    "blockWritesOutsideWorkingDirectories": True,
                },
            }
        )
        command = (
            self._executable,
            "--print",
            "--output-format",
            "stream-json",
            "--verbose",
            "--restricted",
            "--safe-mode",
            "--strict-mcp-config",
            "--mcp-config",
            '{"mcpServers":{}}',
            "--disable-slash-commands",
            "--no-chrome",
            "--permission-mode",
            "dontAsk",
            "--tools",
            ",".join(_tools(state)),
            "--settings",
            settings,
        )
        if self._model:
            command += ("--model", self._model)
        if self._max_turns is not None:
            command += ("--max-turns", str(self._max_turns))
        if state.structured:
            command += ("--json-schema", '{"type":"object"}')
        return command

    def _resume_command(self, state: _SessionState) -> tuple[str, ...]:
        assert state.session is not None
        return (*self._start_command(state), "--resume", state.session.session_id)
