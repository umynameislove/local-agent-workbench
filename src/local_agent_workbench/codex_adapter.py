from __future__ import annotations

import asyncio
import json
import math
import os
import signal
from collections.abc import AsyncIterator, Callable
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from .codex_accounts import CodexAccountPool, CodexAccountSlot
from .codex_events import CodexEventTranslator, CodexNativeProtocolError
from .engine import (
    AdapterError,
    AdapterSession,
    AdapterStart,
    AdapterUnsupportedError,
    CapabilitySupport,
    JobRuntime,
    ProcessRunnerError,
    ProviderCapabilities,
    ProviderCapability,
    ProviderHealth,
    ProviderHealthState,
    RuntimeEvent,
    RuntimeEventKind,
    run_process,
)
from .scoped_files import ScopedFileError, relative_path
from .write_boundary import WriteBoundary, WriteBoundaryError

_STREAM_END = object()
_PASSTHROUGH_ENVIRONMENT = (
    "HOME",
    "LANG",
    "LC_ALL",
    "LOGNAME",
    "PATH",
    "SHELL",
    "SSL_CERT_DIR",
    "SSL_CERT_FILE",
    "TERM",
    "TMPDIR",
    "USER",
    "__CF_USER_TEXT_ENCODING",
)


def scoped_permissions(
    worktree: Path, writable_roots: tuple[Path, ...], preserved: tuple[Path, ...] = ()
) -> tuple[str, ...]:
    access = {
        ":minimal": "read",
        ":tmpdir": "deny",
        ":slash_tmp": "deny",
        str(worktree): "read",
    }
    access.update((str(path), "write") for path in writable_roots)
    access.update((str(path), "read") for path in preserved)
    if any(any(symbol in path for symbol in "*?[]{}\\") for path in access):
        raise AdapterError("Codex requires literal paths for its permission profile.")
    entries = ", ".join(
        f"{json.dumps(path, ensure_ascii=False)} = {json.dumps(mode)}"
        for path, mode in access.items()
    )
    return (
        "-c",
        'default_permissions="workbench"',
        "-c",
        f"permissions.workbench.filesystem={{{entries}}}",
        "-c",
        "permissions.workbench.network.enabled=false",
    )


class _Translator(Protocol):
    @property
    def session_id(self) -> str | None: ...
    @property
    def next_sequence(self) -> int: ...
    @property
    def completion_status(self) -> str | None: ...
    def feed(self, line: bytes) -> tuple[RuntimeEvent, ...]: ...
    def error(self, code: str, message: str) -> tuple[RuntimeEvent, ...]: ...
    def complete(self, status: str) -> tuple[RuntimeEvent, ...]: ...


@dataclass
class _Turn:
    translator: _Translator
    queue: asyncio.Queue[RuntimeEvent | object] = field(default_factory=asyncio.Queue)
    task: asyncio.Task[None] | None = None
    process: asyncio.subprocess.Process | None = None
    claimed: bool = False
    cancel_requested: bool = False
    spawned: asyncio.Future[None] | None = None
    completion: RuntimeEvent | None = None
    stopped: bool = False


@dataclass
class _SessionState:
    job_id: str
    account: CodexAccountSlot
    worktree: Path
    write_boundary: WriteBoundary | None
    writable_roots: tuple[Path, ...]
    preserved: tuple[Path, ...]
    workspace_tools: bool
    structured: bool
    session: AdapterSession | None = None
    next_sequence: int = 1
    turn: _Turn | None = None
    cancelled: bool = False
    failed: bool = False
    operation_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class NativeCliAdapter:
    """Supervise a native CLI turn and keep provider protocol data inside the adapter."""

    runtime: JobRuntime
    provider_name: str
    _support: dict[ProviderCapability, CapabilitySupport]
    _protocol_error: type[RuntimeError]

    def __init__(
        self,
        accounts: CodexAccountPool,
        *,
        executable: str = "codex",
        model: str | None = None,
        login_timeout: float = 10.0,
        session_timeout: float = 30.0,
        max_line_bytes: int = 1_048_576,
    ) -> None:
        if not isinstance(accounts, CodexAccountPool):
            raise TypeError("Codex adapter requires an account pool.")
        if not isinstance(executable, str) or not executable or "\x00" in executable:
            raise ValueError("Codex executable is invalid.")
        if model is not None and (
            not isinstance(model, str) or not model.strip() or "\x00" in model
        ):
            raise ValueError("Codex model is invalid.")
        for value, field_name in (
            (login_timeout, "login timeout"),
            (session_timeout, "session timeout"),
        ):
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"Codex {field_name} must be finite and positive.")
        if type(max_line_bytes) is not int or max_line_bytes < 1:
            raise ValueError("Codex stream limit must be a positive integer.")
        self._accounts = accounts
        self._executable = executable
        self._model = model
        self._login_timeout = float(login_timeout)
        self._session_timeout = float(session_timeout)
        self._max_line_bytes = max_line_bytes
        self._capabilities = ProviderCapabilities(self.runtime, self._support)
        self._states: dict[str, _SessionState] = {}
        self._reserved_jobs: set[str] = set()
        self._registry_lock = asyncio.Lock()
        self._start_guard: Callable[[], None] | None = None

    def install_start_guard(self, guard: Callable[[], None]) -> None:
        if not callable(guard) or self._states or self._reserved_jobs:
            raise AdapterError("Native start guard cannot be changed during execution.")
        self._start_guard = guard

    @property
    def capabilities(self) -> ProviderCapabilities:
        return self._capabilities

    async def start(self, request: AdapterStart) -> AdapterSession:
        if not isinstance(request, AdapterStart):
            raise AdapterError("Codex start requires AdapterStart.")
        if request.job_id != request.job_id.strip():
            raise AdapterError(
                f"{self.provider_name} job identity must not have surrounding whitespace."
            )
        self.capabilities.require(request.required)
        try:
            boundary = None
            writable_roots: tuple[Path, ...] = ()
            worktree = request.worktree.resolve(strict=True)
            if worktree != request.worktree or not worktree.is_dir():
                raise WriteBoundaryError("Workspace path is invalid.")
            if request.allowed_write_paths:
                boundary = WriteBoundary(worktree, request.allowed_write_paths)
                writable_roots = boundary.writable_roots()
            preserved = tuple(worktree / relative_path(path) for path in request.preserved_paths)
            if self.runtime is JobRuntime.CODEX and boundary is None:
                raise WriteBoundaryError("Codex requires a worktree write boundary.")
        except (OSError, RuntimeError, TypeError, ValueError):
            raise AdapterError(f"{self.provider_name} write boundary is unavailable.") from None
        async with self._registry_lock:
            if request.job_id in self._states or request.job_id in self._reserved_jobs:
                raise AdapterError(f"{self.provider_name} job already started.")
            self._reserved_jobs.add(request.job_id)
        state: _SessionState | None = None
        try:
            account = await self._accounts.acquire(self._authenticated)
            state = _SessionState(
                request.job_id,
                account,
                worktree,
                boundary,
                writable_roots,
                preserved,
                request.workspace_tools or bool(writable_roots),
                ProviderCapability.STRUCTURED_OUTPUT in request.required,
            )
            self._states[request.job_id] = state
            turn = self._launch(state, self._start_command(state), request.request)
            await self._await_spawn(turn)
            session = await self._await_session(state, turn)
            async with self._registry_lock:
                self._states[request.job_id] = state
            return session
        except asyncio.CancelledError:
            if state is not None and state.turn is not None:
                state.turn.cancel_requested = True
                await self._stop(state.turn)
            raise
        except Exception:
            if state is not None and state.turn is not None:
                state.turn.cancel_requested = True
                await self._stop(state.turn)
            raise
        finally:
            async with self._registry_lock:
                self._reserved_jobs.discard(request.job_id)

    async def send(self, session: AdapterSession, message: str) -> None:
        state = self._check(session)
        if not isinstance(message, str) or not message.strip() or "\x00" in message:
            raise AdapterError(f"{self.provider_name} message is invalid.")
        async with state.operation_lock:
            if state.cancelled or state.failed:
                raise AdapterError(f"{self.provider_name} session has ended.")
            if state.turn is not None and state.turn.task is not None:
                await state.turn.task
            if state.cancelled or state.failed:
                raise AdapterError(f"{self.provider_name} session has ended.")
            await self.resume(session)
            if not await self._authenticated(state.account):
                raise AdapterError(f"{self.provider_name} account is unavailable for continuation.")
            turn = self._launch(state, self._resume_command(state), message)
            try:
                await self._await_spawn(turn)
            except asyncio.CancelledError:
                turn.cancel_requested = True
                await self._stop(turn)
                raise

    async def cancel(self, session: AdapterSession) -> None:
        state = self._check(session)
        if state.cancelled:
            return
        state.cancelled = True
        if state.turn is not None:
            state.turn.cancel_requested = True
            await self._stop(state.turn)

    async def resume(self, session: AdapterSession) -> AdapterSession:
        state = self._check(session)
        turn = state.turn
        if (
            state.cancelled
            or state.failed
            or not turn
            or not turn.stopped
            or turn.completion is None
        ):
            raise AdapterUnsupportedError("Resume requires a completed, bound native session.")
        return session

    async def stop_job(self, job_id: str) -> bool:
        """Stop an owned turn even when session startup did not finish."""
        state = self._states.get(job_id)
        if state is None:
            return job_id not in self._reserved_jobs
        state.cancelled = True
        if state.turn is not None:
            state.turn.cancel_requested = True
            await self._stop(state.turn)
            return state.turn.stopped
        return True

    def stopped(self, job_id: str) -> bool:
        state = self._states.get(job_id)
        return state is None or (state.turn is not None and state.turn.stopped)

    def outcome(self, job_id: str) -> str | None:
        state = self._states.get(job_id)
        turn = None if state is None else state.turn
        if turn is None or not turn.stopped or turn.completion is None:
            return None
        return str(turn.completion.payload["status"])

    async def stream(self, session: AdapterSession) -> AsyncIterator[RuntimeEvent]:
        state = self._check(session)
        turn = state.turn
        if turn is None or turn.claimed:
            raise AdapterError("Codex turn stream is unavailable.")
        turn.claimed = True
        while True:
            item = await turn.queue.get()
            if item is _STREAM_END:
                return
            if not isinstance(item, RuntimeEvent):
                raise AdapterError(f"{self.provider_name} emitted an invalid internal event.")
            yield item

    def _check(self, session: AdapterSession) -> _SessionState:
        if not isinstance(session, AdapterSession):
            raise AdapterError(f"Unknown {self.provider_name} session.")
        state = self._states.get(session.job_id)
        if state is None or state.session != session or session.runtime is not self.runtime:
            raise AdapterError(f"Unknown {self.provider_name} session.")
        return state

    def _launch(self, state: _SessionState, command: tuple[str, ...], prompt: str) -> _Turn:
        try:
            writable_roots = (
                () if state.write_boundary is None else state.write_boundary.writable_roots()
            )
            if any(path.resolve() != path for path in state.preserved):
                raise ScopedFileError("Preserved paths must be canonical.")
        except (OSError, RuntimeError, ScopedFileError):
            raise AdapterError(f"{self.provider_name} write boundary is unavailable.") from None
        if writable_roots != state.writable_roots:
            raise AdapterError(f"{self.provider_name} write boundary is unavailable.")
        translator = self._translator(state)
        turn = _Turn(translator, spawned=asyncio.get_running_loop().create_future())
        state.turn = turn
        turn.task = asyncio.create_task(self._run_turn(state, turn, command, prompt))
        return turn

    async def _await_spawn(self, turn: _Turn) -> None:
        assert turn.spawned is not None
        try:
            await asyncio.wait_for(asyncio.shield(turn.spawned), self._session_timeout)
        except TimeoutError:
            turn.cancel_requested = True
            await self._stop(turn)
            raise AdapterError(f"{self.provider_name} process did not start in time.") from None

    async def _await_session(self, state: _SessionState, turn: _Turn) -> AdapterSession:
        deadline = asyncio.get_running_loop().time() + self._session_timeout
        while state.session is None:
            if turn.task is not None and turn.task.done():
                break
            if asyncio.get_running_loop().time() >= deadline:
                turn.cancel_requested = True
                await self._stop(turn)
                raise AdapterError(f"{self.provider_name} did not provide a session identity.")
            await asyncio.sleep(0.01)
        if state.session is None:
            raise AdapterError(f"{self.provider_name} did not provide a session identity.")
        return state.session

    def _guard(self) -> None:
        if self._start_guard is not None:
            try:
                self._start_guard()
            except Exception:
                raise AdapterError("Native authority changed before launch.") from None

    async def _run_turn(
        self,
        state: _SessionState,
        turn: _Turn,
        command: tuple[str, ...],
        prompt: str,
    ) -> None:
        stderr_task: asyncio.Task[None] | None = None
        try:

            async def guarded_spawn():
                self._guard()
                return await asyncio.create_subprocess_exec(
                    *command,
                    cwd=state.worktree,
                    env=self._environment(state.account),
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    start_new_session=True,
                    limit=self._max_line_bytes + 1,
                )

            spawn = asyncio.create_task(guarded_spawn())
            try:
                process = await asyncio.shield(spawn)
            except asyncio.CancelledError:
                process = await spawn
                turn.process = process
                await self._terminate(process)
                raise
            turn.process = process
            if turn.spawned is not None and not turn.spawned.done():
                turn.spawned.set_result(None)
            self._guard()
            assert process.stdin is not None
            process.stdin.write(prompt.encode("utf-8"))
            await process.stdin.drain()
            process.stdin.close()
            with suppress(BrokenPipeError, ConnectionResetError):
                await process.stdin.wait_closed()
            assert process.stderr is not None
            stderr_task = asyncio.create_task(self._discard(process.stderr))
            if turn.cancel_requested:
                await self._terminate(process)
            assert process.stdout is not None
            while line := await process.stdout.readline():
                self._publish(turn, turn.translator.feed(line))
                if turn.translator.session_id is not None and state.session is None:
                    state.session = AdapterSession(
                        state.job_id,
                        self.runtime,
                        turn.translator.session_id,
                    )
            returncode = await process.wait()
            if turn.cancel_requested:
                self._publish(turn, turn.translator.complete("cancelled"))
            elif returncode != 0 and turn.translator.completion_status is None:
                self._publish(
                    turn,
                    turn.translator.error(
                        f"{self.runtime}_process_failed", f"{self.provider_name} task failed."
                    ),
                )
                self._publish(turn, turn.translator.complete("failed"))
            elif turn.translator.completion_status is None:
                self._publish(
                    turn,
                    turn.translator.error(
                        f"{self.runtime}_incomplete_stream",
                        f"{self.provider_name} stream ended without completion.",
                    ),
                )
                self._publish(turn, turn.translator.complete("failed"))
            state.failed = turn.translator.completion_status == "failed"
            if turn.completion is not None:
                status = (
                    "cancelled"
                    if turn.cancel_requested
                    else ("failed" if returncode != 0 else turn.completion.payload["status"])
                )
                turn.completion = replace(turn.completion, payload={"status": status})
                state.failed = status == "failed"
        except asyncio.CancelledError:
            if turn.process is not None:
                await self._terminate(turn.process)
            raise
        except (OSError, UnicodeError, ValueError, self._protocol_error, AdapterError):
            if turn.spawned is not None and not turn.spawned.done():
                turn.spawned.set_exception(
                    AdapterError(f"{self.provider_name} process could not be started.")
                )
            self._publish(
                turn,
                turn.translator.error(
                    f"{self.runtime}_adapter_failed", f"{self.provider_name} adapter failed safely."
                ),
            )
            self._publish(turn, turn.translator.complete("failed"))
            state.failed = True
            if turn.process is not None:
                await self._terminate(turn.process)
        finally:
            if turn.process is not None:
                if turn.process.returncode is None:
                    await self._terminate(turn.process)
                turn.stopped = await self._group_stopped(turn.process)
            else:
                turn.stopped = True
            state.next_sequence = turn.translator.next_sequence
            if stderr_task is not None:
                with suppress(TimeoutError):
                    await asyncio.wait_for(stderr_task, 1.0)
            if turn.spawned is not None and not turn.spawned.done():
                turn.spawned.set_exception(
                    AdapterError(f"{self.provider_name} process could not be started.")
                )
            if turn.completion is not None:
                if not turn.stopped:
                    turn.completion = replace(turn.completion, payload={"status": "failed"})
                turn.queue.put_nowait(turn.completion)
            await turn.queue.put(_STREAM_END)

    @staticmethod
    def _publish(turn: _Turn, events: tuple[RuntimeEvent, ...]) -> None:
        for event in events:
            if event.kind is RuntimeEventKind.COMPLETION:
                turn.completion = event
            else:
                turn.queue.put_nowait(event)

    @staticmethod
    async def _group_stopped(process: asyncio.subprocess.Process) -> bool:
        """Reap remaining members of the owned process group, never an unrelated PID."""
        if process.returncode is None:
            return False
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        for _ in range(20):
            try:
                os.killpg(process.pid, 0)
            except ProcessLookupError:
                return True
            except PermissionError:
                return False
            await asyncio.sleep(0.025)
        return False

    async def _stop(self, turn: _Turn) -> None:
        if turn.process is not None:
            await self._terminate(turn.process)
        if turn.task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(turn.task), 4.0)
            except TimeoutError:
                turn.task.cancel()
                with suppress(asyncio.CancelledError, TimeoutError):
                    await asyncio.wait_for(turn.task, 4.0)
                raise AdapterError(
                    f"{self.provider_name} termination requires reconciliation."
                ) from None

    @staticmethod
    async def _discard(reader: asyncio.StreamReader) -> None:
        while await reader.read(65_536):
            pass

    @staticmethod
    async def _terminate(process: asyncio.subprocess.Process) -> None:
        NativeCliAdapter._signal_process(process, signal.SIGTERM)
        if process.returncode is not None:
            NativeCliAdapter._signal_process(process, signal.SIGKILL)
            return
        try:
            await asyncio.wait_for(process.wait(), 2.0)
        except TimeoutError:
            NativeCliAdapter._signal_process(process, signal.SIGKILL)
            await process.wait()

    @staticmethod
    def _signal_process(process: asyncio.subprocess.Process, signal_number: int) -> None:
        try:
            os.killpg(process.pid, signal_number)
        except ProcessLookupError:
            return
        except PermissionError:
            with suppress(ProcessLookupError, PermissionError):
                process.send_signal(signal_number)


class CodexAdapter(NativeCliAdapter):
    """Run the official Codex CLI with isolated subscription account state."""

    runtime = JobRuntime.CODEX
    provider_name = "Codex"
    _protocol_error = CodexNativeProtocolError
    _support = {
        ProviderCapability.PLAN: CapabilitySupport.SUPPORTED,
        ProviderCapability.TOOLS: CapabilitySupport.SUPPORTED,
        ProviderCapability.FILES: CapabilitySupport.SUPPORTED,
        ProviderCapability.STREAMING: CapabilitySupport.SUPPORTED,
        ProviderCapability.COST_REPORTING: CapabilitySupport.UNSUPPORTED,
    }

    def _translator(self, state: _SessionState) -> CodexEventTranslator:
        assert state.write_boundary is not None
        return CodexEventTranslator(
            state.job_id,
            state.worktree,
            first_sequence=state.next_sequence,
            expected_session_id=None if state.session is None else state.session.session_id,
            max_line_bytes=self._max_line_bytes,
            allowed_write_paths=state.write_boundary.allowed_paths,
        )

    def _environment(self, slot: CodexAccountSlot) -> dict[str, str]:
        environment = {
            key: os.environ[key] for key in _PASSTHROUGH_ENVIRONMENT if key in os.environ
        }
        environment.setdefault("PATH", os.defpath)
        environment["CODEX_HOME"] = str(slot.home)
        return environment

    async def _authenticated(self, slot: CodexAccountSlot) -> bool:
        if not slot.home.is_dir() or slot.home.is_symlink():
            return False
        try:
            result = await run_process(
                (self._executable, "login", "status"),
                cwd=slot.home,
                env=self._environment(slot),
                timeout=self._login_timeout,
            )
        except ProcessRunnerError:
            return False
        try:
            outputs = (result.stdout.decode("utf-8").strip(), result.stderr.decode("utf-8").strip())
        except UnicodeError:
            return False
        return result.returncode == 0 and outputs in {
            ("Logged in using ChatGPT", ""),
            ("", "Logged in using ChatGPT"),
        }

    async def health(self) -> ProviderHealth:
        observations = await asyncio.gather(
            *(self._authenticated(slot) for slot in self._accounts.slots)
        )
        available = sum(observations)
        state = (
            ProviderHealthState.AVAILABLE
            if available == len(observations)
            else ProviderHealthState.DEGRADED
            if available
            else ProviderHealthState.UNAVAILABLE
        )
        return ProviderHealth(state, datetime.now(UTC))

    async def check_compatibility(self) -> bool:
        """Check required command options without reading or changing account credentials."""
        environment = self._environment(self._accounts.slots[0])
        try:
            result, sandbox = await asyncio.gather(
                *(
                    run_process(
                        (self._executable, command, "--help"),
                        cwd=Path.cwd(),
                        env=environment,
                        timeout=self._login_timeout,
                    )
                    for command in ("exec", "sandbox")
                ),
            )
            help_text = result.stdout.decode("utf-8")
        except (ProcessRunnerError, UnicodeError):
            return False
        return (
            result.returncode == sandbox.returncode == 0
            and all(
                option in help_text
                for option in (
                    "--json",
                    "--cd",
                    "--ignore-user-config",
                    "--ignore-rules",
                    "--strict-config",
                )
            )
            and b"--permission-profile" in sandbox.stdout
        )

    def _command(self, state: _SessionState) -> list[str]:
        root = json.dumps(str(state.worktree), ensure_ascii=False)
        command = [
            self._executable,
            "exec",
            "--json",
            "--color",
            "never",
            "--ignore-user-config",
            "--ignore-rules",
            "--strict-config",
            *scoped_permissions(state.worktree, state.writable_roots, state.preserved),
            "--config",
            'approval_policy="never"',
            "--config",
            "allow_login_shell=false",
            "--config",
            'web_search="disabled"',
            "--config",
            "features.apps=false",
            "--config",
            "features.hooks=false",
            "--config",
            "features.plugins=false",
            "--config",
            "agents.enabled=false",
            "--config",
            f'projects={{{root} = {{trust_level = "untrusted"}}}}',
            "--cd",
            str(state.worktree),
        ]
        if self._model is not None:
            command.extend(("--model", self._model))
        return command

    def _start_command(self, state: _SessionState) -> tuple[str, ...]:
        return (*self._command(state), "-")

    def _resume_command(self, state: _SessionState) -> tuple[str, ...]:
        assert state.session is not None
        return (*self._command(state), "resume", state.session.session_id, "-")
