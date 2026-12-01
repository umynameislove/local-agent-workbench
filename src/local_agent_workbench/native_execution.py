from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Callable, Mapping
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from .claude_adapter import ClaudeAdapter
from .codex_accounts import CodexAccountPool, CodexAccountSlot, codex_account_slots
from .codex_adapter import CodexAdapter
from .db import JobNotFoundError, JobRepository, ProjectRepository
from .engine import (
    AdapterStart,
    JobRuntime,
    ProviderCapability,
    ProviderHealth,
    ProviderHealthState,
    RuntimeEvent,
    RuntimeEventKind,
)
from .native_store import (
    NativeAttempt,
    NativeAttemptRepository,
    NativeConflictError,
    NativeStoreError,
)
from .ollama_adapter import OllamaAdapter
from .project_policy import Operation, PolicyError, require_operation, require_runtime
from .runtime_routing import RuntimeObservations, runtime_ready, stable_local_prefix
from .team_config import AgentSystem, TeamConfigError
from .team_store import TeamRepository, TeamStoreError, encode
from .work_order import worker_request
from .worktree import WorktreeError, WorktreeManager, worktree_identity

_LOG = logging.getLogger(__name__)

_LOCAL_BLOCKED = frozenset(
    {
        "ollama_unavailable",
        "ollama_model_missing",
        "ollama_cloud_enabled",
        "ollama_model_changed",
        "ollama_incompatible",
        "ollama_remote_model",
        "ollama_model_unsupported",
        "ollama_context_exceeded",
        "ollama_busy",
    }
)


class NativeExecutionService:
    """Dispatch and supervise scoped, leased worker attempts."""

    def __init__(
        self,
        jobs: JobRepository,
        projects: ProjectRepository,
        teams: TeamRepository,
        attempts: NativeAttemptRepository,
        worktrees: WorktreeManager,
        runtime_root: Path,
        *,
        adapter_factory: Callable | None = None,
        observations: RuntimeObservations | None = None,
    ) -> None:
        self.jobs, self.projects, self.teams = jobs, projects, teams
        self.attempts, self.worktrees, self.runtime_root = attempts, worktrees, runtime_root
        self.system: AgentSystem = teams.system
        self._factory = adapter_factory or self._adapter
        self._owner = uuid4().hex
        self._tasks: dict[str, asyncio.Task] = {}
        self.observations = observations or RuntimeObservations(attempts.cooldown)
        self._queue_pump: asyncio.Task | None = None
        self._closing = False

    @staticmethod
    def authorization_hash(job) -> str:
        return hashlib.sha256(
            encode(
                {
                    "job_id": job.id,
                    "request_snapshot": job.request_snapshot,
                    "request": job.request,
                }
            ).encode()
        ).hexdigest()

    def _job(self, job_id: str):
        job = self.jobs.get(job_id)
        if job.project_id not in self.teams.project_ids:
            raise JobNotFoundError("Job does not exist.")
        return job

    def read(self, job_id: str) -> dict[str, object]:
        job = self._job(job_id)
        attempt = self.attempts.get(job_id)
        binding = job.request_snapshot.get("agent_binding")
        result: dict[str, object] = {
            "job_id": job.id,
            "enabled": self.system.native_execution_enabled,
            "authorization_hash": self.authorization_hash(job),
            "attempt": self.attempts.queued(job.id) if attempt is None else attempt.public(),
            "needs_worktree": self.needs_worktree(binding),
            "supervised_here": job.id in self._tasks and not self._tasks[job.id].done(),
            "requires_reconciliation": bool(
                attempt and attempt.needs_reconciliation(self.attempts.clock())
            ),
        }
        return result

    async def start(self, job_id: str, payload: object) -> dict[str, object]:
        job = self._job(job_id)
        if (
            not isinstance(payload, Mapping)
            or "authorization_hash" not in payload
            or payload.keys() - {"authorization_hash", "queue"}
            or type(payload.get("queue", False)) is not bool
        ):
            raise TeamConfigError("Native start requires the current authorization hash.")
        if payload["authorization_hash"] != self.authorization_hash(job):
            raise NativeConflictError("Native authorization changed. Reload before starting.")
        if self.attempts.get(job_id) is not None or self.attempts.queued(job_id) is not None:
            return self.read(job_id)
        if not self.system.native_execution_enabled:
            raise NativeConflictError("Native execution is disabled in local configuration.")
        queued = (
            payload.get("queue", False)
            or job.runtime is JobRuntime.LOCAL
            or "graph_id" in job.request_snapshot
        )
        with self.attempts._connection() as connection:
            try:
                binding = self.teams.authorize(connection, job, require_ready=not queued)
            except TeamConfigError as error:
                raise NativeConflictError(
                    "The assigned project agent no longer has execution authority."
                ) from error
        self._require_supported(binding)
        order = job.request_snapshot.get("work_order")
        if job.runtime is JobRuntime.CODEX and order is not None and not order["write_paths"]:
            raise NativeConflictError("A Codex work order requires an approved write scope.")
        identity = {}
        if self.needs_worktree(binding):
            path = await self.worktrees.verify_bound(job)
            identity = worktree_identity(path)
            if identity is None:
                raise NativeConflictError("Native execution requires an isolated linked worktree.")
        if queued:
            self.attempts.enqueue(job, self.teams, identity)
            self.recover_queue()
            return self.read(job.id)
        try:
            attempt, admitted = self.attempts.claim(job, self.teams, self._owner, identity)
        except NativeConflictError:
            if self.attempts.queued(job.id) is not None:
                return self.read(job.id)
            raise
        if admitted:
            self._launch(attempt, job)
            self.recover_queue()
        return self.read(job_id)

    @staticmethod
    def needs_worktree(binding: dict | None) -> bool:
        return bool(binding and "native_workspace" in binding["profile"]["tools"])

    @staticmethod
    def _require_supported(binding: dict) -> None:
        try:
            runtime_ready(binding)
        except TeamConfigError as error:
            raise NativeConflictError(str(error)) from None

    def _launch(self, attempt: NativeAttempt, job) -> asyncio.Task:
        task = asyncio.create_task(self._run(attempt, job))
        self._tasks[job.id] = task
        return task

    def recover_queue(self) -> None:
        if (
            not self._closing
            and self.system.native_execution_enabled
            and (self._queue_pump is None or self._queue_pump.done())
            and self.attempts.has_work()
        ):
            self._queue_pump = asyncio.create_task(self._dispatch_queue())

    async def _dispatch_queue(self) -> None:
        while not self._closing:
            try:
                if not self.attempts.has_work():
                    return
                claim = self.attempts.reserve_next(self.teams, self._owner)
                if claim is not None:
                    lease, job = claim
                    try:
                        if lease.worktree_identity:
                            path = await self.worktrees.verify_bound(job)
                            if worktree_identity(path) != lease.worktree_identity:
                                raise NativeConflictError("Queued worktree identity changed.")
                        attempt = self.attempts.grant(lease, job, self.teams)
                    except (NativeConflictError, TeamStoreError, TeamConfigError, WorktreeError):
                        self.attempts.reject(lease)
                    else:
                        self._launch(attempt, job)
                    continue
            except NativeStoreError:
                _LOG.warning("Could not read or update scheduler state. Will check again.")
            await asyncio.sleep(0.2)

    def _build_adapter(self, binding: dict):
        source, model, profile = binding["connection"], binding["model"], binding["profile"]
        if source["kind"] == "local":
            return OllamaAdapter(
                source.get("endpoint", "http://127.0.0.1:11434"),
                model["model"],
                model["artifact_digest"],
                model["context_tokens"],
                max_output_tokens=profile["max_output_tokens"],
                thinking=profile.get("thinking"),
            )
        if source["kind"] == "claude":
            slot = CodexAccountSlot(
                source["account_slot"],
                self.runtime_root / "providers" / "claude" / source["account_slot"],
            )
            return ClaudeAdapter(
                CodexAccountPool((slot,)),
                model=model["model"],
                max_turns=profile["max_steps"],
            )
        slots = codex_account_slots(self.runtime_root, (source["account_slot"],))
        return CodexAdapter(CodexAccountPool(slots), model=model["model"])

    def _adapter(self, attempt: NativeAttempt):
        return self._build_adapter(attempt.authorization)

    def configured_health(self, project_id: str) -> list[dict]:
        record = self.teams.get(project_id)
        providers = []
        with self.attempts._connection() as connection:
            for identity in record.team.agent_ids:
                binding = self._probe_binding(project_id, identity)
                if binding is None:
                    continue
                usage = connection.execute(
                    """SELECT e.payload, e.created_at FROM events e JOIN jobs j ON j.id=e.job_id
                    WHERE j.project_id=? AND e.event_type='runtime.usage'
                      AND json_extract(j.request_snapshot,'$.agent_binding.profile.id')=?
                      AND json_extract(j.request_snapshot,'$.agent_binding.model.id')=?
                      AND json_extract(j.request_snapshot,'$.agent_binding.connection.id')=?
                    ORDER BY e.id DESC LIMIT 1""",
                    (project_id, identity, binding["model"]["id"], binding["connection"]["id"]),
                ).fetchone()
                counts = None
                if usage:
                    payload = json.loads(usage["payload"])
                    counts = {key: payload.get(key) for key in ("input_tokens", "output_tokens")}
                    counts["observed_at"] = usage["created_at"]
                providers.append(
                    {
                        "agent_id": identity,
                        "runtime": binding["connection"]["kind"],
                        **self.observations.read(binding),
                        "last_usage": counts,
                    }
                )
        return providers

    def _probe_binding(self, project_id: str, agent_id: str) -> dict | None:
        try:
            project = self.projects.get(project_id)
            binding = self.teams.snapshot(project_id, agent_id)
            connection = binding["connection"]
            require_operation(project.permission_mode, Operation.READ)
            require_runtime(
                project.sensitivity,
                project.cloud_allowed,
                connection["kind"],
                destination=connection["id"],
            )
            runtime_ready(binding)
        except (PolicyError, TeamConfigError, TeamStoreError):
            return None
        return binding

    async def refresh_health(self, project_id: str) -> list[dict]:
        record = self.teams.get(project_id)
        # Probe identities only. A policy denied binding never reaches an adapter.
        pairs = [
            (identity, binding)
            for identity in record.team.agent_ids
            if (binding := self._probe_binding(project_id, identity)) is not None
        ]
        # Avoid per-profile subprocess storms when several roles use one source.
        unique: dict[tuple[str, str], tuple[str, dict]] = {}
        for identity, binding in pairs:
            key = (encode(binding["connection"]), encode(binding["model"]))
            unique.setdefault(key, (identity, binding))
        await asyncio.gather(
            *(self._refresh(project_id, identity, binding) for identity, binding in unique.values())
        )
        return self.configured_health(project_id)

    async def _refresh(self, project_id: str, identity: str, binding: dict) -> None:
        if self._probe_binding(project_id, identity) != binding:
            return
        try:
            adapter = self._build_adapter(binding)
            if isinstance(adapter, OllamaAdapter):
                health, details = await adapter.observe()
            elif await adapter.check_compatibility():
                health, details = await adapter.health(), {}
            else:
                health = ProviderHealth(ProviderHealthState.UNAVAILABLE, datetime.now(UTC))
                details = {"code": "cli_incompatible"}
        except (OSError, ValueError, RuntimeError):
            health, details = ProviderHealth(ProviderHealthState.UNKNOWN, datetime.now(UTC)), {}
        if self._probe_binding(project_id, identity) == binding:
            self.observations.record(binding, health, details)

    async def _working_directory(self, attempt: NativeAttempt, job) -> Path:
        if self.needs_worktree(attempt.authorization):
            path = await self.worktrees.verify_bound(self.jobs.get(job.id))
            if worktree_identity(path) != attempt.worktree_identity:
                raise NativeConflictError("Native worktree identity changed before launch.")
            return path
        if job.runtime is JobRuntime.LOCAL:
            return self.runtime_root
        folder = (
            self.runtime_root
            / "cache"
            / "cli-context"
            / hashlib.sha256(job.id.encode()).hexdigest()
        )
        folder.mkdir(parents=True, mode=0o700, exist_ok=True)
        if folder.resolve(strict=True) != folder:
            raise NativeConflictError("Native inference directory is unavailable.")
        return folder

    async def _consume(
        self, attempt: NativeAttempt, job, adapter
    ) -> tuple[RuntimeEvent, str | None]:
        self.attempts.check(attempt, self.teams)
        if job.runtime is not JobRuntime.LOCAL and await adapter.check_compatibility() is not True:
            self.observations.record(
                attempt.authorization,
                ProviderHealth(ProviderHealthState.UNAVAILABLE, datetime.now(UTC)),
                {"code": "cli_incompatible"},
            )
            raise NativeConflictError("The installed native CLI is incompatible.")
        path = await self._working_directory(attempt, job)
        self.attempts.check(attempt, self.teams)
        order = job.request_snapshot.get("work_order")
        route = job.request_snapshot.get("route")
        required = (
            frozenset(ProviderCapability(item) for item in route["required"])
            if route
            else frozenset(
                {ProviderCapability.TOOLS, ProviderCapability.FILES, ProviderCapability.STREAMING}
            )
        )
        profile = attempt.authorization["profile"]
        session = await adapter.start(
            AdapterStart(
                job.id,
                worker_request(job.request, order),
                path,
                required,
                tuple(profile["allowed_write_paths"] if order is None else order["write_paths"]),
                preserved_paths=() if order is None else tuple(order["preserve"]),
                system_prefix=stable_local_prefix(job.request_snapshot, attempt.authorization)
                if job.runtime is JobRuntime.LOCAL
                else None,
                workspace_tools=self.needs_worktree(attempt.authorization),
            )
        )
        if session.job_id != job.id or session.runtime is not attempt.runtime:
            raise NativeConflictError("Native session identity is invalid.")
        self.attempts.bind(attempt, session.session_id, self.teams)
        final_event, failure = None, None
        sequence = 0
        async for event in adapter.stream(session):
            if event.sequence != sequence + 1 or final_event is not None:
                raise NativeConflictError("Native event sequence is invalid.")
            sequence = event.sequence
            if event.kind is RuntimeEventKind.COMPLETION:
                final_event = event
                continue
            self.attempts.append(attempt, event, self.teams)
            if event.kind is RuntimeEventKind.ERROR:
                failure = event.payload["code"]
        if (
            final_event is None
            or not adapter.stopped(job.id)
            or adapter.outcome(job.id) != final_event.payload["status"]
        ):
            raise NativeConflictError("Native termination is not confirmed.")
        return final_event, failure

    async def _run(self, attempt: NativeAttempt, job) -> None:
        adapter = None
        consumption = None
        completion = None
        outcome = "failed"
        stopped = False
        failure = None
        try:
            adapter = self._factory(attempt)
            if hasattr(adapter, "install_start_guard"):

                def guard() -> None:
                    self.attempts.check(attempt, self.teams)
                    if (
                        attempt.worktree_identity
                        and worktree_identity(Path(attempt.worktree_path))
                        != attempt.worktree_identity
                    ):
                        raise NativeConflictError("Native worktree identity changed before launch.")

                adapter.install_start_guard(guard)
            consumption = asyncio.create_task(self._consume(attempt, job, adapter))
            loop = asyncio.get_running_loop()
            deadline = loop.time() + self.system.execution_timeout_seconds
            heartbeat_interval = self.attempts.lease_ms / 3000
            heartbeat = loop.time() + heartbeat_interval
            while not consumption.done():
                await asyncio.wait({consumption}, timeout=0.05)
                if consumption.done():
                    break
                now = loop.time()
                if now >= deadline:
                    raise NativeConflictError("Native execution exceeded its time limit.")
                if now >= heartbeat:
                    self.attempts.renew(attempt, self.teams)
                    heartbeat = now + heartbeat_interval
                else:
                    self.attempts.check(attempt, self.teams)
            completion, failure = await consumption
            outcome = completion.payload["status"]
        except asyncio.CancelledError:
            outcome = "cancelled"
        except Exception:
            outcome = "failed"
        finally:
            if consumption is not None and not consumption.done():
                consumption.cancel()
            if consumption is not None:
                with suppress(Exception, asyncio.CancelledError):
                    await consumption
            if adapter is not None:
                try:
                    stopped = await adapter.stop_job(job.id)
                except Exception:
                    stopped = False
            else:
                stopped = True
            try:
                if stopped:
                    metrics = adapter.metrics(job.id) if isinstance(adapter, OllamaAdapter) else {}
                    outcome = self.attempts.finish(
                        attempt,
                        outcome,
                        blocked=failure in _LOCAL_BLOCKED,
                        metrics=metrics,
                        completion=completion,
                        teams=self.teams,
                        rate_limited=failure == "codex_rate_limited",
                    )
                    if outcome == "completed":
                        provider_details = {
                            key: metrics[key]
                            for key in (
                                "backend_version",
                                "model",
                                "artifact_digest",
                                "context_tokens",
                                "installed_bytes",
                                "supports_thinking",
                                "resident_bytes",
                                "vram_bytes",
                            )
                            if key in metrics
                        }
                        self.observations.record(
                            attempt.authorization,
                            ProviderHealth(ProviderHealthState.AVAILABLE, datetime.now(UTC)),
                            provider_details,
                        )
                    elif failure in _LOCAL_BLOCKED or failure == "codex_auth_unavailable":
                        self.observations.record(
                            attempt.authorization,
                            ProviderHealth(ProviderHealthState.UNAVAILABLE, datetime.now(UTC)),
                            {"code": failure},
                        )
                else:
                    self.attempts.quarantine(attempt)
            except (NativeStoreError, TeamStoreError, ValueError):
                with suppress(NativeStoreError):
                    self.attempts.quarantine(attempt)
            self._tasks.pop(job.id, None)

    async def cancel(self, job_id: str, payload: object) -> dict[str, object]:
        self._job(job_id)
        if not isinstance(payload, Mapping) or set(payload) != {"attempt_id"}:
            raise TeamConfigError("Cancellation requires a native attempt identity.")
        if not self.attempts.cancel_queued(job_id, payload["attempt_id"]):
            self.attempts.cancel(job_id, payload["attempt_id"])
        return self.read(job_id)

    async def close(self) -> None:
        self._closing = True
        if self._queue_pump is not None:
            self._queue_pump.cancel()
            await asyncio.gather(self._queue_pump, return_exceptions=True)
        tasks = tuple(self._tasks.values())
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
