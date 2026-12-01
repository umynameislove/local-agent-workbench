from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

from .db import DatabaseError, EventRepository, JobRecord, JobRepository, _Repository
from .engine import (
    EventCreate,
    JobRuntime,
    JobState,
    JobUpdate,
    RuntimeEvent,
    RuntimeEventKind,
    validate_job_transition,
)
from .logging_setup import redact
from .team_store import TeamConflictError, TeamRepository, TeamStoreError, encode

READY_TICKET = """NOT EXISTS (
    SELECT 1 FROM task_links l JOIN jobs p ON p.id=l.related_id
    WHERE l.job_id=q.job_id AND l.kind='dependency' AND p.state!='completed'
)"""
DEFAULT_LEASE_MS = 15_000
ACCOUNT_COOLDOWN_MS = 60_000


class NativeStoreError(DatabaseError):
    """Native execution state cannot be read or persisted safely."""


class NativeConflictError(NativeStoreError):
    """Execution authority or durable ownership conflicts with the request."""


@dataclass(frozen=True)
class NativeAttempt:
    id: str
    job_id: str
    owner: str
    account_slot: str
    worktree_path: str
    worktree_identity: dict
    authorization: dict
    phase: str
    held: bool
    cancel_requested: bool
    session_id: str | None
    outcome: str | None
    runtime: JobRuntime = JobRuntime.CODEX
    generation: int = 0
    lease_until_ms: int | None = None
    acknowledged_at_ms: int | None = None

    def needs_reconciliation(self, now: int) -> bool:
        return self.held and (
            self.phase == "reconcile" or self.lease_until_ms is None or self.lease_until_ms <= now
        )

    def public(self) -> dict[str, object]:
        return {
            "attempt_id": self.id,
            "job_id": self.job_id,
            "phase": self.phase,
            "cancel_requested": self.cancel_requested,
            "outcome": self.outcome,
            "runtime": self.runtime.value,
            "mode": "local" if self.runtime is JobRuntime.LOCAL else "subscription",
            "generation": self.generation,
            "dispatch_acknowledged": self.acknowledged_at_ms is not None,
        }


@dataclass(frozen=True)
class QueueLease:
    job_id: str
    attempt_id: str
    owner: str
    generation: int
    worktree_identity: dict


class NativeAttemptRepository(_Repository):
    error_type = NativeStoreError
    storage_name = "Native execution"

    def __init__(self, database, *, clock: Callable[[], int] | None = None):
        super().__init__(database)
        self.clock = clock or (lambda: time.time_ns() // 1_000_000)
        self.lease_ms = DEFAULT_LEASE_MS

    @staticmethod
    def _record(row) -> NativeAttempt:
        try:
            return NativeAttempt(
                row["id"],
                row["job_id"],
                row["owner"],
                row["account_slot"],
                row["worktree_path"],
                json.loads(row["worktree_identity"]),
                json.loads(row["authorization"]),
                row["phase"],
                bool(row["held"]),
                bool(row["cancel_requested"]),
                row["session_id"],
                row["outcome"],
                JobRuntime(row["runtime"]),
                row["generation"],
                row["lease_until_ms"],
                row["acknowledged_at_ms"],
            )
        except (TypeError, ValueError, KeyError) as error:
            raise NativeStoreError("Stored native attempt is invalid.") from error

    def get(self, job_id: str) -> NativeAttempt | None:
        with self._connection() as connection:
            return self._get(connection, job_id)

    def _get(self, connection, job_id: str) -> NativeAttempt | None:
        row = connection.execute(
            "SELECT * FROM native_attempts WHERE job_id = ?", (job_id,)
        ).fetchone()
        return None if row is None else self._record(row)

    @staticmethod
    def _event(connection, job_id: str, event_type: str, payload: dict, key: str) -> None:
        event = EventCreate(job_id, event_type, payload, key)
        encoded, digest, identity = EventRepository._validate_event(event)
        EventRepository._append(connection, event, encoded, digest, identity)

    @staticmethod
    def _transition(connection, job: JobRecord, state: JobState) -> None:
        validate_job_transition(job.state, state)
        JobRepository._update(
            connection,
            JobUpdate(
                job.id,
                state,
                job.runtime,
                job.model,
                job.worktree_path,
            ),
        )

    def claim(
        self,
        expected: JobRecord,
        teams: TeamRepository,
        owner: str,
        worktree_identity: dict,
    ) -> tuple[NativeAttempt, bool]:
        with self._write_connection() as connection:
            existing = self._get(connection, expected.id)
            if existing is not None:
                return existing, False
            if connection.execute(
                "SELECT 1 FROM execution_queue WHERE job_id=?", (expected.id,)
            ).fetchone():
                raise NativeConflictError("Task already has an execution ticket.")
            row = JobRepository._select_by_id(connection, expected.id)
            if row is None or (job := JobRepository._to_record(row)) != expected:
                raise NativeConflictError("Job changed before native admission.")
            if job.state is not JobState.QUEUED or job.runtime not in {
                JobRuntime.CODEX,
                JobRuntime.CLAUDE,
            }:
                raise NativeConflictError("Only a queued native CLI job may start here.")
            authorization = teams.authorize(connection, job)
            now = self.clock()
            if not self._capacity(connection, job, teams, authorization, now):
                raise NativeConflictError("Execution capacity is occupied or needs reconciliation.")
            return self._admit(
                connection, job, owner, authorization, worktree_identity, now=now
            ), True

    @staticmethod
    def _capacity(
        connection, job: JobRecord, teams: TeamRepository, authorization: dict, now: int
    ) -> bool:
        account = authorization["connection"]["account_slot"] or "local"
        total, project, slot, writer = connection.execute(
            """WITH holds AS (
                SELECT j.project_id,a.runtime,a.account_slot,a.worktree_path
                FROM native_attempts a JOIN jobs j ON j.id=a.job_id WHERE a.held=1
                UNION ALL
                SELECT j.project_id,q.runtime,q.account_slot,q.worktree_path
                FROM execution_queue q JOIN jobs j ON j.id=q.job_id
                WHERE q.status='waiting' AND q.owner IS NOT NULL AND q.lease_until_ms>?
            )
            SELECT count(*),count(CASE WHEN project_id=? THEN 1 END),
                   count(CASE WHEN runtime=? AND account_slot=? THEN 1 END),
                   count(CASE WHEN worktree_path!='' AND worktree_path=? THEN 1 END)
            FROM holds""",
            (now, job.project_id, job.runtime.value, account, job.worktree_path or ""),
        ).fetchone()
        if (
            total >= teams.system.max_active_agents
            or project >= authorization["team"]["max_active"]
            or slot
            or writer
        ):
            return False
        return (
            connection.execute(
                """SELECT 1 FROM account_cooldowns
                WHERE runtime=? AND account_slot=? AND retry_after_ms>?""",
                (job.runtime.value, account, now),
            ).fetchone()
            is None
        )

    def _admit(
        self,
        connection,
        job: JobRecord,
        owner: str,
        authorization: dict,
        identity: dict,
        *,
        now: int,
        attempt_id: str | None = None,
        generation: int = 1,
        wait_ms: int | None = None,
    ) -> NativeAttempt:
        attempt_id = attempt_id or f"attempt-{uuid4().hex}"
        connection.execute(
            """INSERT INTO native_attempts
            (id,job_id,owner,account_slot,worktree_path,worktree_identity,authorization,
                phase,held,runtime,generation,lease_until_ms)
            VALUES (?,?,?,?,?,?,?,'admitted',1,?,?,?)""",
            (
                attempt_id,
                job.id,
                owner,
                authorization["connection"]["account_slot"] or "local",
                job.worktree_path or "",
                encode(identity),
                encode(authorization),
                job.runtime.value,
                generation,
                now + self.lease_ms,
            ),
        )
        self._transition(connection, job, JobState.RUNNING)
        payload = {"attempt_id": attempt_id, "generation": generation}
        if wait_ms is not None:
            payload["queue_wait_ms"] = wait_ms
        self._event(connection, job.id, "native.admitted", payload, f"{attempt_id}:admitted")
        self._event(
            connection,
            job.id,
            "native.dispatch.granted",
            {"attempt_id": attempt_id, "generation": generation},
            f"{attempt_id}:granted",
        )
        return self._get(connection, job.id)

    def queued(self, job_id: str) -> dict | None:
        with self._connection() as connection:
            row = connection.execute(
                f"""SELECT *, (SELECT count(*) FROM execution_queue q
                    WHERE q.status='waiting' AND q.owner IS NULL AND q.ticket <= mine.ticket
                    AND (q.runtime='local')=(mine.runtime='local')
                    AND {READY_TICKET}) AS position
                    FROM execution_queue mine WHERE job_id=? AND status != 'claimed'""",
                (job_id,),
            ).fetchone()
            if row is None:
                return None
            status = row["status"]
            job = JobRepository._to_record(JobRepository._select_by_id(connection, job_id))
            waiting = status == "waiting"
            dependencies = waiting and JobRepository.dependency_status(connection, job) != "ready"
            return {
                "attempt_id": row["attempt_id"],
                "job_id": job_id,
                "phase": "queued" if waiting else "settled",
                "cancel_requested": status == "cancelled",
                "outcome": None if waiting else status,
                "runtime": row["runtime"],
                "mode": "local" if row["runtime"] == "local" else "subscription",
                "queue_position": (
                    row["position"]
                    if waiting and not dependencies and row["owner"] is None
                    else None
                ),
                "wait_reason": "dependencies" if dependencies else None,
                "generation": row["generation"],
            }

    def enqueue(self, expected: JobRecord, teams: TeamRepository, identity: dict) -> None:
        with self._write_connection() as connection:
            if (
                connection.execute(
                    "SELECT 1 FROM execution_queue WHERE job_id=?", (expected.id,)
                ).fetchone()
                or self._get(connection, expected.id) is not None
            ):
                return
            job = JobRepository._to_record(JobRepository._select_by_id(connection, expected.id))
            if job != expected or job.state is not JobState.QUEUED:
                raise NativeConflictError("Only the current queued task may enter the scheduler.")
            binding = teams.authorize(connection, job, require_ready=False)
            dependencies = JobRepository.dependency_status(connection, job)
            reason = "operator_start"
            if dependencies == "blocked":
                reason = "dependency_failed"
            elif dependencies == "ready" and job.runtime is JobRuntime.LOCAL:
                count = connection.execute(
                    f"""SELECT count(*) FROM execution_queue q
                        WHERE q.status='waiting' AND q.owner IS NULL
                        AND q.runtime='local' AND {READY_TICKET}"""
                ).fetchone()[0]
                if count >= teams.system.max_local_waiting:
                    reason = "queue_capacity"
            attempt_id = f"attempt-{uuid4().hex}"
            status = "waiting" if reason == "operator_start" else "blocked"
            connection.execute(
                """INSERT INTO execution_queue
                    (job_id,attempt_id,status,runtime,worktree_identity,account_slot,worktree_path)
                    VALUES (?,?,?,?,?,?,?)""",
                (
                    job.id,
                    attempt_id,
                    status,
                    job.runtime.value,
                    encode(identity),
                    binding["connection"]["account_slot"] or "local",
                    job.worktree_path or "",
                ),
            )
            if status == "blocked":
                self._transition(connection, job, JobState.BLOCKED)
            self._event(
                connection,
                job.id,
                self._queue_event(job.runtime, status),
                {"attempt_id": attempt_id, "reason": reason},
                f"{attempt_id}:queue",
            )

    @staticmethod
    def _queue_event(runtime: JobRuntime, state: str) -> str:
        prefix = "local" if runtime is JobRuntime.LOCAL else "native"
        return f"{prefix}.queue.{state}"

    def has_work(self) -> bool:
        with self._connection() as connection:
            return (
                connection.execute(
                    """SELECT 1 FROM execution_queue WHERE status='waiting'
                    UNION ALL SELECT 1 FROM native_attempts
                        WHERE held=1 AND phase!='reconcile' LIMIT 1"""
                ).fetchone()
                is not None
            )

    def reserve_next(
        self, teams: TeamRepository, owner: str
    ) -> tuple[QueueLease, JobRecord] | None:
        with self._write_connection() as connection:
            now = self.clock()
            self._recover(connection, now)
            candidates = connection.execute(
                """SELECT * FROM execution_queue
                    WHERE status='waiting' AND owner IS NULL ORDER BY ticket"""
            ).fetchall()
            for row in candidates:
                job = JobRepository._to_record(
                    JobRepository._select_by_id(connection, row["job_id"])
                )
                if job.project_id not in teams.project_ids:
                    continue
                reason = None
                try:
                    authorization = teams.authorize(connection, job, require_ready=False)
                    if job.runtime != row["runtime"] or job.state is not JobState.QUEUED:
                        raise TeamConflictError("The queued job no longer admits execution.")
                except (TeamStoreError, ValueError):
                    reason = "authority_changed"
                else:
                    dependencies = JobRepository.dependency_status(connection, job)
                    if dependencies == "waiting":
                        continue
                    if dependencies == "blocked":
                        reason = "dependency_failed"
                if reason is not None:
                    connection.execute(
                        "UPDATE execution_queue SET status='blocked' WHERE ticket=?",
                        (row["ticket"],),
                    )
                    if job.state is JobState.QUEUED:
                        self._transition(connection, job, JobState.BLOCKED)
                    self._event(
                        connection,
                        job.id,
                        self._queue_event(job.runtime, "blocked"),
                        {"attempt_id": row["attempt_id"], "reason": reason},
                        f"{row['attempt_id']}:blocked",
                    )
                    continue
                if not self._capacity(connection, job, teams, authorization, now):
                    continue
                lease = QueueLease(
                    job.id,
                    row["attempt_id"],
                    owner,
                    row["generation"] + 1,
                    json.loads(row["worktree_identity"]),
                )
                connection.execute(
                    """UPDATE execution_queue
                        SET owner=?,generation=?,lease_until_ms=? WHERE ticket=?""",
                    (owner, lease.generation, now + self.lease_ms, row["ticket"]),
                )
                self._event(
                    connection,
                    job.id,
                    "native.reserved",
                    {"attempt_id": lease.attempt_id, "generation": lease.generation},
                    f"{lease.attempt_id}:reserved",
                )
                return lease, job
            return None

    @staticmethod
    def _select_lease(connection, lease: QueueLease, now: int):
        return connection.execute(
            """SELECT * FROM execution_queue WHERE job_id=? AND attempt_id=? AND owner=?
                AND generation=? AND status='waiting' AND lease_until_ms>?""",
            (lease.job_id, lease.attempt_id, lease.owner, lease.generation, now),
        ).fetchone()

    def grant(self, lease: QueueLease, expected: JobRecord, teams: TeamRepository) -> NativeAttempt:
        with self._write_connection() as connection:
            now = self.clock()
            ticket = self._select_lease(connection, lease, now)
            if ticket is None:
                raise NativeConflictError("Execution reservation is no longer current.")
            job = JobRepository._to_record(JobRepository._select_by_id(connection, lease.job_id))
            if job != expected or job.state is not JobState.QUEUED:
                raise NativeConflictError("Task changed before dispatch.")
            authorization = teams.authorize(connection, job)
            connection.execute(
                "UPDATE execution_queue SET status='claimed' WHERE ticket=?", (ticket["ticket"],)
            )
            wait = datetime.now(UTC) - datetime.fromisoformat(ticket["enqueued_at"])
            return self._admit(
                connection,
                job,
                lease.owner,
                authorization,
                lease.worktree_identity,
                now=now,
                attempt_id=lease.attempt_id,
                generation=lease.generation,
                wait_ms=max(0, int(wait.total_seconds() * 1000)),
            )

    def reject(self, lease: QueueLease) -> None:
        with self._write_connection() as connection:
            if self._select_lease(connection, lease, self.clock()) is None:
                return
            job = JobRepository._to_record(JobRepository._select_by_id(connection, lease.job_id))
            connection.execute(
                "UPDATE execution_queue SET status='blocked' WHERE job_id=?", (job.id,)
            )
            if job.state is JobState.QUEUED:
                self._transition(connection, job, JobState.BLOCKED)
            self._event(
                connection,
                job.id,
                self._queue_event(job.runtime, "blocked"),
                {"attempt_id": lease.attempt_id, "reason": "dispatch_scope_changed"},
                f"{lease.attempt_id}:blocked",
            )

    def recover(self) -> None:
        with self._write_connection() as connection:
            self._recover(connection, self.clock())

    def _recover(self, connection, now: int) -> None:
        for row in connection.execute(
            """SELECT * FROM execution_queue
                WHERE status='waiting' AND owner IS NOT NULL AND lease_until_ms<=?""",
            (now,),
        ).fetchall():
            connection.execute(
                """UPDATE execution_queue SET owner=NULL,lease_until_ms=NULL,attempt_id=?
                    WHERE ticket=?""",
                (f"attempt-{uuid4().hex}", row["ticket"]),
            )
            self._event(
                connection,
                row["job_id"],
                "native.reservation.expired",
                {"attempt_id": row["attempt_id"], "generation": row["generation"]},
                f"{row['attempt_id']}:expired",
            )
        for row in connection.execute(
            """SELECT * FROM native_attempts WHERE held=1 AND phase!='reconcile'
                AND (lease_until_ms IS NULL OR lease_until_ms<=?)""",
            (now,),
        ).fetchall():
            self._quarantine(connection, self._record(row))

    def cancel_queued(self, job_id: str, attempt_id: str) -> bool:
        with self._write_connection() as connection:
            row = connection.execute(
                "SELECT * FROM execution_queue WHERE job_id=?", (job_id,)
            ).fetchone()
            if row is None or row["status"] == "claimed":
                return False
            if row["attempt_id"] != attempt_id:
                raise NativeConflictError("Queued attempt does not match the cancellation.")
            if row["status"] == "waiting":
                job = JobRepository._to_record(JobRepository._select_by_id(connection, job_id))
                self._transition(connection, job, JobState.CANCELLED)
                connection.execute(
                    "UPDATE execution_queue SET status='cancelled' WHERE job_id=?", (job_id,)
                )
                self._event(
                    connection,
                    job_id,
                    self._queue_event(job.runtime, "cancelled"),
                    {"attempt_id": attempt_id},
                    f"{attempt_id}:cancelled",
                )
            return True

    def check(self, attempt: NativeAttempt, teams: TeamRepository) -> NativeAttempt:
        with self._connection() as connection:
            return self._check(connection, attempt, teams)

    def _check(self, connection, attempt: NativeAttempt, teams: TeamRepository) -> NativeAttempt:
        current = self._owned(connection, attempt)
        job = JobRepository._to_record(JobRepository._select_by_id(connection, attempt.job_id))
        if (
            current.phase == "reconcile"
            or current.cancel_requested
            or job.state is not JobState.RUNNING
        ):
            raise NativeConflictError("Native execution is stopped or needs reconciliation.")
        try:
            if teams.authorize(connection, job) != attempt.authorization:
                raise TeamConflictError("Attempt authority changed.")
        except (TeamStoreError, ValueError) as error:
            raise NativeConflictError("Native execution authority was revoked.") from error
        return current

    def renew(self, attempt: NativeAttempt, teams: TeamRepository) -> None:
        with self._write_connection() as connection:
            current = self._check(connection, attempt, teams)
            expires = max(current.lease_until_ms, self.clock() + self.lease_ms)
            connection.execute(
                "UPDATE native_attempts SET lease_until_ms=? WHERE id=?", (expires, attempt.id)
            )

    def bind(self, attempt: NativeAttempt, session_id: str, teams: TeamRepository) -> None:
        if not isinstance(session_id, str) or not session_id or len(session_id) > 256:
            raise NativeConflictError("Native session identity is invalid.")
        with self._write_connection() as connection:
            current = self._check(connection, attempt, teams)
            if current.session_id not in {None, session_id}:
                raise NativeConflictError("Native session identity changed.")
            connection.execute(
                "UPDATE native_attempts SET session_id = ?, phase = 'running' WHERE id = ?",
                (session_id, attempt.id),
            )
            self._event(
                connection,
                attempt.job_id,
                "native.session.bound",
                {"attempt_id": attempt.id},
                f"{attempt.id}:session",
            )
            # CLI session IDs come from the validated CLI stream. Ollama's ID is local.
            if current.runtime is not JobRuntime.LOCAL:
                self._acknowledge(connection, current)

    def _acknowledge(self, connection, attempt: NativeAttempt) -> None:
        if attempt.acknowledged_at_ms is not None:
            return
        connection.execute(
            "UPDATE native_attempts SET acknowledged_at_ms=? WHERE id=?",
            (self.clock(), attempt.id),
        )
        self._event(
            connection,
            attempt.job_id,
            "native.dispatch.acknowledged",
            {"attempt_id": attempt.id, "generation": attempt.generation},
            f"{attempt.id}:ack",
        )

    def append(self, attempt: NativeAttempt, event: RuntimeEvent, teams: TeamRepository) -> None:
        if event.kind is RuntimeEventKind.COMPLETION:
            raise NativeConflictError("Native completion requires atomic settlement.")
        with self._write_connection() as connection:
            current = self._check(connection, attempt, teams)
            self._runtime_event(connection, current, event)
            if current.runtime is JobRuntime.LOCAL and event.kind in {
                RuntimeEventKind.TEXT,
                RuntimeEventKind.USAGE,
                RuntimeEventKind.TOOL,
            }:
                self._acknowledge(connection, current)

    def _runtime_event(self, connection, attempt: NativeAttempt, event: RuntimeEvent) -> None:
        if event.job_id != attempt.job_id or event.runtime is not attempt.runtime:
            raise NativeConflictError("Native event belongs to another attempt.")
        payload = redact(event.payload)
        payload.update(
            attempt_id=attempt.id, runtime=event.runtime.value, generation=attempt.generation
        )
        self._event(
            connection,
            attempt.job_id,
            f"runtime.{event.kind.value}",
            payload,
            f"{attempt.id}:event:{event.sequence}",
        )

    def cancel(
        self, job_id: str, attempt_id: str, *, actor: str | None = None, channel: str = "local"
    ) -> NativeAttempt:
        if actor is not None and (not isinstance(actor, str) or not 1 <= len(actor) <= 200):
            raise NativeConflictError("Cancellation actor is invalid.")
        if channel not in {"local", "telegram"}:
            raise NativeConflictError("Cancellation channel is invalid.")
        with self._write_connection() as connection:
            current = self._get(connection, job_id)
            if current is None or current.id != attempt_id:
                raise NativeConflictError("Native attempt does not match the cancellation.")
            if current.phase != "settled" and not current.cancel_requested:
                connection.execute(
                    "UPDATE native_attempts SET cancel_requested = 1 WHERE id = ?", (attempt_id,)
                )
                self._event(
                    connection,
                    job_id,
                    "native.cancel.requested",
                    {
                        "attempt_id": attempt_id,
                        **({"actor": actor, "channel": channel} if actor else {}),
                    },
                    f"{attempt_id}:cancel",
                )
            return self._get(connection, job_id)

    def finish(
        self,
        attempt: NativeAttempt,
        outcome: str,
        *,
        blocked: bool = False,
        metrics: dict | None = None,
        completion: RuntimeEvent | None = None,
        teams: TeamRepository | None = None,
        rate_limited: bool = False,
    ) -> str:
        target = {
            "completed": JobState.VERIFYING,
            "failed": JobState.FAILED,
            "cancelled": JobState.CANCELLED,
        }.get(outcome)
        if target is None:
            raise NativeConflictError("Native outcome is invalid.")
        with self._write_connection() as connection:
            current = self._owned(connection, attempt)
            if current.cancel_requested:
                outcome, target = "cancelled", JobState.CANCELLED
                completion, metrics = None, None
            if completion is not None:
                if (
                    teams is None
                    or completion.kind is not RuntimeEventKind.COMPLETION
                    or completion.payload["status"] != outcome
                    or current.session_id is None
                ):
                    raise NativeConflictError("Native completion does not match its settlement.")
                self._check(connection, current, teams)
                self._runtime_event(connection, current, completion)
                if current.runtime is JobRuntime.LOCAL and outcome == "completed":
                    self._acknowledge(connection, current)
            job = JobRepository._to_record(JobRepository._select_by_id(connection, attempt.job_id))
            order = job.request_snapshot.get("work_order")
            writes = (
                attempt.authorization["profile"]["allowed_write_paths"]
                if order is None
                else order["write_paths"]
            )
            if target is JobState.VERIFYING and not writes:
                target = JobState.COMPLETED
            if target is JobState.FAILED and blocked:
                target = JobState.BLOCKED
            self._transition(connection, job, target)
            connection.execute(
                "UPDATE native_attempts SET phase='settled', held=0, outcome=? WHERE id=?",
                (outcome, attempt.id),
            )
            self._event(
                connection,
                job.id,
                "native.settled",
                {"attempt_id": attempt.id, "outcome": outcome, "state": target.value},
                f"{attempt.id}:settled",
            )
            if metrics:
                self._event(
                    connection, job.id, "runtime.metrics", redact(metrics), f"{attempt.id}:metrics"
                )
            if rate_limited and current.runtime in {JobRuntime.CODEX, JobRuntime.CLAUDE}:
                now = self.clock()
                connection.execute(
                    """INSERT INTO account_cooldowns VALUES (?,?,?,?)
                    ON CONFLICT(runtime,account_slot) DO UPDATE SET
                        observed_at_ms=excluded.observed_at_ms,retry_after_ms=excluded.retry_after_ms
                    WHERE account_cooldowns.retry_after_ms < excluded.retry_after_ms""",
                    (current.runtime.value, current.account_slot, now, now + ACCOUNT_COOLDOWN_MS),
                )
            return outcome

    def cooldown(self, binding: dict) -> dict | None:
        source = binding["connection"]
        if source["kind"] not in {"codex", "claude"}:
            return None
        with self._connection() as connection:
            row = connection.execute(
                """SELECT observed_at_ms,retry_after_ms FROM account_cooldowns
                    WHERE runtime=? AND account_slot=? AND retry_after_ms>?""",
                (source["kind"], source["account_slot"], self.clock()),
            ).fetchone()
        if row is None:
            return None
        return {
            "state": "rate_limited",
            "observed_at": datetime.fromtimestamp(row["observed_at_ms"] / 1000, UTC).isoformat(),
            "retry_after": datetime.fromtimestamp(row["retry_after_ms"] / 1000, UTC).isoformat(),
            "reset_at": None,
            "quota_remaining": None,
        }

    def quarantine(self, attempt: NativeAttempt) -> None:
        with self._write_connection() as connection:
            self._quarantine(connection, self._owned(connection, attempt, quarantine=True))

    def _quarantine(self, connection, attempt: NativeAttempt) -> None:
        if attempt.phase == "reconcile":
            return
        connection.execute("UPDATE native_attempts SET phase='reconcile' WHERE id=?", (attempt.id,))
        self._event(
            connection,
            attempt.job_id,
            "native.reconciliation.required",
            {"attempt_id": attempt.id, "generation": attempt.generation},
            f"{attempt.id}:reconcile",
        )

    def _owned(
        self, connection, attempt: NativeAttempt, *, quarantine: bool = False
    ) -> NativeAttempt:
        current = self._get(connection, attempt.job_id)
        if (
            current is None
            or current.id != attempt.id
            or current.owner != attempt.owner
            or current.generation != attempt.generation
            or not current.held
            or (not quarantine and current.needs_reconciliation(self.clock()))
        ):
            raise NativeConflictError("Native attempt ownership is unavailable.")
        return current
