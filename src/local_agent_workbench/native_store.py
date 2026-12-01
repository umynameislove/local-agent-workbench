from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

from .db import DatabaseError, EventRepository, JobRecord, JobRepository, _Repository
from .engine import EventCreate, JobRuntime, JobState, JobUpdate, validate_job_transition
from .logging_setup import redact
from .team_store import TeamConflictError, TeamRepository, TeamStoreError, encode

READY_TICKET = """NOT EXISTS (
    SELECT 1 FROM task_links l JOIN jobs p ON p.id=l.related_id
    WHERE l.job_id=q.job_id AND l.kind='dependency' AND p.state!='completed'
)"""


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

    def public(self) -> dict[str, object]:
        return {
            "attempt_id": self.id,
            "job_id": self.job_id,
            "phase": self.phase,
            "cancel_requested": self.cancel_requested,
            "outcome": self.outcome,
            "runtime": self.runtime.value,
            "mode": "local" if self.runtime is JobRuntime.LOCAL else "subscription",
        }


class NativeAttemptRepository(_Repository):
    error_type = NativeStoreError
    storage_name = "Native execution"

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
            if connection.execute(
                "SELECT 1 FROM native_attempts WHERE held=1 AND runtime IN ('codex','claude')"
            ).fetchone():
                raise NativeConflictError(
                    "The native execution lane is occupied or needs reconciliation."
                )
            if not self._capacity(connection, job, teams, authorization):
                raise NativeConflictError("Project or application execution capacity is occupied.")
            return self._admit(connection, job, owner, authorization, worktree_identity), True

    @staticmethod
    def _capacity(connection, job: JobRecord, teams: TeamRepository, authorization: dict) -> bool:
        total, project = connection.execute(
            """SELECT count(*), count(CASE WHEN j.project_id = ? THEN 1 END)
               FROM native_attempts a JOIN jobs j ON j.id = a.job_id WHERE a.held=1""",
            (job.project_id,),
        ).fetchone()
        return (
            total < teams.system.max_active_agents and project < authorization["team"]["max_active"]
        )

    def _admit(
        self,
        connection,
        job: JobRecord,
        owner: str,
        authorization: dict,
        identity: dict,
        *,
        attempt_id: str | None = None,
        wait_ms: int | None = None,
    ) -> NativeAttempt:
        attempt_id = attempt_id or f"attempt-{uuid4().hex}"
        connection.execute(
            """INSERT INTO native_attempts
            (id,job_id,owner,account_slot,worktree_path,worktree_identity,authorization,phase,held,runtime)
            VALUES (?,?,?,?,?,?,?,'admitted',1,?)""",
            (
                attempt_id,
                job.id,
                owner,
                authorization["connection"]["account_slot"] or "local",
                job.worktree_path or "",
                encode(identity),
                encode(authorization),
                job.runtime.value,
            ),
        )
        self._transition(connection, job, JobState.RUNNING)
        payload = {"attempt_id": attempt_id}
        if wait_ms is not None:
            payload["queue_wait_ms"] = wait_ms
        self._event(connection, job.id, "native.admitted", payload, f"{attempt_id}:admitted")
        return self._get(connection, job.id)

    def queued(self, job_id: str) -> dict | None:
        with self._connection() as connection:
            row = connection.execute(
                f"""SELECT *, (SELECT count(*) FROM execution_queue q
                    WHERE q.status='waiting' AND q.ticket <= mine.ticket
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
                "queue_position": row["position"] if waiting and not dependencies else None,
                "wait_reason": "dependencies" if dependencies else None,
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
            teams.authorize(connection, job, require_ready=False)
            dependencies = JobRepository.dependency_status(connection, job)
            reason = "operator_start"
            if dependencies == "blocked":
                reason = "dependency_failed"
            elif dependencies == "ready" and job.runtime is JobRuntime.LOCAL:
                count = connection.execute(
                    f"""SELECT count(*) FROM execution_queue q
                        WHERE q.status='waiting' AND q.runtime='local' AND {READY_TICKET}"""
                ).fetchone()[0]
                if count >= teams.system.max_local_waiting:
                    reason = "queue_capacity"
            attempt_id = f"attempt-{uuid4().hex}"
            status = "waiting" if reason == "operator_start" else "blocked"
            connection.execute(
                """INSERT INTO execution_queue(job_id,attempt_id,status,runtime,worktree_identity)
                    VALUES (?,?,?,?,?)""",
                (job.id, attempt_id, status, job.runtime.value, encode(identity)),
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

    def has_waiting(self) -> bool:
        with self._connection() as connection:
            return (
                connection.execute(
                    "SELECT 1 FROM execution_queue WHERE status='waiting' LIMIT 1"
                ).fetchone()
                is not None
            )

    def claim_next(
        self, teams: TeamRepository, owner: str
    ) -> tuple[NativeAttempt, JobRecord] | None:
        with self._write_connection() as connection:
            occupied = {
                row[0] == "local"
                for row in connection.execute("SELECT runtime FROM native_attempts WHERE held=1")
            }
            candidates = connection.execute(
                "SELECT * FROM execution_queue WHERE status='waiting' ORDER BY ticket"
            ).fetchall()
            for row in candidates:
                job = JobRepository._to_record(
                    JobRepository._select_by_id(connection, row["job_id"])
                )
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
                if (job.runtime is JobRuntime.LOCAL) in occupied or not self._capacity(
                    connection, job, teams, authorization
                ):
                    continue
                wait = datetime.now(UTC) - datetime.fromisoformat(row["enqueued_at"])
                attempt = self._admit(
                    connection,
                    job,
                    owner,
                    authorization,
                    json.loads(row["worktree_identity"]),
                    attempt_id=row["attempt_id"],
                    wait_ms=max(0, int(wait.total_seconds() * 1000)),
                )
                connection.execute(
                    "UPDATE execution_queue SET status='claimed' WHERE ticket=?", (row["ticket"],)
                )
                return attempt, job
            return None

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

    def bind(self, attempt: NativeAttempt, session_id: str) -> None:
        if not isinstance(session_id, str) or not session_id or len(session_id) > 256:
            raise NativeConflictError("Native session identity is invalid.")
        with self._write_connection() as connection:
            current = self._owned(connection, attempt)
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

    def append(self, attempt: NativeAttempt, event, teams: TeamRepository | None = None) -> None:
        if event.job_id != attempt.job_id or event.runtime is not attempt.runtime:
            raise NativeConflictError("Native event belongs to another attempt.")
        with self._write_connection() as connection:
            if teams is None:
                self._owned(connection, attempt)
            else:
                self._check(connection, attempt, teams)
            payload = redact(event.payload)
            payload.update(attempt_id=attempt.id, runtime=event.runtime.value)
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
    ) -> None:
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

    def quarantine(self, attempt: NativeAttempt) -> None:
        with self._write_connection() as connection:
            self._owned(connection, attempt)
            connection.execute(
                "UPDATE native_attempts SET phase='reconcile' WHERE id=?", (attempt.id,)
            )
            self._event(
                connection,
                attempt.job_id,
                "native.reconciliation.required",
                {"attempt_id": attempt.id},
                f"{attempt.id}:reconcile",
            )

    def _owned(self, connection, attempt: NativeAttempt) -> NativeAttempt:
        current = self._get(connection, attempt.job_id)
        if (
            current is None
            or current.id != attempt.id
            or current.owner != attempt.owner
            or not current.held
        ):
            raise NativeConflictError("Native attempt ownership is unavailable.")
        return current
