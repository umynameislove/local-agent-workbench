from __future__ import annotations

import hashlib
import string
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from uuid import uuid4

from .db import (
    JobAlreadyExistsError,
    JobNotFoundError,
    JobRecord,
    JobRepository,
    JobRepositoryError,
    ProjectNotFoundError,
    ProjectRecord,
    ProjectRepository,
    ProjectRepositoryError,
)
from .engine import (
    CONFIG_VERSION,
    JobCreate,
    JobRuntime,
    ProcessRunnerError,
    run_process,
)
from .project_policy import (
    Operation,
    PolicyError,
    project_snapshot,
    require_operation,
    require_runtime,
)
from .runtime_routing import RouteConflict, RouteRequest, RuntimeObservations, choose_route
from .secret_gate import SecretScanner
from .team_config import TeamConfigError
from .team_store import TeamRepository, TeamStoreError, encode
from .work_order import RequestAction, WorkOrderSpec

PROJECT_POLICY_VERSION = 1
_ALLOWED_FIELDS = frozenset(
    {"project_id", "request", "runtime", "model", "agent_id", "intent", "routing"}
)
_REQUIRED_FIELDS = frozenset({"project_id", "request"})
_MAX_REQUEST_BYTES = 262_144


class JobSubmissionError(RuntimeError):
    """Base error for sanitized job submission failures."""


class JobSubmissionValidationError(JobSubmissionError):
    """Raised when a client submission violates the public contract."""


class JobSubmissionNotFoundError(JobSubmissionError):
    """Raised when the selected project does not exist."""


class JobSubmissionConflictError(JobSubmissionError):
    """Raised when current project state cannot produce a coherent job."""


class JobSubmissionUnavailableError(JobSubmissionError):
    """Raised when required local infrastructure is unavailable."""


@dataclass(frozen=True)
class JobSubmission:
    project_id: str
    request: str
    runtime: JobRuntime = JobRuntime.AUTO
    model: str | None = None
    agent_id: str | None = None
    intent: WorkOrderSpec | None = None
    routing: RouteRequest | None = None

    @classmethod
    def from_payload(cls, payload: object) -> JobSubmission:
        if not isinstance(payload, Mapping) or any(not isinstance(key, str) for key in payload):
            raise JobSubmissionValidationError("Job submission must be an object.")
        fields = set(payload)
        if missing := _REQUIRED_FIELDS - fields:
            names = ", ".join(sorted(missing))
            raise JobSubmissionValidationError(f"Job submission requires {names}.")
        if fields - _ALLOWED_FIELDS:
            raise JobSubmissionValidationError("Job submission contains unsupported fields.")

        project_id = payload["project_id"]
        request = payload["request"]
        runtime_value = payload.get("runtime", JobRuntime.AUTO.value)
        model = payload.get("model")
        if (
            not isinstance(project_id, str)
            or not project_id
            or project_id != project_id.strip()
            or "\x00" in project_id
        ):
            raise JobSubmissionValidationError("Job project_id is invalid.")
        if (
            not isinstance(request, str)
            or not request.strip()
            or "\x00" in request
            or len(request.encode("utf-8")) > _MAX_REQUEST_BYTES
        ):
            raise JobSubmissionValidationError("Job request is invalid.")
        if not isinstance(runtime_value, str):
            raise JobSubmissionValidationError("Job runtime is invalid.")
        try:
            runtime = JobRuntime(runtime_value)
        except ValueError:
            raise JobSubmissionValidationError("Job runtime is invalid.") from None
        if model is not None and (
            not isinstance(model, str)
            or not model
            or model != model.strip()
            or "\x00" in model
            or SecretScanner.text_findings(model)
        ):
            raise JobSubmissionValidationError("Job model is invalid.")
        agent_id = payload.get("agent_id")
        if agent_id is not None and (
            not isinstance(agent_id, str)
            or not agent_id
            or agent_id != agent_id.strip()
            or len(agent_id) > 192
            or "\x00" in agent_id
        ):
            raise JobSubmissionValidationError("Job agent identity is invalid.")
        if SecretScanner.text_findings(request):
            raise JobSubmissionValidationError("Remove credentials from the task request.")
        try:
            intent = WorkOrderSpec.from_payload(payload["intent"]) if "intent" in fields else None
            routing = RouteRequest.from_payload(payload["routing"]) if "routing" in fields else None
            if routing is not None and intent is None:
                raise ValueError("Routing requires an explicit work order.")
        except (TypeError, ValueError):
            raise JobSubmissionValidationError(
                "Work order or routing fields are invalid."
            ) from None
        return cls(project_id, request, runtime, model, agent_id, intent, routing)


class JobSubmissionService:
    """Create one durable job from server observed project and Git state."""

    def __init__(
        self,
        projects: ProjectRepository,
        jobs: JobRepository,
        *,
        active_project_ids: frozenset[str],
        id_factory: Callable[[], str] | None = None,
        teams: TeamRepository | None = None,
        observations: RuntimeObservations | None = None,
        config_version: int = CONFIG_VERSION,
    ) -> None:
        if not isinstance(projects, ProjectRepository) or not isinstance(jobs, JobRepository):
            raise TypeError("Job submission requires project and job repositories.")
        if id_factory is not None and not callable(id_factory):
            raise TypeError("Job id factory must be callable.")
        if not isinstance(active_project_ids, frozenset) or any(
            not isinstance(project_id, str) for project_id in active_project_ids
        ):
            raise TypeError("Active project ids must be a frozenset of strings.")
        self._projects = projects
        self._jobs = jobs
        self._active_project_ids = active_project_ids
        self._id_factory = id_factory or (lambda: f"job-{uuid4().hex}")
        self._teams = teams
        self._observations = observations or RuntimeObservations()
        self._config_version = config_version

    async def submit(self, payload: object) -> JobRecord:
        job = await self.prepare(payload)
        try:
            return self._jobs.create(job)
        except JobAlreadyExistsError as error:
            raise JobSubmissionConflictError("Job identity already exists.") from error
        except JobRepositoryError as error:
            raise JobSubmissionUnavailableError("Job storage is unavailable.") from error

    async def _resolve(self, submission: JobSubmission, source: str) -> tuple[JobSubmission, dict]:
        project = self._load_project(submission.project_id)
        binding = None
        route = None
        if submission.agent_id is not None or submission.routing is not None:
            if self._teams is None:
                raise JobSubmissionConflictError("Project teams are not configured.")
            if submission.routing is not None and source == "telegram":
                raise JobSubmissionConflictError("Telegram uses the selected project agent.")
            try:
                selection = submission.routing or RouteRequest()
                affinity = self._affinity(project.id, selection.affinity_job_id)
                if (
                    selection.mode == "auto"
                    and selection.task != "implement"
                    and (submission.intent is not None and submission.intent.write_paths is None)
                ):
                    submission = replace(
                        submission, intent=replace(submission.intent, write_paths=())
                    )
                try:
                    binding, route = choose_route(
                        self._teams,
                        project,
                        selection=selection,
                        intent=submission.intent,
                        agent_id=submission.agent_id,
                        desired=submission.runtime,
                        model=submission.model,
                        affinity=affinity,
                        observations=self._observations,
                    )
                except RouteConflict:
                    if submission.intent is not None or submission.agent_id is None:
                        raise
                    # Older clients can keep a record even when its profile cannot execute.
                    binding = self._teams.snapshot(project.id, submission.agent_id)
                selected = JobRuntime(binding["connection"]["kind"])
                selected_model = binding["model"]["model"]
                if submission.runtime not in {JobRuntime.AUTO, selected} or (
                    submission.model is not None and submission.model != selected_model
                ):
                    raise TeamConfigError("Submission conflicts with the selected agent.")
                submission = replace(submission, runtime=selected, model=selected_model)
            except (TeamConfigError, TeamStoreError, ValueError) as error:
                raise JobSubmissionConflictError(
                    str(error)
                    if submission.routing is not None
                    else "Selected agent is unavailable for this project."
                ) from error
        if project.permission_mode == "never" and submission.intent is not None:
            if submission.intent.action is RequestAction.EXECUTE:
                raise JobSubmissionConflictError("Project policy prohibits this operation.")
            repo_head = None
        else:
            repo_head = await self._read_repo_head(Path(project.root))
        snapshot = {
            "config_version": self._config_version,
            "model": submission.model,
            "policy_version": PROJECT_POLICY_VERSION,
            "project": project_snapshot(project),
            "prompt_hash": f"sha256:{hashlib.sha256(submission.request.encode()).hexdigest()}",
            "repo_head": repo_head,
            "runtime": submission.runtime.value,
        }
        if binding is not None:
            snapshot["agent_binding"] = binding
        if route is not None and source != "telegram":
            snapshot["route"] = route
        if submission.intent is not None:
            try:
                order = submission.intent.bind(project, source, repo_head, binding)
                if SecretScanner.text_findings(encode(order)):
                    raise PolicyError("Remove credentials from the work order.")
                if submission.intent.action is RequestAction.EXECUTE:
                    require_operation(
                        project.permission_mode,
                        Operation.WRITE if order["write_paths"] else Operation.READ,
                    )
                    if binding is not None:
                        connection = binding["connection"]
                        require_runtime(
                            order["sensitivity"],
                            project.cloud_allowed,
                            connection["kind"],
                            destination=connection["id"],
                        )
                for identity in order["depends_on"]:
                    if self._jobs.get(identity).project_id != project.id:
                        raise PolicyError("Work order dependencies must belong to this project.")
            except JobNotFoundError:
                raise JobSubmissionConflictError("Work order dependency is unavailable.") from None
            except JobRepositoryError:
                raise JobSubmissionUnavailableError(
                    "Work order dependency cannot be read."
                ) from None
            except PolicyError as error:
                raise JobSubmissionConflictError(str(error)) from None
            snapshot["work_order"] = order
        return submission, snapshot

    async def preview(self, project_id: str, payload: object) -> dict:
        submission = JobSubmission.from_payload(payload)
        if submission.project_id != project_id:
            raise JobSubmissionNotFoundError("Project does not exist.")
        if submission.intent is None:
            raise JobSubmissionValidationError("Select the request action before previewing.")
        _, snapshot = await self._resolve(submission, "preview")
        return {
            "project_id": project_id,
            "disposition": "preview",
            "work_order": snapshot["work_order"],
            **({"route": snapshot["route"]} if "route" in snapshot else {}),
        }

    def _affinity(self, project_id: str, job_id: str | None) -> dict | None:
        if job_id is None:
            return None
        try:
            job = self._jobs.get(job_id)
        except JobRepositoryError:
            raise JobSubmissionConflictError(
                "A prior task is unavailable in this project."
            ) from None
        if job.project_id != project_id:
            raise JobSubmissionConflictError("A prior task is unavailable in this project.")
        return job.request_snapshot.get("agent_binding")

    async def prepare(self, payload: object, *, source: str = "local") -> JobCreate:
        """Freeze a validated submission before its explicit durable confirmation."""
        submission = JobSubmission.from_payload(payload)
        if submission.intent is not None and submission.intent.action is not RequestAction.EXECUTE:
            raise JobSubmissionValidationError("This request action only prepares a preview.")
        submission, snapshot = await self._resolve(submission, source)
        return JobCreate(
            id=self._id_factory(),
            project_id=submission.project_id,
            request=submission.request,
            request_snapshot=snapshot,
            runtime=submission.runtime,
            model=submission.model,
        )

    def commit_prepared(self, job: JobCreate, actor: str) -> JobRecord:
        """Recover one confirmed phone action without allocating a new task."""
        from .db import EventRepository
        from .engine import EventCreate

        encoded = JobRepository._validate_job(job)
        with self._jobs._write_connection() as connection:
            row = JobRepository._select_by_id(connection, job.id)
            if row is not None:
                existing = JobRepository._to_record(row)
                if existing.request != job.request or dict(existing.request_snapshot) != dict(
                    job.request_snapshot
                ):
                    raise JobSubmissionConflictError(
                        "Confirmed task identity has different content."
                    )
                return existing
            project = self._load_project(job.project_id)
            if project_snapshot(project) != job.request_snapshot["project"]:
                raise JobSubmissionConflictError("Project policy changed before confirmation.")
            if self._teams is None:
                raise JobSubmissionConflictError("Project team is unavailable.")
            self._teams.authorize(connection, job)
            stored = JobRepository._insert(connection, job, encoded)
            event = EventCreate(
                job.id,
                "phone.task.created",
                {"actor": actor, "channel": "telegram"},
                f"phone:{job.id}",
            )
            EventRepository._append(connection, event, *EventRepository._validate_event(event))
            return stored

    def _load_project(self, project_id: str) -> ProjectRecord:
        if project_id not in self._active_project_ids:
            raise JobSubmissionNotFoundError("Project does not exist.")
        try:
            return self._projects.get(project_id)
        except ProjectNotFoundError as error:
            raise JobSubmissionNotFoundError("Project does not exist.") from error
        except ProjectRepositoryError as error:
            raise JobSubmissionUnavailableError("Project storage is unavailable.") from error

    @staticmethod
    async def _read_repo_head(root: Path) -> str:
        try:
            result = await run_process(
                ("git", "rev-parse", "--verify", "HEAD^{commit}"),
                cwd=root,
                timeout=10,
            )
        except ValueError as error:
            raise JobSubmissionConflictError("Project repository is unavailable.") from error
        except ProcessRunnerError as error:
            raise JobSubmissionUnavailableError("Git inspection is unavailable.") from error
        if result.returncode != 0:
            raise JobSubmissionConflictError("Project repository has no readable commit.")
        try:
            head = result.stdout.decode("ascii").strip()
        except UnicodeDecodeError:
            raise JobSubmissionConflictError(
                "Project repository returned an invalid commit."
            ) from None
        if len(head) not in {40, 64} or any(
            character not in string.hexdigits for character in head
        ):
            raise JobSubmissionConflictError("Project repository returned an invalid commit.")
        return head.lower()
