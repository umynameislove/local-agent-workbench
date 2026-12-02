from __future__ import annotations

import hashlib
import json
import re
import string
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from uuid import uuid4

from .db import (
    EventRepository,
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
    TERMINAL_JOB_STATES,
    EventCreate,
    JobCreate,
    JobRuntime,
    JobState,
    JobUpdate,
    ProcessRunnerError,
    run_process,
    validate_job_transition,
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
    {
        "project_id",
        "request",
        "runtime",
        "model",
        "agent_id",
        "intent",
        "routing",
        "supersedes_job_id",
    }
)
_REQUIRED_FIELDS = frozenset({"project_id", "request"})
_MAX_REQUEST_BYTES = 262_144
_GRAPH_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.]{0,63}\Z")
_IDEMPOTENCY_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")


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
    supersedes_job_id: str | None = None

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
        supersedes = payload.get("supersedes_job_id")
        if supersedes is not None and (
            not isinstance(supersedes, str)
            or not supersedes
            or len(supersedes) > 192
            or supersedes != supersedes.strip()
            or "\0" in supersedes
            or intent is None
            or intent.action is not RequestAction.EXECUTE
        ):
            raise JobSubmissionValidationError(
                "A revision requires an explicit work order and task."
            )
        return cls(project_id, request, runtime, model, agent_id, intent, routing, supersedes)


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

    async def submit(self, payload: object, key: str | None = None) -> JobRecord:
        submission = JobSubmission.from_payload(payload)
        receipt = self._receipt_key(payload, key)
        try:
            if receipt is not None:
                self._load_project(submission.project_id)
                with self._jobs._connection() as connection:
                    existing = self._replay(connection, submission.project_id, "task", receipt)
                    if existing is not None:
                        return self._jobs._to_record(
                            self._jobs._select_by_id(connection, existing["id"])
                        )
            job = await self._prepare(submission)
            if receipt is None and submission.supersedes_job_id is None:
                return self._jobs.create(job)
            with self._jobs._write_connection() as connection:
                if receipt is not None:
                    existing = self._replay(connection, job.project_id, "task", receipt)
                    if existing is not None:
                        return self._jobs._to_record(
                            self._jobs._select_by_id(connection, existing["id"])
                        )
                self._supersede(connection, job)
                stored = self._jobs._insert(connection, job, self._jobs._validate_job(job))
                if receipt is not None:
                    self._record_receipt(
                        connection, job.project_id, "task", receipt, {"id": job.id}
                    )
                return stored
        except JobAlreadyExistsError as error:
            raise JobSubmissionConflictError("Job identity already exists.") from error
        except JobRepositoryError as error:
            raise JobSubmissionUnavailableError("Job storage is unavailable.") from error

    async def _resolve(
        self,
        submission: JobSubmission,
        source: str,
        pending_ids: frozenset[str] = frozenset(),
        observed_head: str | None = None,
    ) -> tuple[JobSubmission, dict]:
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
                explicit = (
                    self._teams.snapshot(project.id, submission.agent_id)
                    if submission.agent_id and submission.routing is None and source != "telegram"
                    else None
                )
                if explicit and explicit["connection"]["kind"] == "openrouter":
                    if explicit["profile"]["role"] not in {"reader", "reviewer", "advice"}:
                        raise TeamConfigError(
                            "This API assignment does not have a preparation role."
                        )
                    binding = explicit
                    selected = JobRuntime.AUTO
                else:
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
            repo_head = observed_head or await self._read_repo_head(Path(project.root))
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
                    if (
                        identity not in pending_ids
                        and self._jobs.get(identity).project_id != project.id
                    ):
                        raise PolicyError("Work order dependencies must belong to this project.")
                if submission.supersedes_job_id is not None:
                    prior = self._jobs.get(submission.supersedes_job_id)
                    if prior.project_id != project.id:
                        raise PolicyError("Work order revision is unavailable in this project.")
                    order["request_revision"] = (
                        prior.request_snapshot.get("work_order") or {}
                    ).get("request_revision", 1) + 1
                    snapshot["supersedes_job_id"] = prior.id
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
        return await self._prepare(JobSubmission.from_payload(payload), source=source)

    async def _prepare(
        self,
        submission: JobSubmission,
        *,
        source: str = "local",
        identity: str | None = None,
        pending_ids: frozenset[str] = frozenset(),
        observed_head: str | None = None,
    ) -> JobCreate:
        if submission.intent is not None and submission.intent.action is not RequestAction.EXECUTE:
            raise JobSubmissionValidationError("This request action only prepares a preview.")
        submission, snapshot = await self._resolve(submission, source, pending_ids, observed_head)
        return JobCreate(
            id=identity if identity is not None else self._id_factory(),
            project_id=submission.project_id,
            request=submission.request,
            request_snapshot=snapshot,
            runtime=submission.runtime,
            model=submission.model,
        )

    @staticmethod
    def _receipt_key(payload: object, key: str | None) -> tuple[str, str] | None:
        if key is None:
            return None
        if not _IDEMPOTENCY_KEY.fullmatch(key):
            raise JobSubmissionValidationError("Idempotency key is invalid.")
        try:
            content = encode(payload).encode()
        except (RecursionError, TypeError, ValueError) as error:
            raise JobSubmissionValidationError("Submission cannot be recorded.") from error
        if len(content) > 1_048_576:
            raise JobSubmissionValidationError("Idempotent submission is too large.")
        return hashlib.sha256(key.encode()).hexdigest(), hashlib.sha256(content).hexdigest()

    @staticmethod
    def _replay(
        connection, project_id: str, operation: str, receipt: tuple[str, str]
    ) -> dict | None:
        key_hash, request_hash = receipt
        row = connection.execute(
            """SELECT request_hash,task_ids FROM submission_receipts
                WHERE project_id=? AND operation=? AND key_hash=?""",
            (project_id, operation, key_hash),
        ).fetchone()
        if row is None:
            return None
        if row["request_hash"] != request_hash:
            raise JobSubmissionConflictError(
                "The idempotency key already binds a different request."
            )
        return json.loads(row["task_ids"])

    @staticmethod
    def _record_receipt(
        connection, project_id: str, operation: str, receipt: tuple[str, str], result: dict
    ) -> None:
        connection.execute(
            """INSERT INTO submission_receipts
                (id,project_id,operation,key_hash,request_hash,task_ids)
                VALUES (?,?,?,?,?,?)""",
            (result["id"], project_id, operation, *receipt, encode(result)),
        )

    def _supersede(self, connection, job: JobCreate) -> None:
        prior_id = job.request_snapshot.get("supersedes_job_id")
        if prior_id is None:
            return
        row = self._jobs._select_by_id(connection, prior_id)
        if row is None or row["project_id"] != job.project_id:
            raise JobSubmissionConflictError("Work order revision is unavailable in this project.")
        if connection.execute(
            "SELECT 1 FROM task_links WHERE related_id=? AND kind='supersedes'", (prior_id,)
        ).fetchone():
            raise JobSubmissionConflictError("A newer work order already exists for this task.")
        prior = self._jobs._to_record(row)
        if prior.state not in TERMINAL_JOB_STATES:
            if prior.state not in {JobState.CREATED, JobState.QUEUED}:
                raise JobSubmissionConflictError("Settle the active work order before revising it.")
            validate_job_transition(prior.state, JobState.CANCELLED)
            self._jobs._update(
                connection,
                JobUpdate(
                    prior.id, JobState.CANCELLED, prior.runtime, prior.model, prior.worktree_path
                ),
            )
            connection.execute(
                "UPDATE execution_queue SET status='cancelled' WHERE job_id=? AND status='waiting'",
                (prior.id,),
            )
        event = EventCreate(
            prior.id, "task.superseded", {"successor_job_id": job.id}, f"superseded:{job.id}"
        )
        EventRepository._append(connection, event, *EventRepository._validate_event(event))

    async def submit_graph(self, project_id: str, payload: object, key: str | None) -> dict:
        self._load_project(project_id)
        if (
            not isinstance(payload, dict)
            or payload.keys() != {"tasks"}
            or not isinstance(payload["tasks"], list)
            or not 1 <= len(payload["tasks"]) <= 128
        ):
            raise JobSubmissionValidationError("Provide a graph with one to 128 tasks.")
        receipt = self._receipt_key(payload, key)
        if receipt is None:
            raise JobSubmissionValidationError("Graph creation requires an idempotency key.")
        try:
            with self._jobs._connection() as connection:
                existing = self._replay(connection, project_id, "graph", receipt)
                if existing is not None:
                    return existing
            return await self._create_graph(project_id, payload["tasks"], receipt)
        except JobRepositoryError as error:
            raise JobSubmissionUnavailableError("Graph storage is unavailable.") from error

    async def _create_graph(self, project_id: str, tasks: list, receipt: tuple[str, str]) -> dict:
        project = self._load_project(project_id)
        if project.permission_mode == "never":
            raise JobSubmissionConflictError("Project policy prohibits this operation.")
        if self._teams is None:
            raise JobSubmissionConflictError("Project teams are not configured.")
        specs = {}
        parents = {}
        for node in tasks:
            if (
                not isinstance(node, dict)
                or not {"key", "task"} <= node.keys()
                or node.keys() - {"key", "task", "parent"}
                or not isinstance(node["key"], str)
                or not _GRAPH_KEY.fullmatch(node["key"])
                or node["key"] in specs
                or not isinstance(node["task"], dict)
            ):
                raise JobSubmissionValidationError(
                    "Graph task keys and fields must be distinct and valid."
                )
            alias = node["key"]
            spec = JobSubmission.from_payload({"project_id": project_id, **node["task"]})
            if (
                spec.project_id != project_id
                or spec.intent is None
                or spec.supersedes_job_id is not None
                or (spec.agent_id is None and spec.routing is None)
            ):
                raise JobSubmissionValidationError(
                    "Graph tasks require new explicit orders in this project."
                )
            parent = node.get("parent")
            if parent is not None and (
                not isinstance(parent, str) or not _GRAPH_KEY.fullmatch(parent)
            ):
                raise JobSubmissionValidationError("Graph parent key is invalid.")
            specs[alias] = spec
            parents[alias] = parent
        if any(parent is not None and parent not in specs for parent in parents.values()):
            raise JobSubmissionValidationError("A graph parent must name a task in this graph.")
        try:
            tuple(
                TopologicalSorter(
                    {name: spec.intent.depends_on for name, spec in specs.items()}
                ).static_order()
            )
            tuple(
                TopologicalSorter(
                    {name: (parent,) if parent else () for name, parent in parents.items()}
                ).static_order()
            )
        except CycleError as error:
            raise JobSubmissionValidationError("Task graph contains a cycle.") from error
        ids = {name: self._id_factory() for name in specs}
        pending = frozenset(ids.values())
        graph = {"id": f"graph-{uuid4().hex}", "project_id": project_id, "tasks": ids}
        head = await self._read_repo_head(Path(project.root))
        prepared = []
        for name, spec in specs.items():
            edges = tuple(ids.get(reference, reference) for reference in spec.intent.depends_on)
            if len(set(edges)) != len(edges) or ids[name] in edges:
                raise JobSubmissionValidationError(
                    "Task graph has repeated or self dependent tasks."
                )
            job = await self._prepare(
                replace(spec, intent=replace(spec.intent, depends_on=edges)),
                identity=ids[name],
                pending_ids=pending,
                observed_head=head,
            )
            snapshot = {**job.request_snapshot, "graph_id": graph["id"]}
            if parent := parents[name]:
                snapshot["parent_job_id"] = ids[parent]
            prepared.append(replace(job, request_snapshot=snapshot))
        with self._jobs._write_connection() as connection:
            existing = self._replay(connection, project_id, "graph", receipt)
            if existing is not None:
                return existing
            for job in prepared:
                try:
                    self._teams.authorize(connection, job, require_ready=False)
                except (TeamConfigError, TeamStoreError, ValueError) as error:
                    raise JobSubmissionConflictError(
                        "Project or agent authority changed before graph creation."
                    ) from error
                self._jobs._insert(connection, job, self._jobs._validate_job(job))
            self._record_receipt(connection, project_id, "graph", receipt, graph)
        return graph

    def read_graph(self, project_id: str, graph_id: str) -> dict:
        self._load_project(project_id)
        with self._jobs._connection() as connection:
            row = connection.execute(
                "SELECT task_ids FROM submission_receipts "
                "WHERE project_id=? AND operation='graph' AND id=?",
                (project_id, graph_id),
            ).fetchone()
        if row is None:
            raise JobSubmissionNotFoundError("Task graph does not exist.")
        return json.loads(row["task_ids"])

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
