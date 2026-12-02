from __future__ import annotations

import argparse
import asyncio
import json
import os
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from textwrap import shorten
from typing import Annotated
from urllib.parse import unquote

from fastapi import Body, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse

from .approval_service import (
    ApprovalInputError,
    ApprovalMissingError,
    ApprovalService,
    ApprovalStateError,
    ApprovalUnavailableError,
)
from .db import (
    ApprovalRepository,
    ApprovalWorkflowRepository,
    AtomicTransitionService,
    BackupService,
    BackupServiceError,
    Database,
    DatabaseError,
    EventRepository,
    EventRepositoryError,
    JobNotFoundError,
    JobRecord,
    JobRepository,
    JobRepositoryError,
    JobValidationError,
    MemoryReferenceRepository,
    PlannerRepository,
    PlannerRepositoryError,
    PlannerValidationError,
    ProjectNotFoundError,
    ProjectRepository,
    RecoveryService,
    ReviewBundleRepository,
    UsageRepository,
    VerificationRepository,
)
from .diff_service import DiffServiceError
from .documents import DocumentError, DocumentLibrary
from .engine import (
    APP_VERSION,
    RUNTIME_ENV,
    ConfigurationError,
    JobRuntime,
    RetentionConfig,
    RuntimeHome,
    load_configured_projects,
    load_optional_config,
    resolve_runtime_home,
)
from .event_stream import EventStreamCursorError, EventStreamService
from .job_submission import (
    JobSubmissionConflictError,
    JobSubmissionNotFoundError,
    JobSubmissionService,
    JobSubmissionUnavailableError,
    JobSubmissionValidationError,
)
from .local_access import GATEWAY_HEADER, LocalSessions, local_origin
from .logging_setup import REDACTED, configure_logging, redact_text
from .model_library import LibraryConflictError, ModelLibrary
from .native_execution import NativeExecutionService
from .native_store import NativeAttemptRepository, NativeConflictError, NativeStoreError
from .openrouter import fetch_model
from .phone_control import PhoneControl
from .phone_notifications import PhoneNotifications
from .phone_policy import PhonePolicy
from .phone_store import PhoneError
from .planner_view import PlannerView, PlannerViewConflict
from .planning import (
    PlanningConflictError,
    PlanningNotFoundError,
    PlanningUnavailableError,
    ReadOnlyPlanningService,
)
from .project_policy import Operation, PolicyError, project_snapshot, require_operation
from .promotion import (
    PromotionConflictError,
    PromotionInputError,
    PromotionMissingError,
    PromotionReconciliationError,
    PromotionService,
    PromotionUnavailableError,
)
from .reader_routes import ReaderPreviews, reader_routes
from .retention import (
    RetentionConflictError,
    RetentionInputError,
    RetentionMissingError,
    RetentionService,
    RetentionUnavailableError,
)
from .review_bundle import (
    ReviewBundleMissingError,
    ReviewBundleService,
    ReviewBundleStateError,
    ReviewBundleUnavailableError,
)
from .runtime_routing import RuntimeObservations
from .scoped_files import ScopedFileError, list_directory, read_file, relative_path
from .secret_gate import (
    PreReviewSecretGate,
    SecretGateBlockedError,
    SecretGateConflictError,
    SecretGateNotFoundError,
    SecretGateUnavailableError,
    SecretScanner,
)
from .task_workflow import TaskWorkflow, WorkflowConflictError
from .team_config import AgentSystem, TeamConfigError
from .team_store import TeamConflictError, TeamNotFoundError, TeamRepository, TeamStoreError
from .verification import VerificationError, VerificationRunner
from .verification_sandbox import isolated_test_command
from .workspace_control import WorkspaceControl
from .workspace_ui import asset
from .worktree import (
    WorktreeConflictError,
    WorktreeManager,
    WorktreeNotFoundError,
    WorktreeUnavailableError,
)


def create_app(
    env: Mapping[str, str] | None = None,
    *,
    cwd: Path | None = None,
    user_home: Path | None = None,
    job_id_factory: Callable[[], str] | None = None,
    native_adapter_factory: Callable | None = None,
    verification_isolation: Callable = isolated_test_command,
    reader_catalog_fetch: Callable = fetch_model,
    resource_advisor: Callable | None = None,
) -> FastAPI:
    runtime: RuntimeHome = resolve_runtime_home(env, cwd=cwd, user_home=user_home)
    runtime_home_configured = bool(
        (os.environ if env is None else env).get(RUNTIME_ENV, "").strip()
    )
    logger = configure_logging()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        runtime.bootstrap()
        configuration = load_optional_config(runtime.config)
        configured_projects = (
            ()
            if configuration is None
            else await load_configured_projects(runtime.config, config=configuration)
        )
        database = Database(runtime.state_db)
        schema_version = database.initialize()
        app.state.sessions = LocalSessions(runtime.root)
        app.state.runtime = runtime
        app.state.database = database
        app.state.has_project_configuration = configuration is not None
        app.state.project_repository = ProjectRepository(database)
        app.state.projects = tuple(
            app.state.project_repository.register(project) for project in configured_projects
        )
        app.state.job_repository = JobRepository(database)
        app.state.reader_previews = ReaderPreviews()
        system = configuration.agent_system if configuration else AgentSystem()
        app.state.team_repository = TeamRepository(
            database, system, frozenset(project.id for project in app.state.projects)
        )
        app.state.team_repository.seed()
        app.state.native_attempt_repository = NativeAttemptRepository(database)
        observations = RuntimeObservations(app.state.native_attempt_repository.cooldown)
        app.state.job_submission_service = JobSubmissionService(
            app.state.project_repository,
            app.state.job_repository,
            active_project_ids=frozenset(project.id for project in app.state.projects),
            id_factory=job_id_factory,
            teams=app.state.team_repository,
            observations=observations,
            config_version=configuration.version if configuration else 1,
        )
        app.state.event_repository = EventRepository(database)
        app.state.event_stream_service = EventStreamService(
            app.state.job_repository,
            app.state.event_repository,
        )
        app.state.approval_repository = ApprovalRepository(database)
        app.state.approval_workflow_repository = ApprovalWorkflowRepository(
            database, retention=configuration.retention if configuration else RetentionConfig()
        )
        app.state.planner_repository = PlannerRepository(database)
        app.state.planner_view = PlannerView(database)
        app.state.usage_repository = UsageRepository(database)
        app.state.memory_reference_repository = MemoryReferenceRepository(database)
        app.state.verification_repository = VerificationRepository(database)
        app.state.review_bundle_repository = ReviewBundleRepository(database)
        app.state.atomic_transition_service = AtomicTransitionService(database)
        app.state.secret_gate = PreReviewSecretGate(
            app.state.job_repository,
            app.state.event_repository,
            app.state.atomic_transition_service,
        )
        app.state.review_bundle_service = ReviewBundleService(
            app.state.job_repository,
            app.state.event_repository,
            app.state.verification_repository,
            app.state.review_bundle_repository,
        )
        app.state.approval_service = ApprovalService(
            app.state.job_repository,
            app.state.approval_repository,
            app.state.review_bundle_repository,
            app.state.approval_workflow_repository,
        )
        app.state.planning_service = ReadOnlyPlanningService(
            app.state.job_repository,
            app.state.event_repository,
            app.state.atomic_transition_service,
        )
        app.state.worktree_manager = WorktreeManager(
            app.state.job_repository,
            app.state.event_repository,
            app.state.atomic_transition_service,
            runtime.worktrees,
        )
        app.state.native_execution_service = NativeExecutionService(
            app.state.job_repository,
            app.state.project_repository,
            app.state.team_repository,
            app.state.native_attempt_repository,
            app.state.worktree_manager,
            runtime.root,
            adapter_factory=native_adapter_factory,
            observations=observations,
        )
        app.state.promotion_service = PromotionService(
            app.state.project_repository,
            app.state.job_repository,
            app.state.approval_repository,
            app.state.approval_workflow_repository,
            app.state.review_bundle_repository,
            app.state.atomic_transition_service,
            app.state.worktree_manager,
            app.state.approval_service,
            runtime.cache,
            teams=app.state.team_repository,
        )
        app.state.retention_service = RetentionService(
            app.state.job_repository,
            app.state.approval_repository,
            app.state.approval_workflow_repository,
            app.state.review_bundle_repository,
            app.state.event_repository,
            app.state.worktree_manager,
            app.state.approval_service,
            runtime.cache,
        )
        app.state.verification_runner = VerificationRunner(
            app.state.job_repository,
            app.state.verification_repository,
            isolate=verification_isolation,
        )
        app.state.task_workflow = TaskWorkflow(
            app, configuration.verification_commands if configuration else {}
        )
        app.state.phone_control = PhoneControl(
            app.state, configuration.phone_control if configuration else PhonePolicy()
        )
        app.state.recovery_service = RecoveryService(database, runtime.worktrees)
        app.state.recovery_items = app.state.recovery_service.load()
        app.state.schema_version = schema_version
        app.state.native_execution_service.recover_queue()
        logger.info(
            "Runtime storage is ready.",
            extra={
                "event": "runtime.bootstrap.completed",
                "context": {
                    "runtime_home_configured": runtime_home_configured,
                    "schema_version": schema_version,
                    "recovery_jobs": len(app.state.recovery_items),
                },
            },
        )
        try:
            yield
        finally:
            await app.state.native_execution_service.close()

    api = FastAPI(title="Local Agent Workbench", version=APP_VERSION, lifespan=lifespan)

    @api.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, error: RequestValidationError) -> Response:
        return JSONResponse({"detail": "Request fields are invalid."}, status_code=422)

    @api.middleware("http")
    async def local_boundary(request: Request, call_next: Callable) -> Response:
        try:
            origin = local_origin(request)
            path = request.url.path
            if path.startswith("/api/") and path not in {"/api/health", "/api/session"}:
                request.app.state.sessions.require(request, origin)
                _check_project_scope(request)
        except HTTPException as error:
            response = JSONResponse({"detail": error.detail}, status_code=error.status_code)
        else:
            try:
                response = await call_next(request)
            except Exception as error:
                logger.error(
                    "Request could not be completed.",
                    extra={
                        "event": "api.request.failed",
                        "context": {"category": type(error).__name__},
                    },
                )
                response = JSONResponse(
                    {"detail": "Request failed. Reload to reconcile state."}, 500
                )
            if request.method == "GET" and path in {"/", "/api/session"}:
                request.app.state.sessions.issue(response, origin)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Cross-Origin-Resource-Policy"] = "same-origin"
        return response

    @api.get("/api/session", include_in_schema=False)
    async def session() -> Response:
        return Response(status_code=204)

    @api.get("/", include_in_schema=False)
    async def workspace() -> Response:
        return asset("index.html")

    @api.get("/workspace.js", include_in_schema=False)
    async def workspace_script() -> Response:
        return asset("workspace.js")

    @api.get("/project_control.js", include_in_schema=False)
    async def project_control_script() -> Response:
        return asset("project_control.js")

    @api.get("/workbench_shell.js", include_in_schema=False)
    async def workbench_shell_script() -> Response:
        return asset("workbench_shell.js")

    @api.get("/api/settings/library")
    def read_model_library(request: Request) -> dict:
        try:
            return ModelLibrary(runtime.config, request.app.state.team_repository.system).read()
        except ConfigurationError as error:
            raise HTTPException(503, str(error)) from error

    @api.post("/api/settings/library")
    def add_model_library(request: Request, payload: Annotated[object, Body()]) -> dict:
        try:
            return ModelLibrary(runtime.config, request.app.state.team_repository.system).add(
                payload
            )
        except LibraryConflictError as error:
            raise HTTPException(409, str(error)) from error
        except TeamConfigError as error:
            raise HTTPException(422, str(error)) from error
        except ConfigurationError as error:
            raise HTTPException(503, str(error)) from error

    def phone_body(payload, fields):
        if not isinstance(payload, dict) or set(payload) != fields:
            raise HTTPException(422, "Phone request fields are invalid.")

    @api.post("/api/phone/connect")
    def phone_connect(request: Request, payload: Annotated[object, Body()]):
        phone_body(payload, {"bot_id", "owner_id"})
        service = request.app.state.phone_control
        try:
            service.require(payload["bot_id"], payload["owner_id"])
            service.store.recover()
            return service.configuration(payload["bot_id"])
        except (DatabaseError, ConfigurationError):
            raise HTTPException(403, "Phone control is unavailable. Check local policy.") from None

    @api.post("/api/phone/updates")
    async def phone_update(request: Request, payload: Annotated[object, Body()]):
        phone_body(payload, {"bot_id", "update"})
        try:
            return await request.app.state.phone_control.process(
                payload["bot_id"], payload["update"]
            )
        except (DatabaseError, ConfigurationError):
            raise HTTPException(
                409, "Phone update needs reconciliation. No automatic retry."
            ) from None

    @api.post("/api/phone/next")
    def phone_next(request: Request, payload: Annotated[object, Body()]):
        phone_body(payload, {"bot_id", "owner_id"})
        try:
            return {"delivery": PhoneNotifications(request.app.state.phone_control).next(**payload)}
        except (DatabaseError, ConfigurationError):
            raise HTTPException(409, "Phone delivery is unavailable. Check local policy.") from None

    @api.post("/api/phone/ack")
    def phone_ack(request: Request, payload: Annotated[object, Body()]):
        phone_body(payload, {"bot_id", "owner_id", "delivery_id", "message_id"})
        service = request.app.state.phone_control
        try:
            service.require(payload["bot_id"], payload["owner_id"])
            if type(payload["delivery_id"]) is not int or payload["delivery_id"] <= 0:
                raise PhoneError("Delivery identity is invalid.")
            service.store.acknowledge(payload["delivery_id"], payload["message_id"])
            return {"accepted": True}
        except (DatabaseError, ConfigurationError):
            raise HTTPException(409, "Delivery acknowledgement needs reconciliation.") from None

    @api.get("/api/health")
    async def health(request: Request) -> dict[str, object]:
        active: RuntimeHome = request.app.state.runtime
        return {
            "status": "ok",
            "version": APP_VERSION,
            "runtime_home_configured": runtime_home_configured,
            "storage": {
                "root_ready": active.root.is_dir(),
                "logs_ready": active.logs.is_dir(),
                "cache_ready": active.cache.is_dir(),
                "worktrees_ready": active.worktrees.is_dir(),
            },
            "database": {
                "status": "ready",
                "schema_version": request.app.state.schema_version,
            },
        }

    @api.get("/api/bootstrap")
    async def bootstrap(request: Request) -> dict[str, object]:
        return {
            "version": APP_VERSION,
            "windows": ["workspace", "planner"],
            "runtimes": [runtime.value for runtime in JobRuntime],
            "projects": [
                {
                    "id": project.id,
                    "sensitivity": project.sensitivity.value,
                    "cloud_allowed": project.cloud_allowed,
                    "permission_mode": project.permission_mode.value,
                }
                for project in request.app.state.projects
            ],
            "consultant": {
                "role": "advice-only",
                "can_execute": False,
                "can_approve": False,
            },
        }

    @api.get("/api/jobs/{job_id}/events")
    async def job_events(
        request: Request,
        job_id: str,
        last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    ) -> StreamingResponse:
        service: EventStreamService = request.app.state.event_stream_service
        try:
            body = service.subscribe(job_id, last_event_id)
        except (JobNotFoundError, JobValidationError) as error:
            raise HTTPException(status_code=404, detail="Job does not exist.") from error
        except EventStreamCursorError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except (EventRepositoryError, JobRepositoryError) as error:
            raise HTTPException(status_code=503, detail="Event stream is unavailable.") from error
        return StreamingResponse(
            body,
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
            },
        )

    @api.get("/api/jobs")
    async def list_jobs(
        request: Request,
        project_id: str,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
        before_id: str | None = None,
    ) -> dict[str, object]:
        if project_id not in {project.id for project in request.app.state.projects}:
            raise HTTPException(status_code=404, detail="Project does not exist.")
        try:
            jobs = request.app.state.job_repository.list_recent(
                project_id, limit=limit, before_id=before_id
            )
        except JobValidationError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        except JobRepositoryError as error:
            raise HTTPException(status_code=503, detail="Task list is unavailable.") from error
        return {
            "jobs": [_workspace_job(job, summary=True) for job in jobs],
            "next_cursor": jobs[-1].id if len(jobs) == limit else None,
        }

    @api.get("/api/control")
    async def control_status(request: Request, project_id: str) -> dict[str, object]:
        project = _project(request, project_id)
        try:
            remote = GATEWAY_HEADER in request.headers
            counts = (
                {}
                if remote and project.sensitivity in {"internal", "restricted"}
                else request.app.state.job_repository.count_by_runtime_and_state(
                    project_id, remote=remote
                )
            )
        except JobRepositoryError as error:
            raise HTTPException(status_code=503, detail="Control status is unavailable.") from error
        states: dict[str, int] = {}
        for runtime_counts in counts.values():
            for state, count in runtime_counts.items():
                states[state] = states.get(state, 0) + count
        attention = {"waiting_input", "waiting_approval", "review_ready", "blocked", "failed"}
        return {
            "project_id": project.id,
            "sensitivity": project.sensitivity.value,
            "basis": "recorded_job_states",
            "total": sum(states.values()),
            "needs_attention": sum(count for state, count in states.items() if state in attention),
            "states": states,
            "runtimes": [
                {"runtime": runtime.value, "total": sum(counts.get(runtime.value, {}).values())}
                for runtime in JobRuntime
            ],
            "capabilities": {
                "native_execution": (
                    request.app.state.team_repository.system.native_execution_enabled
                ),
                "remote_actions": False,
            },
            "quota": {"status": "unknown", "remaining_percent": None},
        }

    @api.get("/api/jobs/{job_id}")
    async def read_job(request: Request, job_id: str) -> dict[str, object]:
        try:
            job = request.app.state.job_repository.get(job_id)
        except (JobNotFoundError, JobValidationError) as error:
            raise HTTPException(status_code=404, detail="Job does not exist.") from error
        except JobRepositoryError as error:
            raise HTTPException(status_code=503, detail="Task detail is unavailable.") from error
        if job.project_id not in {project.id for project in request.app.state.projects}:
            raise HTTPException(status_code=404, detail="Job does not exist.")
        return _workspace_job(job)

    @api.post("/api/jobs", status_code=201)
    async def create_job(
        request: Request,
        payload: Annotated[object, Body()],
        idempotency_key: Annotated[str | None, Header()] = None,
    ) -> dict[str, object]:
        scope = _supplied_scope(request)
        if scope is not None and (
            not isinstance(payload, Mapping) or payload.get("project_id") != scope
        ):
            raise HTTPException(404, "Project does not exist in this scope.")
        service: JobSubmissionService = request.app.state.job_submission_service
        try:
            job = await service.submit(payload, idempotency_key)
        except JobSubmissionValidationError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        except JobSubmissionNotFoundError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except JobSubmissionConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except JobSubmissionUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return {
            "created_at": job.created_at,
            "id": job.id,
            "model": job.model,
            "project_id": job.project_id,
            "request": _workspace_job(job)["request"],
            "runtime": job.runtime.value,
            "state": job.state.value,
        }

    @api.post("/api/projects/{project_id}/task-graphs", status_code=201)
    async def create_task_graph(
        request: Request,
        project_id: str,
        payload: Annotated[object, Body()],
        idempotency_key: Annotated[str | None, Header()] = None,
    ) -> dict:
        _project(request, project_id)
        try:
            return await request.app.state.job_submission_service.submit_graph(
                project_id, payload, idempotency_key
            )
        except JobSubmissionValidationError as error:
            raise HTTPException(422, str(error)) from None
        except JobSubmissionNotFoundError as error:
            raise HTTPException(404, str(error)) from None
        except JobSubmissionConflictError as error:
            raise HTTPException(409, str(error)) from None
        except JobSubmissionUnavailableError as error:
            raise HTTPException(503, str(error)) from None

    @api.get("/api/projects/{project_id}/task-graphs/{graph_id}")
    def read_task_graph(request: Request, project_id: str, graph_id: str) -> dict:
        _project(request, project_id)
        try:
            return request.app.state.job_submission_service.read_graph(project_id, graph_id)
        except JobSubmissionNotFoundError as error:
            raise HTTPException(404, str(error)) from None
        except JobRepositoryError:
            raise HTTPException(503, "Task graph is unavailable.") from None

    @api.post("/api/projects/{project_id}/intent")
    async def preview_intent(request: Request, project_id: str, payload: Annotated[object, Body()]):
        try:
            return await request.app.state.job_submission_service.preview(project_id, payload)
        except JobSubmissionValidationError as error:
            raise HTTPException(422, str(error)) from None
        except JobSubmissionNotFoundError as error:
            raise HTTPException(404, str(error)) from None
        except JobSubmissionConflictError as error:
            raise HTTPException(409, str(error)) from None
        except JobSubmissionUnavailableError as error:
            raise HTTPException(503, str(error)) from None

    @api.get("/api/projects/{project_id}/jobs/{job_id}/work-order")
    def read_work_order(request: Request, project_id: str, job_id: str) -> dict:
        _project(request, project_id)
        job = _project_job(request, project_id, job_id)
        order = job.request_snapshot.get("work_order")
        links = {
            field: job.request_snapshot[field]
            for field in ("graph_id", "parent_job_id", "supersedes_job_id")
            if field in job.request_snapshot
        }
        return {"project_id": project_id, "job_id": job_id, "work_order": order, **links}

    @api.get("/api/projects/{project_id}/planner")
    def read_planner(request: Request, project_id: str) -> dict:
        _project(request, project_id)
        try:
            return request.app.state.planner_view.read(project_id)
        except PlannerRepositoryError:
            raise HTTPException(503, "Planner is unavailable.") from None

    @api.post("/api/projects/{project_id}/planner/items", status_code=201)
    def add_planner_item(request: Request, project_id: str, payload: Annotated[object, Body()]):
        _project(request, project_id)
        try:
            return request.app.state.planner_view.add(project_id, payload)
        except PlannerValidationError as error:
            raise HTTPException(422, str(error)) from None
        except PlannerViewConflict as error:
            raise HTTPException(409, str(error)) from None
        except PlannerRepositoryError:
            raise HTTPException(503, "Planner is unavailable.") from None

    @api.get("/api/projects/{project_id}/files")
    async def project_files(
        request: Request, project_id: str, path: str = ".", job_id: str | None = None
    ):
        root = await _file_root(request, project_id, job_id)
        try:
            entries, truncated = await asyncio.to_thread(
                list_directory, root, relative_path(path, allow_root=True), limit=200
            )
        except ScopedFileError:
            raise HTTPException(404, "Directory is unavailable in this scope.") from None
        return {
            "project_id": project_id,
            "job_id": job_id,
            "entries": entries,
            "truncated": truncated,
        }

    @api.get("/api/projects/{project_id}/file")
    async def project_file(request: Request, project_id: str, path: str, job_id: str | None = None):
        root = await _file_root(request, project_id, job_id)
        try:
            data = await asyncio.to_thread(
                read_file, root, relative_path(path), maximum_bytes=262_144
            )
            content = data.decode("utf-8")
            if "\x00" in content or SecretScanner.text_findings(content):
                raise ScopedFileError("File content cannot be previewed.")
        except (ScopedFileError, UnicodeError):
            raise HTTPException(404, "File cannot be previewed in this scope.") from None
        return {"project_id": project_id, "job_id": job_id, "path": path, "text": content}

    def team_error(error: Exception) -> HTTPException:
        if isinstance(error, (JobNotFoundError, TeamNotFoundError)):
            return HTTPException(status_code=404, detail="Project team or job does not exist.")
        if isinstance(error, TeamConfigError):
            return HTTPException(status_code=422, detail="Team or execution request is invalid.")
        if isinstance(error, (TeamConflictError, NativeConflictError, WorkflowConflictError)):
            return HTTPException(status_code=409, detail=str(error))
        return HTTPException(status_code=503, detail="Team or native execution is unavailable.")

    @api.get("/api/projects/{project_id}/team")
    async def read_team(request: Request, project_id: str) -> dict[str, object]:
        try:
            return request.app.state.team_repository.get(project_id).to_dict()
        except TeamStoreError as error:
            raise team_error(error) from error

    @api.put("/api/projects/{project_id}/team")
    async def save_team(
        request: Request, project_id: str, payload: Annotated[object, Body()]
    ) -> dict[str, object]:
        try:
            return request.app.state.team_repository.put(project_id, payload).to_dict()
        except (TeamStoreError, TeamConfigError) as error:
            raise team_error(error) from error

    @api.get("/api/projects/{project_id}/agents")
    async def read_agents(request: Request, project_id: str) -> dict[str, object]:
        try:
            return request.app.state.task_workflow.agents(project_id)
        except DatabaseError as error:
            raise team_error(error) from error

    @api.get("/api/projects/{project_id}/settings")
    async def project_settings(request: Request, project_id: str) -> dict:
        try:
            return WorkspaceControl(request.app.state).settings(project_id)
        except (DatabaseError, TeamConfigError) as error:
            raise team_error(error) from error

    @api.get("/api/projects/{project_id}/runtime-health")
    async def runtime_health(request: Request, project_id: str) -> dict:
        _project(request, project_id)
        try:
            providers = request.app.state.native_execution_service.configured_health(project_id)
        except TeamNotFoundError:
            providers = []
        except DatabaseError as error:
            raise team_error(error) from None
        return {"project_id": project_id, "providers": providers}

    @api.post("/api/projects/{project_id}/runtime-health")
    async def probe_runtime_health(
        request: Request, project_id: str, payload: Annotated[object, Body()]
    ) -> dict:
        _project(request, project_id)
        if payload != {}:
            raise HTTPException(422, "Use the configured project providers.")
        try:
            providers = await request.app.state.native_execution_service.refresh_health(project_id)
        except TeamNotFoundError:
            providers = []
        except DatabaseError as error:
            raise team_error(error) from None
        return {"project_id": project_id, "providers": providers}

    @api.post("/api/projects/{project_id}/team/members")
    async def project_members(
        request: Request, project_id: str, payload: Annotated[object, Body()]
    ):
        try:
            return WorkspaceControl(request.app.state).save_members(project_id, payload)
        except (DatabaseError, TeamConfigError) as error:
            raise team_error(error) from error

    @api.get("/api/projects/{project_id}/activity")
    async def project_activity(request: Request, project_id: str) -> dict:
        try:
            return WorkspaceControl(request.app.state).activity(project_id)
        except DatabaseError as error:
            raise team_error(error) from error

    @api.get("/api/jobs/{job_id}/workflow")
    async def read_workflow(request: Request, job_id: str) -> dict[str, object]:
        try:
            return request.app.state.task_workflow.read(job_id)
        except DatabaseError as error:
            raise team_error(error) from error

    @api.post("/api/jobs/{job_id}/verification")
    async def verify_task(
        request: Request, job_id: str, payload: Annotated[object, Body()]
    ) -> dict[str, object]:
        try:
            return await request.app.state.task_workflow.verify(job_id, payload)
        except (
            DatabaseError,
            WorkflowConflictError,
            DiffServiceError,
            VerificationError,
            WorktreeConflictError,
            WorktreeUnavailableError,
            WorktreeNotFoundError,
        ) as error:
            raise team_error(error) from error

    @api.get("/api/jobs/{job_id}/execution")
    async def read_execution(request: Request, job_id: str) -> dict[str, object]:
        try:
            return request.app.state.native_execution_service.read(job_id)
        except (JobRepositoryError, NativeStoreError) as error:
            raise team_error(error) from error

    @api.post("/api/jobs/{job_id}/execution", status_code=202)
    async def start_execution(
        request: Request, job_id: str, payload: Annotated[object, Body()]
    ) -> dict[str, object]:
        try:
            return await request.app.state.native_execution_service.start(job_id, payload)
        except (JobRepositoryError, NativeStoreError, TeamStoreError, TeamConfigError) as error:
            raise team_error(error) from error
        except (WorktreeConflictError, WorktreeUnavailableError) as error:
            raise HTTPException(
                status_code=409, detail="Native worktree is unavailable."
            ) from error

    @api.post("/api/jobs/{job_id}/execution/cancel")
    async def cancel_execution(
        request: Request, job_id: str, payload: Annotated[object, Body()]
    ) -> dict[str, object]:
        try:
            return await request.app.state.native_execution_service.cancel(job_id, payload)
        except (JobRepositoryError, NativeStoreError, TeamConfigError) as error:
            raise team_error(error) from error

    @api.post("/api/jobs/{job_id}/plan")
    async def run_plan(request: Request, job_id: str) -> dict[str, object]:
        service: ReadOnlyPlanningService = request.app.state.planning_service
        try:
            return service.run(job_id).to_dict()
        except PlanningNotFoundError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except PlanningConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except PlanningUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.get("/api/jobs/{job_id}/plan")
    async def read_plan(request: Request, job_id: str) -> dict[str, object]:
        service: ReadOnlyPlanningService = request.app.state.planning_service
        try:
            return service.read(job_id).to_dict()
        except PlanningNotFoundError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except PlanningConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except PlanningUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.post("/api/jobs/{job_id}/worktree")
    async def create_worktree(request: Request, job_id: str) -> dict[str, object]:
        service: WorktreeManager = request.app.state.worktree_manager
        try:
            return (await service.create(job_id)).to_dict()
        except WorktreeNotFoundError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except WorktreeConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except WorktreeUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.post("/api/jobs/{job_id}/review-readiness")
    async def review_readiness(request: Request, job_id: str) -> dict[str, object]:
        service: PreReviewSecretGate = request.app.state.secret_gate
        try:
            digest = await request.app.state.task_workflow.require_verified(job_id)
            return (await service.evaluate(job_id, expected_digest=digest)).to_dict()
        except WorkflowConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except (
            DatabaseError,
            DiffServiceError,
            WorktreeConflictError,
            WorktreeNotFoundError,
            WorktreeUnavailableError,
        ) as error:
            raise team_error(error) from error
        except SecretGateNotFoundError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except SecretGateBlockedError as error:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": str(error),
                    "event_id": error.event_id,
                    "scan": error.scan.to_dict(),
                },
            ) from error
        except SecretGateConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except SecretGateUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.post("/api/jobs/{job_id}/review-bundle")
    async def create_review_bundle(
        request: Request, response: Response, job_id: str
    ) -> dict[str, object]:
        response.headers["Cache-Control"] = "no-store"
        service: ReviewBundleService = request.app.state.review_bundle_service
        try:
            return await service.create(job_id)
        except ReviewBundleMissingError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except ReviewBundleStateError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except ReviewBundleUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.get("/api/jobs/{job_id}/review-bundle")
    async def read_review_bundle(
        request: Request, response: Response, job_id: str
    ) -> dict[str, object]:
        response.headers["Cache-Control"] = "no-store"
        service: ReviewBundleService = request.app.state.review_bundle_service
        try:
            return service.read(job_id)
        except ReviewBundleMissingError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except ReviewBundleStateError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except ReviewBundleUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.get("/api/jobs/{job_id}/approval")
    async def read_approval(request: Request, job_id: str) -> dict[str, object]:
        service: ApprovalService = request.app.state.approval_service
        try:
            return service.read(job_id)
        except ApprovalMissingError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except ApprovalStateError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except ApprovalUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.post("/api/jobs/{job_id}/approval-request")
    async def request_approval(
        request: Request,
        response: Response,
        job_id: str,
        payload: Annotated[object, Body()],
    ) -> dict[str, object]:
        response.headers["Cache-Control"] = "no-store"
        service: ApprovalService = request.app.state.approval_service
        try:
            return await service.request(job_id, payload)
        except ApprovalInputError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        except ApprovalMissingError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except ApprovalStateError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except ApprovalUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.post("/api/approvals/{approval_id}")
    async def decide_approval(
        request: Request,
        response: Response,
        approval_id: str,
        payload: Annotated[object, Body()],
    ) -> dict[str, object]:
        response.headers["Cache-Control"] = "no-store"
        service: ApprovalService = request.app.state.approval_service
        try:
            return await service.decide(approval_id, payload)
        except ApprovalInputError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        except ApprovalMissingError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except ApprovalStateError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except ApprovalUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.post("/api/approvals/{approval_id}/promote")
    async def promote_approval(
        request: Request,
        response: Response,
        approval_id: str,
        payload: Annotated[object, Body()],
    ) -> dict[str, object]:
        response.headers["Cache-Control"] = "no-store"
        service: PromotionService = request.app.state.promotion_service
        try:
            return await service.promote(approval_id, payload)
        except PromotionInputError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        except PromotionMissingError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except (PromotionConflictError, PromotionReconciliationError) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except PromotionUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.get("/api/jobs/{job_id}/retention")
    async def read_retention(
        request: Request, response: Response, job_id: str
    ) -> dict[str, object]:
        response.headers["Cache-Control"] = "no-store"
        service: RetentionService = request.app.state.retention_service
        try:
            return service.read(job_id)
        except RetentionMissingError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except RetentionConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except RetentionUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @api.post("/api/jobs/{job_id}/cleanup")
    async def cleanup_worktree(
        request: Request, response: Response, job_id: str, payload: Annotated[object, Body()]
    ) -> dict[str, object]:
        response.headers["Cache-Control"] = "no-store"
        service: RetentionService = request.app.state.retention_service
        try:
            return await service.cleanup(job_id, payload)
        except RetentionInputError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        except RetentionMissingError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except RetentionConflictError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except RetentionUnavailableError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    api.include_router(reader_routes(_project, reader_catalog_fetch, resource_advisor))
    return api


def _workspace_job(job: JobRecord, *, summary: bool = False) -> dict[str, object]:
    safe_request = (
        REDACTED if SecretScanner.text_findings(job.request) else redact_text(job.request)
    )
    result: dict[str, object] = {
        "id": job.id,
        "project_id": job.project_id,
        "title": shorten(safe_request, width=100, placeholder="…"),
        "state": job.state.value,
        "runtime": job.runtime.value,
        "model": job.model,
        "worktree_ready": job.worktree_path is not None,
        **(
            {
                "needs_worktree": NativeExecutionService.needs_worktree(
                    job.request_snapshot.get("agent_binding")
                )
            }
            if "route" in job.request_snapshot
            else {}
        ),
        "created_at": job.created_at,
        "updated_at": job.updated_at,
    }
    if not summary:
        result["request"] = safe_request
    return result


def _project(request: Request, project_id: str):
    if project_id not in {project.id for project in request.app.state.projects}:
        raise HTTPException(404, "Project does not exist.")
    try:
        return request.app.state.project_repository.get(project_id)
    except ProjectNotFoundError:
        raise HTTPException(404, "Project does not exist.") from None
    except DatabaseError:
        raise HTTPException(503, "Project state is unavailable.") from None


def _project_job(request: Request, project_id: str | None, job_id: str) -> JobRecord:
    try:
        job = request.app.state.job_repository.get(job_id)
    except (JobNotFoundError, JobValidationError):
        raise HTTPException(404, "Task does not exist in this project.") from None
    except JobRepositoryError:
        raise HTTPException(503, "Task state is unavailable.") from None
    if project_id is not None and job.project_id != project_id:
        raise HTTPException(404, "Task does not exist in this project.")
    return job


def _supplied_scope(request: Request) -> str | None:
    supplied = [unquote(value) for value in request.headers.getlist("x-workbench-project")]
    if len(set(supplied)) > 1:
        raise HTTPException(400, "Request project scope is ambiguous.")
    return supplied[0] if supplied else None


def _check_project_scope(request: Request) -> None:
    scope = _supplied_scope(request)
    parts = request.url.path.split("/")
    supplied = [] if scope is None else [scope]
    if parts[2:3] in (["jobs"], ["control"]):
        supplied.extend(request.query_params.getlist("project_id"))
    if len(set(supplied)) > 1:
        raise HTTPException(400, "Request project scope is ambiguous.")
    project_id = supplied[0] if supplied else None
    if project_id is not None:
        _project(request, project_id)
    if len(parts) < 4:
        return
    if parts[2] == "projects" and project_id is not None and parts[3] != project_id:
        raise HTTPException(404, "Project does not exist.")
    if parts[2] not in {"jobs", "approvals"} or (
        project_id is None and not request.app.state.has_project_configuration
    ):
        return
    job_id = parts[3]
    if parts[2] == "approvals":
        try:
            job_id = request.app.state.approval_repository.get(parts[3]).job_id
        except DatabaseError:
            raise HTTPException(404, "Approval does not exist in this project.") from None
    job = _project_job(request, project_id, job_id)
    if project_id is None:
        _project(request, job.project_id)


async def _file_root(request: Request, project_id: str, job_id: str | None) -> Path:
    project = _project(request, project_id)
    try:
        require_operation(project.permission_mode, Operation.READ)
    except PolicyError:
        raise HTTPException(403, "Project policy prohibits file access.") from None
    if job_id is None:
        return Path(project.root)
    job = _project_job(request, project_id, job_id)
    if project_snapshot(project) != job.request_snapshot.get("project"):
        raise HTTPException(409, "Task project policy has changed.")
    try:
        return await request.app.state.worktree_manager.verify_bound(job)
    except (WorktreeConflictError, WorktreeUnavailableError):
        raise HTTPException(409, "Task worktree is unavailable.") from None


app = create_app()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run the local agent workbench.")
    commands = parser.add_subparsers(dest="command")
    backup = commands.add_parser("backup", help="Create a verified SQLite backup.")
    backup.add_argument("destination", type=Path, help="A new file outside source repositories.")
    document = commands.add_parser("document", help="Index an approved local text file or PDF.")
    document.add_argument("project_id")
    document.add_argument("path", help="Path relative to the configured project root.")
    arguments = parser.parse_args(argv)
    if arguments.command == "backup":
        try:
            runtime = resolve_runtime_home()
            BackupService(Database(runtime.state_db)).create(arguments.destination)
        except (BackupServiceError, OSError, ValueError):
            parser.exit(1, "Backup failed. Check storage, destination and database integrity.\n")
        print("Database backup created and verified.")
        return
    if arguments.command == "document":
        try:
            runtime = resolve_runtime_home()
            config = load_optional_config(runtime.config)
            if config is None:
                raise DocumentError("Document indexing requires a configured project.")
            projects = asyncio.run(load_configured_projects(runtime.config, config=config))
            project = next((item for item in projects if item.id == arguments.project_id), None)
            if project is None:
                raise DocumentError("Document indexing requires a configured project.")
            runtime.bootstrap()
            index = DocumentLibrary(
                runtime, project, config.document_roots.get(project.id, ())
            ).index(arguments.path)
        except DocumentError as error:
            parser.exit(1, f"{error}\n")
        except (ConfigurationError, OSError):
            parser.exit(1, "Document indexing failed. Check local project and runtime settings.\n")
        print(
            json.dumps(
                {
                    "status": "indexed" if index.chunks else "no_text",
                    "version": index.version,
                    "chunks": len(index.chunks),
                    "pages_without_text": index.pages_without_text,
                }
            )
        )
        return

    import uvicorn

    uvicorn.run(
        "local_agent_workbench.app:app",
        host="127.0.0.1",
        port=8765,
        reload=False,
        proxy_headers=False,
        access_log=False,
    )


if __name__ == "__main__":
    main()
