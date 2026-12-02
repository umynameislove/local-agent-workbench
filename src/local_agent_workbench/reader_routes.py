"""Serve local resource and Reader preparation controls through the session boundary."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict, replace
from pathlib import Path
from threading import Lock
from typing import Annotated
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request

from .api_work import ApiWork, ApiWorkError, PreparedApiWork, SourceSelection, decode_json_object
from .db import DatabaseError
from .documents import DocumentError, DocumentLibrary
from .engine import ConfigurationError, load_optional_config
from .local_access import GATEWAY_HEADER
from .logging_setup import LOGGER_NAME
from .openrouter import OpenRouterError
from .project_policy import Operation, PolicyError, require_operation, require_runtime
from .resource_registry import RegistryProject, ResourceError, ResourceRegistry
from .team_config import Connection, Model, TeamConfigError

_LOGGER = logging.getLogger(LOGGER_NAME)
_MAX_REQUEST_BYTES = 128 * 1024


async def _request_object(request: Request) -> dict:
    raw = bytearray()
    async for block in request.stream():
        if len(raw) + len(block) > _MAX_REQUEST_BYTES:
            raise HTTPException(413, "Request exceeds the local Reader and resource limit.")
        raw.extend(block)
    try:
        return decode_json_object(bytes(raw), maximum=_MAX_REQUEST_BYTES)
    except (ValueError, RecursionError):
        raise HTTPException(422, "Request requires a JSON object with unique keys.") from None


RequestObject = Annotated[dict, Depends(_request_object)]


class ReaderPreviews:
    """Retain short lived local preparation receipts for response validation."""

    def __init__(self) -> None:
        self._items: dict[str, tuple[float, PreparedApiWork]] = {}
        self._lock = Lock()

    def put(self, prepared: PreparedApiWork) -> str:
        key = uuid4().hex
        with self._lock:
            now = time.monotonic()
            self._items = {key: item for key, item in self._items.items() if item[0] > now}
            if len(self._items) >= 128:
                raise ApiWorkError("There are too many active Reader previews. Try again later.")
            self._items[key] = (now + 900, prepared)
        return key

    def get(self, key: str, project_id: str, job_id: str) -> PreparedApiWork:
        with self._lock:
            receipt = self._items.get(key)
            if receipt is None or receipt[0] <= time.monotonic():
                raise ApiWorkError("Reader preparation is unavailable. Prepare the task again.")
            prepared = receipt[1]
            if (prepared.project_id, prepared.job_id) != (project_id, job_id):
                raise ApiWorkError("Reader preparation is unavailable in this task.")
            return prepared


def _settings(request: Request, project):
    runtime = request.app.state.runtime
    try:
        config = load_optional_config(runtime.config)
        current = (
            next((part for part in config.projects if part.id == project.id), None)
            if config
            else None
        )
        if current is None:
            raise ConfigurationError("Project access was removed.")
        root = (runtime.config.parent / Path(current.root).expanduser()).resolve(strict=True)
        if replace(current, root=str(root)) != project.to_config():
            raise ConfigurationError("Project settings changed. Reload Workbench.")
        require_operation(current.permission_mode, Operation.READ)
    except (ConfigurationError, PolicyError, OSError, RuntimeError):
        raise HTTPException(409, "Current local project authority is unavailable.") from None
    return config


def _catalog_binding(state, config, project, identity, *, for_preparation=False):
    record = state.team_repository.get(project.id)
    current = config.agent_system.binding(record.team, identity, require_available=for_preparation)
    source = current["connection"]
    profile = current["profile"]
    if (
        not record.team.enabled
        or source["kind"] != "openrouter"
        or not source["enabled"]
        or profile["role"] not in {"reader", "reviewer", "advice"}
    ):
        raise ApiWorkError("The selected project API role is unavailable.")
    require_runtime(
        project.sensitivity, project.cloud_allowed, source["kind"], destination=source["id"]
    )
    return current


def _document_library(request: Request, project, config) -> DocumentLibrary:
    return DocumentLibrary(
        request.app.state.runtime, project.to_config(), config.document_roots.get(project.id, ())
    )


def _work(request: Request, project, config) -> ApiWork:
    state = request.app.state
    return ApiWork(
        state.project_repository,
        state.job_repository,
        state.team_repository,
        _document_library(request, project, config),
        config.reader_providers.get(project.id, {}),
    )


def _source_payload(value: object, project_id: str) -> SourceSelection:
    if (
        not isinstance(value, dict)
        or set(value) != {"path", "version", "chunk"}
        or not isinstance(value["path"], str)
        or not isinstance(value["version"], str)
        or len(value["version"]) != 64
        or type(value["chunk"]) is not int
        or value["chunk"] < 1
    ):
        raise HTTPException(422, "Select a path, document version and chunk.")
    return SourceSelection(project_id, value["path"], value["version"], value["chunk"])


def _fetch(fetcher, binding):
    connection = Connection.from_dict(binding["connection"])
    model = Model.from_dict(binding["model"])
    try:
        observed = fetcher(connection, model)
    except OpenRouterError as error:
        raise HTTPException(503, {"code": error.issue.value}) from None
    if observed.connection_id != connection.id or observed.model_id != model.model:
        raise ApiWorkError("Catalog response does not match the configured model.")
    return observed


_READER_ERRORS = (ApiWorkError, TeamConfigError, PolicyError, DatabaseError)


def _current_assignment(request, project, config, job_id, agent_id):
    work = _work(request, project, config)
    _, _, frozen = work._scope(job_id, agent_id)
    current = _catalog_binding(request.app.state, config, project, agent_id, for_preparation=True)
    if any(frozen[key] != current[key] for key in ("connection", "model", "profile")):
        raise ApiWorkError("Reader assignment changed since submission.")
    return work, current


def reader_routes(get_project, fetcher, advisor) -> APIRouter:
    router = APIRouter(prefix="/api/projects/{project_id}")

    def local(request, project_id):
        if GATEWAY_HEADER in request.headers:
            raise HTTPException(404, "Project control is available locally.")
        project = get_project(request, project_id)
        return project, _settings(request, project)

    def registry(request, project_id):
        def current():
            _, config = local(request, project_id)
            return config.resource_registry.get(project_id, RegistryProject())

        return ResourceRegistry(current)

    @router.get("/resources")
    def catalog_resources(request: Request, project_id: str):
        return {"project_id": project_id, **registry(request, project_id).catalog()}

    @router.post("/resources/select")
    @router.post("/resources/load")
    def select_resource(request: Request, project_id: str, payload: RequestObject):
        try:
            load = request.url.path.endswith("/load")
            resource = registry(request, project_id).select(payload, load=load)
        except ResourceError as error:
            raise HTTPException(409, str(error)) from None
        _LOGGER.info(
            "Project resource access recorded.",
            extra={
                "event": f"resource.{resource['status']}",
                "context": {
                    "project_id": project_id,
                    **{key: resource[key] for key in ("source", "component", "version", "digest")},
                },
            },
        )
        return {"project_id": project_id, **resource}

    @router.post("/resources/suggest")
    def suggest_resources(request: Request, project_id: str, payload: RequestObject):
        if set(payload) != {"task"}:
            raise HTTPException(422, "Supply a task description for the advisor.")
        try:
            adapter = (
                None
                if advisor is None
                else lambda query: advisor({"project_id": project_id, **query})
            )
            return registry(request, project_id).suggest(payload["task"], adapter)
        except ResourceError as error:
            raise HTTPException(422, str(error)) from None

    @router.post("/documents/index")
    def index_document(request: Request, project_id: str, payload: RequestObject):
        project, config = local(request, project_id)
        if set(payload) != {"path"}:
            raise HTTPException(422, "Supply the approved document path.")
        try:
            index = _document_library(request, project, config).index(payload["path"])
        except DocumentError as error:
            raise HTTPException(409, str(error)) from None
        return {
            "project_id": project_id,
            "path": index.path,
            "version": index.version,
            "status": "indexed" if index.chunks else "no_text",
            "chunks": [
                {"number": chunk.number, "page": chunk.page, "line": chunk.line}
                for chunk in index.chunks
            ],
            "pages_without_text": index.pages_without_text,
        }

    @router.post("/documents/read")
    def read_document(request: Request, project_id: str, payload: RequestObject):
        source = _source_payload(payload, project_id)
        project, config = local(request, project_id)
        try:
            index = _document_library(request, project, config).index(source.path)
            if index.version != source.version or source.chunk > len(index.chunks):
                raise DocumentError("Document version or chunk has changed.")
        except DocumentError as error:
            raise HTTPException(409, str(error)) from None
        return {"source": asdict(source), **asdict(index.chunks[source.chunk - 1])}

    @router.get("/reader/catalog/{agent_id}")
    def model_metadata(request: Request, project_id: str, agent_id: str):
        project, config = local(request, project_id)
        try:
            binding = _catalog_binding(request.app.state, config, project, agent_id)
            observed = _fetch(fetcher, binding)
        except _READER_ERRORS as error:
            raise HTTPException(409, "Project model metadata is unavailable.") from error
        metadata = asdict(observed)
        for key in ("prompt_usd_per_token", "completion_usd_per_token", "request_usd"):
            if metadata[key] is not None:
                metadata[key] = str(metadata[key])
        metadata["supported_parameters"] = sorted(observed.supported_parameters)
        return {
            "project_id": project_id,
            "agent_id": agent_id,
            "catalog": metadata,
            "runtime_status": "unverified",
        }

    @router.post("/jobs/{job_id}/reader/prepare")
    def prepare_reader(request: Request, project_id: str, job_id: str, payload: RequestObject):
        project, config = local(request, project_id)
        if (
            set(payload) != {"provider", "sources", "input_limit"}
            or not isinstance(payload["provider"], str)
            or not isinstance(payload["sources"], list)
            or len(payload["sources"]) > 16
            or type(payload["input_limit"]) is not int
            or not 1 <= payload["input_limit"] <= 65_536
        ):
            raise HTTPException(422, "Supply a provider, bounded sources and input limit.")
        sources = tuple(_source_payload(source, project_id) for source in payload["sources"])
        state = request.app.state
        try:
            job = state.job_repository.get(job_id)
            if job.project_id != project_id:
                raise HTTPException(404, "Task does not exist in this project.")
            agent_id = (
                (job.request_snapshot.get("agent_binding") or {}).get("profile", {}).get("id")
            )
            work, current = _current_assignment(request, project, config, job_id, agent_id)
            connection_id = current["connection"]["id"]
            if payload["provider"] not in work.allowed_providers.get(connection_id, ()):
                raise ApiWorkError("Reader provider is outside the current project grant.")
            observed = _fetch(fetcher, current)
            # Catalog lookup can block. Read the current grants again before collecting text.
            work, _ = _current_assignment(
                request, project, _settings(request, project), job_id, agent_id
            )
            prepared = work.prepare(
                job_id,
                observed,
                agent_id=agent_id,
                provider=payload["provider"],
                sources=sources,
                input_limit=payload["input_limit"],
            )
            receipt = state.reader_previews.put(prepared)
        except OpenRouterError as error:
            raise HTTPException(409, {"code": error.issue.value}) from None
        except ApiWorkError as error:
            raise HTTPException(409, str(error)) from None
        except _READER_ERRORS:
            raise HTTPException(409, "Reader assignment is unavailable.") from None
        return {
            "status": "prepared",
            "preparation_id": receipt,
            "task": prepared.task_label,
            "role": prepared.role,
            "provider": prepared.chat.provider,
            "payload_sha256": prepared.payload_hash,
            "sources": [
                {"label": label, **asdict(citation)}
                for label, citation in work.labels(prepared).items()
            ],
        }

    @router.post("/jobs/{job_id}/reader/validate")
    def validate_reader(request: Request, project_id: str, job_id: str, payload: RequestObject):
        project, config = local(request, project_id)
        if set(payload) != {"preparation_id", "result"} or not isinstance(
            payload["preparation_id"], str
        ):
            raise HTTPException(422, "Supply the preparation receipt and result.")
        try:
            state = request.app.state
            prepared = state.reader_previews.get(payload["preparation_id"], project_id, job_id)
            work, _ = _current_assignment(request, project, config, job_id, prepared.agent_id)
            raw = json.dumps(
                payload["result"], ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode()
            return {
                **asdict(work.validate_result(prepared, raw)),
                "validation": "source_references",
            }
        except (DatabaseError, TypeError, ValueError, RecursionError):
            raise HTTPException(
                409, "Result or current Reader authority failed validation."
            ) from None

    return router
