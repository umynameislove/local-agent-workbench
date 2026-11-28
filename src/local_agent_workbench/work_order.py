from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum

from .project_policy import PolicyError, effective_sensitivity, within_path
from .scoped_files import relative_path


class RequestAction(StrEnum):
    ANSWER = "answer"
    READ = "read"
    DIAGNOSE = "diagnose"
    DRAFT = "draft"
    EXECUTE = "execute"


@dataclass(frozen=True)
class WorkOrderSpec:
    """Editable terms. The service supplies provenance, target, and authority."""

    action: RequestAction
    sensitivity: str | None
    deliverable: str | None
    criteria: tuple[str, ...]
    inputs: tuple[str, ...]
    preserve: tuple[str, ...]
    depends_on: tuple[str, ...]
    stop_when: str | None
    write_paths: tuple[str, ...] | None

    @classmethod
    def from_payload(cls, value: object) -> WorkOrderSpec:
        if (
            not isinstance(value, Mapping)
            or value.keys() - cls.__dataclass_fields__.keys()
            or "action" not in value
        ):
            raise ValueError("Provide an action and supported work order fields.")
        return cls(
            RequestAction(value["action"]),
            _optional_text(value.get("sensitivity"), 16),
            _optional_text(value.get("deliverable"), 2000),
            _list(value.get("criteria", []), 1000),
            _paths(value.get("inputs", [])),
            _paths(value.get("preserve", [])),
            _list(value.get("depends_on", []), 192),
            _optional_text(value.get("stop_when"), 2000),
            _paths(value["write_paths"], allow_root=True) if "write_paths" in value else None,
        )

    def bind(self, project, source: str, base: str | None, binding: Mapping | None) -> dict:
        profile = binding["profile"] if binding else None
        permitted = tuple(profile["allowed_write_paths"]) if profile else ()
        writes = self.write_paths if self.write_paths is not None else permitted
        if self.action is not RequestAction.EXECUTE:
            writes = ()
        if any(not any(within_path(path, prefix) for prefix in permitted) for path in writes):
            raise PolicyError("Work order write paths exceed the assigned profile.")
        destinations = []
        if self.action is RequestAction.EXECUTE and binding:
            connection = binding["connection"]
            if connection["kind"] != "local":
                destinations.append({"kind": connection["kind"], "connection_id": connection["id"]})
        return {
            "version": 1,
            "request_revision": 1,
            "source": source,
            "project_id": project.id,
            "base_commit": base,
            "action": self.action.value,
            "sensitivity": effective_sensitivity(project.sensitivity, self.sensitivity),
            "agent_id": profile["id"] if profile else None,
            "role": profile["role"] if profile else None,
            "tools": list(profile["tools"])
            if profile and self.action is RequestAction.EXECUTE
            else [],
            "destinations": destinations,
            "deliverable": self.deliverable,
            "criteria": list(self.criteria),
            "inputs": list(self.inputs),
            "preserve": list(self.preserve),
            "depends_on": list(self.depends_on),
            "stop_when": self.stop_when,
            "write_paths": list(writes),
        }


def worker_request(request: str, order: Mapping | None) -> str:
    if order is None:
        return request
    assignment = {
        field: order[field]
        for field in (
            "role",
            "deliverable",
            "criteria",
            "inputs",
            "preserve",
            "stop_when",
            "write_paths",
        )
        if order[field]
    }
    return json.dumps({"assignment": assignment, "user_request": request}, ensure_ascii=False)


def require_change_scope(snapshot: Mapping, paths: tuple[str, ...]) -> None:
    order = snapshot.get("work_order")
    profile = snapshot.get("agent_binding", {}).get("profile")
    if order is None and profile is None:
        return
    writable = order["write_paths"] if order is not None else profile["allowed_write_paths"]
    preserve = order["preserve"] if order is not None else ()
    if any(
        not any(within_path(path, scope) for scope in writable)
        or any(within_path(path, scope) for scope in preserve)
        for path in paths
    ):
        raise PolicyError("Changes exceed the assigned write scope or touch a protected input.")


def _optional_text(value: object, maximum: int) -> str | None:
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or not value.strip()
        or value != value.strip()
        or "\x00" in value
        or len(value.encode("utf-8")) > maximum
    ):
        raise ValueError("Work order text is invalid.")
    return value


def _list(value: object, maximum: int) -> tuple[str, ...]:
    if (
        not isinstance(value, list)
        or len(value) > 24
        or any(not isinstance(item, str) for item in value)
    ):
        raise ValueError("Work order list is invalid.")
    items = tuple(_optional_text(item, maximum) for item in value)
    if len(set(items)) != len(items):
        raise ValueError("Work order entries must be distinct.")
    return items


def _paths(value: object, *, allow_root: bool = False) -> tuple[str, ...]:
    return tuple(
        relative_path(item, allow_root=allow_root).as_posix() for item in _list(value, 1024)
    )
