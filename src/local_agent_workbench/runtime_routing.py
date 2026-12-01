from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from .engine import JobRuntime, ProviderCapability, ProviderHealth, ProviderHealthState
from .project_policy import (
    Operation,
    PolicyError,
    effective_sensitivity,
    require_operation,
    require_runtime,
)
from .team_config import TeamConfigError
from .team_store import encode
from .work_order import RequestAction, WorkOrderSpec

_POLICY_VERSION = 2
_ROLE_PREFERENCES = {
    "implement": ("implementer",),
    "review": ("reviewer", "lead", "advice"),
    "plan": ("lead", "reviewer", "advice"),
    "triage": ("local_assistant", "lead", "advice"),
    "answer": ("local_assistant", "advice", "lead"),
}
_HEALTH_TTL = timedelta(seconds=60)
_BLOCKED_HEALTH = {ProviderHealthState.UNAVAILABLE, ProviderHealthState.RATE_LIMITED}
_COMMON = {ProviderCapability.PLAN, ProviderCapability.STREAMING}
_FILES = {ProviderCapability.FILES, ProviderCapability.TOOLS}
_SUPPORTED = {
    "codex": _COMMON | _FILES,
    "claude": _COMMON | _FILES | {ProviderCapability.STRUCTURED_OUTPUT},
    "local": _COMMON | {ProviderCapability.STRUCTURED_OUTPUT},
}


class RouteConflict(TeamConfigError):
    """Report a known reason why a runtime cannot serve an assignment."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class RouteRequest:
    mode: str = "manual"
    task: str | None = None
    required: frozenset[ProviderCapability] = frozenset()
    affinity_job_id: str | None = None

    @classmethod
    def from_payload(cls, value: object) -> RouteRequest:
        if not isinstance(value, Mapping) or set(value) - {
            "mode",
            "task",
            "required",
            "affinity_job_id",
        }:
            raise ValueError("Routing fields are invalid.")
        mode, task = value.get("mode", "manual"), value.get("task")
        identity, required = value.get("affinity_job_id"), value.get("required", [])
        if (
            mode not in ("manual", "auto")
            or (task is not None and (not isinstance(task, str) or task not in _ROLE_PREFERENCES))
            or (
                identity is not None
                and (
                    not isinstance(identity, str)
                    or not 1 <= len(identity) <= 192
                    or identity != identity.strip()
                    or "\0" in identity
                )
            )
            or not isinstance(required, list)
            or len(required) > len(ProviderCapability)
            or any(not isinstance(item, str) for item in required)
        ):
            raise ValueError("Routing preferences are invalid.")
        capabilities = frozenset(ProviderCapability(item) for item in required)
        if len(capabilities) != len(required):
            raise ValueError("Routing capabilities must be distinct.")
        return cls(mode, task, capabilities, identity)


class RuntimeObservations:
    """Keep recent observations per exact model connection and account binding."""

    def __init__(self, cooldown: Callable[[dict], dict | None] | None = None) -> None:
        self._values: dict[str, tuple[ProviderHealth, dict]] = {}
        self._cooldown = cooldown

    @staticmethod
    def _key(binding: dict) -> str:
        return encode({"model": binding["model"], "connection": binding["connection"]})

    def record(self, binding: dict, health: ProviderHealth, detail: dict) -> None:
        self._values[self._key(binding)] = (health, detail)

    def read(self, binding: dict) -> dict:
        if self._cooldown is not None and (cooldown := self._cooldown(binding)) is not None:
            return cooldown
        value = self._values.get(self._key(binding))
        if value is None:
            return {
                "state": "unknown",
                "observed_at": None,
                "reset_at": None,
                "quota_remaining": None,
            }
        health, detail = value
        data = health.to_dict()
        now = datetime.now(UTC)
        if now - health.observed_at > _HEALTH_TTL or (
            health.reset_at is not None and health.reset_at <= now
        ):
            data["state"] = "unknown"
        return {**detail, **data, "quota_remaining": None}


def runtime_ready(binding: dict) -> None:
    profile, model, source = binding["profile"], binding["model"], binding["connection"]
    kind = source["kind"]
    tools = profile["tools"]
    if not model["verified"] or "streaming" not in model["capabilities"]:
        raise RouteConflict(
            "capability_unverified", "The model lacks a verified streaming capability."
        )
    if profile["document_paths"] or set(tools) - {"native_workspace"}:
        raise RouteConflict(
            "tool_scope_unavailable", "The selected runtime cannot enforce this tool scope."
        )
    if kind == "codex":
        if (
            not source["account_slot"]
            or profile["role"] != "implementer"
            or not profile["allowed_write_paths"]
            or tools != ["native_workspace"]
            or profile["max_steps"] is not None
            or profile["max_output_tokens"] is not None
            or not {"tools", "files"} <= set(model["capabilities"])
        ):
            raise RouteConflict(
                "unsupported_profile",
                "This agent policy is not supported by the native supervisor.",
            )
    elif kind == "claude":
        if (
            not source["account_slot"]
            or profile["max_output_tokens"] is not None
            or (tools and not {"tools", "files"} <= set(model["capabilities"]))
        ):
            raise RouteConflict(
                "unsupported_profile", "This Claude policy has no verified native implementation."
            )
    elif kind == "local":
        if (
            not model["model"]
            or not model.get("artifact_digest")
            or not model.get("context_tokens")
            or tools
            or profile["max_steps"] is not None
            or profile["allowed_write_paths"]
        ):
            raise RouteConflict(
                "local_profile_unverified",
                "Ollama needs a pinned model, context and inference only profile.",
            )
    else:
        raise RouteConflict("runtime_unavailable", "This runtime has no execution adapter.")


def required_capabilities(
    selection: RouteRequest,
    intent: WorkOrderSpec | None,
    binding: dict,
) -> frozenset[ProviderCapability]:
    profile = binding["profile"]
    required = set(selection.required) | {ProviderCapability.STREAMING}
    writing = (
        intent.write_paths
        if intent and intent.write_paths is not None
        else profile["allowed_write_paths"]
    )
    if writing or selection.task == "implement":
        if not writing:
            raise RouteConflict(
                "write_scope_missing", "Implementation requires an approved write scope."
            )
        required.update(_FILES)
    if intent and intent.inputs and intent.action is RequestAction.EXECUTE:
        required.add(ProviderCapability.FILES)
    reported = set(binding["model"]["capabilities"])
    supported = _SUPPORTED[binding["connection"]["kind"]].copy()
    if "native_workspace" not in profile["tools"]:
        supported.difference_update(_FILES)
    if not required <= supported or not {item.value for item in required} <= reported:
        raise RouteConflict(
            "required_capability_missing", "The runtime cannot satisfy the required capabilities."
        )
    return frozenset(required)


def choose_route(
    teams,
    project,
    *,
    selection: RouteRequest,
    intent: WorkOrderSpec | None,
    agent_id: str | None,
    desired: JobRuntime,
    model: str | None,
    affinity: dict | None,
    observations: RuntimeObservations,
) -> tuple[dict, dict]:
    record = teams.get(project.id)
    team = record.team
    if selection.mode == "auto":
        if team.mode != "auto" or agent_id is not None or team.lead_id is None:
            raise RouteConflict(
                "auto_not_approved", "Automatic routing requires a configured automatic team."
            )
        candidates = (team.lead_id, *team.fallback_agent_ids)
    else:
        if agent_id is None:
            raise RouteConflict("agent_required", "Select an approved agent for manual routing.")
        candidates = (agent_id,)
    sensitivity = effective_sensitivity(project.sensitivity, intent.sensitivity if intent else None)
    alternatives = []
    eligible = []
    for priority, candidate in enumerate(candidates):
        entry = {"agent_id": candidate}
        try:
            binding = teams.snapshot(project.id, candidate)
            profile, source, target = binding["profile"], binding["connection"], binding["model"]
            entry["runtime"] = source["kind"]
            if desired not in {JobRuntime.AUTO, source["kind"]} or (
                model is not None and model != target["model"]
            ):
                raise RouteConflict(
                    "explicit_selection",
                    "The profile does not match the selected runtime or model.",
                )
            writes = (
                intent.write_paths
                if intent and intent.write_paths is not None
                else profile["allowed_write_paths"]
            )
            require_operation(
                project.permission_mode, Operation.WRITE if writes else Operation.READ
            )
            if intent is None or intent.action is RequestAction.EXECUTE:
                require_runtime(
                    sensitivity, project.cloud_allowed, source["kind"], destination=source["id"]
                )
            runtime_ready(binding)
            required = required_capabilities(selection, intent, binding)
            health = observations.read(binding)
            entry["health"] = health["state"]
            if health["state"] in _BLOCKED_HEALTH and selection.mode == "auto":
                raise RouteConflict(
                    "health_unavailable", "The runtime has an active unavailability observation."
                )
            roles = _ROLE_PREFERENCES.get(selection.task, ())
            role_rank = len(roles) - roles.index(profile["role"]) if profile["role"] in roles else 0
            same_source = affinity is not None and all(
                binding[key] == affinity.get(key) for key in ("profile", "model", "connection")
            )
            health_rank = {"available": 2, "degraded": 1}.get(health["state"], 0)
            score = (role_rank, same_source, health_rank, -priority)
            eligible.append((score, binding, required, entry))
        except PolicyError:
            alternatives.append({**entry, "reason": "project_policy"})
        except RouteConflict as error:
            alternatives.append({**entry, "reason": error.code})
        except TeamConfigError:
            alternatives.append({**entry, "reason": "profile_unavailable"})
    if not eligible:
        detail = ", ".join(dict.fromkeys(row["reason"].replace("_", " ") for row in alternatives))
        raise RouteConflict("no_eligible_runtime", f"No eligible project runtime. {detail}.")
    score, binding, required, selected = max(eligible, key=lambda item: item[0])
    alternatives.extend(
        {**entry, "reason": "lower_preference"}
        for _, _, _, entry in eligible
        if entry is not selected
    )
    reason = (
        "explicit_agent"
        if selection.mode == "manual"
        else "task_role"
        if score[0]
        else "same_assignment"
        if score[1]
        else "observed_health"
        if score[2]
        else "team_preference"
    )
    return binding, {
        "policy_version": _POLICY_VERSION,
        "team_revision": binding["revision"],
        "mode": selection.mode,
        "task": selection.task,
        "required": sorted(item.value for item in required),
        "selected": selected,
        "reason": reason,
        "alternatives": alternatives,
    }


def stable_local_prefix(snapshot: dict, authorization: dict) -> str:
    project = snapshot["project"]
    order = snapshot.get("work_order") or {}
    return encode(
        {
            "rules": (
                "Use the supplied task data. "
                "Report uncertainty and distinguish tool proposals from results."
            ),
            "policy_version": (snapshot.get("route") or {}).get(
                "policy_version", snapshot["policy_version"]
            ),
            "project_id": project["id"],
            "sensitivity": order.get("sensitivity", project["sensitivity"]),
            "role": authorization["profile"]["role"],
            "permission": "inference_only",
        }
    )
