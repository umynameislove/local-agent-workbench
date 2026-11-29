from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from local_agent_workbench.engine import JobRuntime, ProviderHealth, ProviderHealthState
from local_agent_workbench.runtime_routing import (
    RouteConflict,
    RouteRequest,
    RuntimeObservations,
    choose_route,
    stable_local_prefix,
)
from local_agent_workbench.team_config import AgentSystem
from local_agent_workbench.work_order import WorkOrderSpec


def candidates():
    return AgentSystem.from_dict(
        {
            "connections": [
                {"id": "cloud", "kind": "claude", "enabled": True, "account_slot": "fixture"},
                {"id": "on-device", "kind": "local", "enabled": True},
            ],
            "models": [
                {
                    "id": "cloud-model",
                    "connection_id": "cloud",
                    "verified": True,
                    "capabilities": ["streaming"],
                },
                {
                    "id": "local-model",
                    "connection_id": "on-device",
                    "model": "synthetic:fixture",
                    "verified": True,
                    "capabilities": ["streaming", "structured_output"],
                    "artifact_digest": "a" * 64,
                    "context_tokens": 1024,
                },
            ],
            "agents": [
                {"id": "lead", "role": "lead", "model_id": "cloud-model"},
                {"id": "local", "role": "local_assistant", "model_id": "local-model"},
            ],
            "teams": [
                {
                    "project_id": "a",
                    "mode": "auto",
                    "lead_id": "lead",
                    "agent_ids": ["lead", "local"],
                    "fallback_agent_ids": ["local"],
                },
            ],
        }
    )


def choose(system, observations, **changes):
    team = system.teams[0]
    project = SimpleNamespace(
        id="a", sensitivity="private", cloud_allowed=True, permission_mode="sandboxed-write"
    )
    options = {
        "selection": RouteRequest(mode="auto"),
        "intent": WorkOrderSpec.from_payload({"action": "execute"}),
        "agent_id": None,
        "desired": JobRuntime.AUTO,
        "model": None,
        "affinity": None,
        "observations": observations,
    }
    options.update(changes)
    teams = SimpleNamespace(
        get=lambda _: SimpleNamespace(team=team),
        snapshot=lambda _, agent: {
            "revision": 1,
            **system.binding(team, agent, require_available=True),
        },
    )
    return choose_route(teams, project, **options)


def test_capabilities_and_data_policy_take_precedence_over_health():
    system = candidates()
    observations = RuntimeObservations()
    observations.record(
        system.binding(system.teams[0], "lead"),
        ProviderHealth(ProviderHealthState.AVAILABLE, datetime.now(UTC)),
        {},
    )
    binding, route = choose(
        system,
        observations,
        intent=WorkOrderSpec.from_payload(
            {
                "action": "execute",
                "sensitivity": "restricted",
            }
        ),
    )
    assert binding["profile"]["id"] == "local"
    assert route["alternatives"] == [
        {"agent_id": "lead", "runtime": "claude", "reason": "project_policy"}
    ]
    binding, _ = choose(
        system,
        observations,
        selection=RouteRequest.from_payload(
            {
                "mode": "auto",
                "required": ["structured_output"],
            }
        ),
    )
    assert binding["profile"]["id"] == "local"
    with pytest.raises(RouteConflict, match="required capability missing"):
        choose(
            system,
            observations,
            selection=RouteRequest.from_payload({"mode": "auto", "required": ["tools"]}),
        )


def test_observed_failure_can_select_approved_alternative_and_expired_health_is_unknown():
    system = candidates()
    observations = RuntimeObservations()
    bind = system.binding(system.teams[0], "lead")
    observations.record(
        bind, ProviderHealth(ProviderHealthState.UNAVAILABLE, datetime.now(UTC)), {}
    )
    assert choose(system, observations)[0]["profile"]["id"] == "local"
    observations.record(
        bind,
        ProviderHealth(ProviderHealthState.UNAVAILABLE, datetime.now(UTC) - timedelta(minutes=2)),
        {},
    )
    assert observations.read(bind)["state"] == "unknown"
    assert observations.read(bind)["quota_remaining"] is None
    assert choose(system, observations)[0]["profile"]["id"] == "lead"


def test_stable_prefix_omits_volatile_job_fields_but_not_project():
    system = candidates()
    bound = system.binding(system.teams[0], "local")
    first = {
        "project": {"id": "a", "sensitivity": "private"},
        "policy_version": 1,
        "prompt_hash": "one",
    }
    second = {**first, "prompt_hash": "two", "repo_head": "other"}
    assert stable_local_prefix(first, bound) == stable_local_prefix(second, bound)
    second["project"] = {**second["project"], "id": "b"}
    assert stable_local_prefix(first, bound) != stable_local_prefix(second, bound)
