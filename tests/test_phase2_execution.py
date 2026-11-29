from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from test_job_submission import initialize_repository
from test_ollama_adapter import DIGEST, MODEL, LocalDaemon
from test_team_config import team_configuration
from workbench_client import WorkbenchClient

from local_agent_workbench.app import create_app
from local_agent_workbench.engine import JobState, ProviderHealth, ProviderHealthState


def two_projects(tmp_path):
    config = team_configuration()
    first = initialize_repository(tmp_path / "one")
    second = initialize_repository(tmp_path / "two")
    config["projects"][0]["root"] = str(first)
    config["projects"].append(
        {
            "id": "other",
            "root": str(second),
            "sensitivity": "restricted",
            "cloud_allowed": False,
            "permission_mode": "read-only",
        }
    )
    system = config["agent_system"]
    system["connections"] += [
        {"id": "ollama", "kind": "local", "enabled": True},
        {"id": "claude", "kind": "claude", "enabled": True, "account_slot": "fixture"},
    ]
    system["models"] += [
        {
            "id": "pinned",
            "connection_id": "ollama",
            "model": MODEL,
            "verified": True,
            "artifact_digest": DIGEST,
            "context_tokens": 1024,
            "capabilities": ["streaming"],
        },
        {
            "id": "planner",
            "connection_id": "claude",
            "verified": True,
            "capabilities": ["streaming"],
        },
    ]
    system["agents"] += [
        {"id": "local", "role": "local_assistant", "model_id": "pinned"},
        {"id": "lead", "role": "lead", "model_id": "planner"},
    ]
    system["teams"] = [
        {
            "project_id": "sample-project",
            "mode": "auto",
            "lead_id": "lead",
            "agent_ids": ["lead", "coder", "local"],
            "fallback_agent_ids": ["local", "coder"],
        },
        {"project_id": "other", "agent_ids": ["local"]},
    ]
    root = tmp_path / "runtime"
    root.mkdir()
    (root / "config.json").write_text(json.dumps(config))
    return root


async def create_local(client, project, request, **extra):
    result = await client.post(
        "/api/jobs",
        json={
            "project_id": project,
            "request": request,
            "intent": {"action": "execute", "sensitivity": "restricted"},
            **extra,
        },
    )
    assert result.status_code == 201, result.text
    job = result.json()
    assert job["runtime"] == "local"
    assert (await client.post(f"/api/jobs/{job['id']}/plan")).status_code == 200
    read = (await client.get(f"/api/jobs/{job['id']}/execution")).json()
    assert read["needs_worktree"] is False
    return job["id"], {"authorization_hash": read["authorization_hash"]}


async def wait_until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.02)


@pytest.mark.anyio
async def test_restricted_routes_and_two_projects_share_one_local_fifo(tmp_path):
    home = two_projects(tmp_path)
    daemon = LocalDaemon()
    daemon.release = asyncio.Event()
    admissions = []

    def adapter_for(attempt):
        assert attempt.runtime.value == "local"
        admissions.append(attempt.job_id)
        return daemon.adapter()

    api = create_app({"AGENT_WORKBENCH_HOME": str(home)}, native_adapter_factory=adapter_for)
    async with (
        api.router.lifespan_context(api),
        WorkbenchClient(
            transport=httpx.ASGITransport(app=api),
            base_url="http://localhost",
        ) as client,
    ):
        team = api.state.team_repository
        lead = team.snapshot("sample-project", "lead")
        from datetime import UTC, datetime

        api.state.native_execution_service.observations.record(
            lead,
            ProviderHealth(ProviderHealthState.AVAILABLE, datetime.now(UTC)),
            {},
        )
        first, start = await create_local(
            client, "sample-project", "alpha", routing={"mode": "auto"}
        )
        second, wait = await create_local(client, "other", "beta cancelled", agent_id="local")
        third, later = await create_local(client, "other", "beta kept", agent_id="local")
        route = (await client.get(f"/api/jobs/{first}/workflow")).json()["route"]
        assert route["selected"]["runtime"] == "local"
        assert {alternative["reason"] for alternative in route["alternatives"]} == {
            "project_policy"
        }
        assert (await client.get("/api/projects/sample-project/runtime-health")).json()[
            "providers"
        ][0]["quota_remaining"] is None
        assert admissions == []

        assert (await client.post(f"/api/jobs/{first}/execution", json=start)).status_code == 202
        await wait_until(lambda: len(daemon.calls) == 1)
        assert (await client.post(f"/api/jobs/{second}/execution", json=wait)).status_code == 202
        queued = (await client.post(f"/api/jobs/{third}/execution", json=later)).json()
        assert queued["attempt"]["queue_position"] == 2
        assert admissions == [first]

        activity = (await client.get("/api/projects/other/activity")).json()
        assert {row["job_id"] for row in activity["attempts"]} == {second, third}
        queued_second = (await client.get(f"/api/jobs/{second}/execution")).json()["attempt"]
        assert queued_second["queue_position"] == 1
        cancellation = {"attempt_id": queued_second["attempt_id"]}
        for _ in range(2):
            assert (
                await client.post(f"/api/jobs/{second}/execution/cancel", json=cancellation)
            ).status_code == 200
        assert api.state.job_repository.get(second).state is JobState.CANCELLED
        assert (await client.get(f"/api/jobs/{third}/execution")).json()["attempt"][
            "queue_position"
        ] == 1

        daemon.release.set()
        await wait_until(lambda: api.state.job_repository.get(third).state is JobState.COMPLETED)
        assert api.state.job_repository.get(first).state is JobState.COMPLETED
        assert admissions == [first, third]
        assert len(daemon.calls) == 2
        assert all(data["model"].endswith(":local") for data in daemon.calls)
        health = (await client.get("/api/projects/other/runtime-health")).json()["providers"][0]
        assert health["last_usage"]["output_tokens"] == 2
        assert "prefix_sha256" not in health and "prompt_eval_duration" not in health
        assert (
            daemon.calls[0]["messages"][0]["content"] != daemon.calls[1]["messages"][0]["content"]
        )


@pytest.mark.anyio
async def test_remove_and_restore_does_not_revive_a_frozen_route(tmp_path):
    home = two_projects(tmp_path)
    launched = []
    api = create_app(
        {"AGENT_WORKBENCH_HOME": str(home)},
        native_adapter_factory=lambda attempt: launched.append(attempt),
    )
    async with (
        api.router.lifespan_context(api),
        WorkbenchClient(
            transport=httpx.ASGITransport(app=api),
            base_url="http://localhost",
        ) as client,
    ):
        job, start = await create_local(client, "other", "bound request", agent_id="local")
        url = "/api/projects/other/team"
        for enabled in (False, True):
            data = (await client.get(url)).json()
            data["team"]["enabled"] = enabled
            assert (await client.put(url, json=data)).status_code == 200
        response = await client.post(f"/api/jobs/{job}/execution", json=start)
        assert response.status_code == 409 and launched == []
