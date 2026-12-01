from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from test_ollama_adapter import LocalDaemon
from test_phase2_execution import two_projects, wait_until
from workbench_client import WorkbenchClient

from local_agent_workbench.app import create_app
from local_agent_workbench.engine import JobState
from local_agent_workbench.job_submission import JobSubmissionService

PROJECT = "sample-project"
GRAPHS = f"/api/projects/{PROJECT}/task-graphs"


def task(key, dependencies=(), parent=None):
    return {
        "key": key,
        "task": {
            "request": f"Handle fixture {key}.",
            "agent_id": "local",
            "intent": {"action": "execute", "depends_on": list(dependencies)},
        },
        **({"parent": parent} if parent else {}),
    }


def client(api):
    return WorkbenchClient(transport=httpx.ASGITransport(app=api), base_url="http://localhost")


async def authorize_start(session, job_id):
    assert (await session.post(f"/api/jobs/{job_id}/plan")).status_code == 200
    scope = (await session.get(f"/api/jobs/{job_id}/execution")).json()
    response = await session.post(
        f"/api/jobs/{job_id}/execution", json={"authorization_hash": scope["authorization_hash"]}
    )
    assert response.status_code == 202, response.text
    return response.json()["attempt"]


@pytest.mark.anyio
async def test_graph_creation_is_atomic_scoped_and_replayable(tmp_path):
    home = two_projects(tmp_path)
    settings = {"AGENT_WORKBENCH_HOME": str(home)}
    first, second = create_app(settings), create_app(settings)
    batch = {"tasks": [task("review", ["lead"], "lead"), task("lead")]}
    key = {"Idempotency-Key": "graph-replay"}
    async with (
        first.router.lifespan_context(first),
        second.router.lifespan_context(second),
        client(first) as a,
        client(second) as b,
    ):
        responses = await asyncio.gather(
            a.post(GRAPHS, json=batch, headers=key), b.post(GRAPHS, json=batch, headers=key)
        )
        assert [r.status_code for r in responses] == [201, 201]
        result = responses[0].json()
        assert responses[1].json() == result
        assert len(first.state.job_repository.list()) == 2
        tasks = result["tasks"]
        path = f"/api/projects/{PROJECT}/jobs/{tasks['review']}/work-order"
        order = (await a.get(path)).json()
        assert order["parent_job_id"] == tasks["lead"]
        assert order["work_order"]["depends_on"] == [tasks["lead"]]
        assert order["graph_id"] == result["id"]
        assert order["work_order"]["request_revision"] == 1
        mismatch = await b.post(GRAPHS, json={"tasks": [task("other")]}, headers=key)
        assert mismatch.status_code == 409
        cycle = {"tasks": [task("a", ["b"]), task("b", ["a"])]}
        assert (
            await a.post(GRAPHS, json=cycle, headers={"Idempotency-Key": "cycle"})
        ).status_code == 422
        foreign = await a.post("/api/jobs", json={"project_id": "other", "request": "Fixture."})
        bad = {"tasks": [task("good"), task("bad", [foreign.json()["id"]])]}
        assert (
            await a.post(GRAPHS, json=bad, headers={"Idempotency-Key": "bad"})
        ).status_code == 409
        assert len(first.state.job_repository.list()) == 3
        assert (await a.get(f"/api/projects/other/task-graphs/{result['id']}")).status_code == 404

    reopened = create_app(settings)
    async with reopened.router.lifespan_context(reopened), client(reopened) as a:
        assert (await a.get(f"{GRAPHS}/{result['id']}")).json() == result
        assert (await a.post(GRAPHS, json=batch, headers=key)).json() == result


@pytest.mark.anyio
async def test_graph_policy_denial_precedes_repository_reads(tmp_path, monkeypatch):
    home = two_projects(tmp_path)
    file = home / "config.json"
    config = json.loads(file.read_text())
    config["projects"][1]["permission_mode"] = "never"
    config["agent_system"]["teams"].pop()
    file.write_text(json.dumps(config))

    async def unexpected_read(_root):
        pytest.fail("Denied graph read repository metadata.")

    api = create_app({"AGENT_WORKBENCH_HOME": str(home)})
    async with api.router.lifespan_context(api), client(api) as session:
        monkeypatch.setattr(JobSubmissionService, "_read_repo_head", staticmethod(unexpected_read))
        response = await session.post(
            "/api/projects/other/task-graphs",
            json={"tasks": [task("denied")]},
            headers={"Idempotency-Key": "denied"},
        )
        assert response.status_code == 409
        assert not api.state.job_repository.list()


@pytest.mark.anyio
async def test_task_revision_changes_only_the_selected_pending_order(tmp_path):
    home = two_projects(tmp_path)
    api = create_app({"AGENT_WORKBENCH_HOME": str(home)})
    async with api.router.lifespan_context(api), client(api) as session:
        body = {"project_id": PROJECT, **task("original")["task"]}
        key = {"Idempotency-Key": "original"}
        original = await session.post("/api/jobs", json=body, headers=key)
        job_id = original.json()["id"]
        assert (await session.post("/api/jobs", json=body, headers=key)).json()["id"] == job_id
        changed = {**body, "request": "Updated fixture.", "supersedes_job_id": job_id}
        revised = await session.post(
            "/api/jobs", json=changed, headers={"Idempotency-Key": "revision"}
        )
        assert revised.status_code == 201, revised.text
        assert (await session.post("/api/jobs", json=changed)).status_code == 409
        assert api.state.job_repository.get(job_id).state is JobState.CANCELLED
        newer = api.state.job_repository.get(revised.json()["id"]).request_snapshot
        assert newer["supersedes_job_id"] == job_id
        assert newer["work_order"]["request_revision"] == 2


@pytest.mark.anyio
async def test_queued_dependency_waits_without_reserving_and_cancel_is_exact(tmp_path):
    home = two_projects(tmp_path)
    file = home / "config.json"
    config = json.loads(file.read_text())
    config["agent_system"]["max_local_waiting"] = 1
    file.write_text(json.dumps(config))
    daemon = LocalDaemon()
    daemon.release = asyncio.Event()
    api = create_app(
        {"AGENT_WORKBENCH_HOME": str(home)}, native_adapter_factory=lambda _: daemon.adapter()
    )
    async with api.router.lifespan_context(api), client(api) as session:
        batch = {"tasks": [task("main"), task("join", ["main"]), task("skip", ["main"])]}
        response = await session.post(GRAPHS, json=batch, headers={"Idempotency-Key": "queue"})
        jobs = response.json()["tasks"]
        join = await authorize_start(session, jobs["join"])
        skip = await authorize_start(session, jobs["skip"])
        assert join["wait_reason"] == skip["wait_reason"] == "dependencies"
        assert join["queue_position"] is None and not daemon.calls
        endpoint = f"/api/jobs/{jobs['skip']}/execution/cancel"
        assert (
            await session.post(endpoint, json={"attempt_id": join["attempt_id"]})
        ).status_code == 409
        assert (
            await session.post(endpoint, json={"attempt_id": skip["attempt_id"]})
        ).status_code == 200
        main = await authorize_start(session, jobs["main"])
        assert main["outcome"] != "blocked"
        await wait_until(lambda: len(daemon.calls) == 1)
        assert "fixture main" in str(daemon.calls[0]["messages"])
        daemon.release.set()
        repository = api.state.job_repository
        await wait_until(lambda: repository.get(jobs["join"]).state is JobState.COMPLETED)
        assert repository.get(jobs["skip"]).state is JobState.CANCELLED
        assert len(daemon.calls) == 2 and "fixture join" in str(daemon.calls[-1]["messages"])
