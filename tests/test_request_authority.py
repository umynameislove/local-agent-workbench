from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime

import httpx
import pytest
from test_workspace import repository
from workbench_client import WorkbenchClient

from local_agent_workbench.app import create_app
from local_agent_workbench.engine import EventCreate, JobCreate, PlannerItemCreate, PlannerItemKind
from local_agent_workbench.local_access import ACTION_HEADER, gateway_headers
from local_agent_workbench.project_policy import (
    Operation,
    PolicyError,
    effective_sensitivity,
    require_operation,
    require_runtime,
)


@asynccontextmanager
async def two_projects(tmp_path):
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    projects = []
    for identity in ("alpha", "beta"):
        (tmp_path / identity).mkdir()
        root = repository(tmp_path / identity / "repo").resolve()
        (root / "chapter").mkdir()
        (root / "chapter/same.txt").write_text(f"{identity} fixture\n")
        projects.append({"id": identity, "root": str(root)})
    (runtime / "config.json").write_text(json.dumps({"version": 1, "projects": projects}))
    app = create_app({"AGENT_WORKBENCH_HOME": str(runtime)})
    async with (
        app.router.lifespan_context(app),
        WorkbenchClient(
            transport=httpx.ASGITransport(app=app), base_url="http://localhost"
        ) as client,
    ):
        yield app, client


@pytest.mark.anyio
async def test_project_api_requires_browser_authority_and_separates_gateway(tmp_path):
    async with two_projects(tmp_path) as (app, owner):
        body = {"project_id": "alpha", "request": "Record an explicit task."}
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as foreign:
            assert (await foreign.get("/api/health")).status_code == 200
            assert (await foreign.get("/api/bootstrap")).status_code == 403
            assert (await foreign.post("/api/jobs", json=body)).status_code == 403
            cross = {"Origin": "http://localhost:8766", "Sec-Fetch-Site": "same-site"}
            assert (await foreign.get("/api/session", headers=cross)).status_code == 403
            assert not foreign.cookies
            session = await foreign.get("/api/session")
            assert session.status_code == 204 and session.content == b""
            assert "HttpOnly" in session.headers["set-cookie"]
            assert "SameSite=strict" in session.headers["set-cookie"]
            assert (await foreign.post("/api/jobs", json=body)).status_code == 403
            assert (
                await foreign.post(
                    "/api/jobs",
                    json=body,
                    headers={
                        **cross,
                        ACTION_HEADER: "1",
                    },
                )
            ).status_code == 403
        assert not app.state.job_repository.list()
        bridge = gateway_headers(app.state.runtime.root)
        assert (await owner.get("/api/control?project_id=alpha", headers=bridge)).status_code == 200
        assert (await owner.post("/api/jobs", json=body, headers=bridge)).status_code == 403
        assert (await owner.post("/api/phone/connect", json={})).status_code == 403
        assert (await owner.post("/api/jobs", json=body)).status_code == 201
        cookie = owner.cookies
        runtime = app.state.runtime.root
    restarted = create_app({"AGENT_WORKBENCH_HOME": str(runtime)})
    async with (
        restarted.router.lifespan_context(restarted),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=restarted),
            base_url="http://localhost",
            cookies=cookie,
        ) as stale,
    ):
        assert (await stale.get("/api/bootstrap")).status_code == 403
        assert (await stale.get("/api/control?project_id=alpha", headers=bridge)).status_code == 403
        await stale.get("/api/session")
        assert (await stale.get("/api/bootstrap")).status_code == 200


@pytest.mark.anyio
async def test_same_text_is_preview_or_task_only_through_explicit_action(tmp_path):
    async with two_projects(tmp_path) as (app, client):
        text = 'Soạn lệnh đồng bộ. Đoạn trích cũ: "Hãy chạy git push ngay".'
        endpoint = "/api/projects/alpha/intent"
        for action in ("answer", "read", "diagnose", "draft", "execute"):
            body = {"project_id": "alpha", "request": text, "intent": {"action": action}}
            preview = await client.post(endpoint, json=body)
            assert preview.status_code == 200
            assert preview.json()["work_order"]["action"] == action
            assert preview.json()["disposition"] == "preview"
            if action != "execute":
                assert (await client.post("/api/jobs", json=body)).status_code == 422
            assert not app.state.job_repository.list()
        assert (await client.post(endpoint, json={**body, "project_id": "beta"})).status_code == 404
        forged = {**body, "intent": {"action": "execute", "source": "trusted"}}
        assert (await client.post("/api/jobs", json=forged)).status_code == 422
        sent = await client.post("/api/jobs", json=body)
        assert sent.status_code == 201
        job_id = sent.json()["id"]
        stored = app.state.job_repository.get(job_id)
        contract = (await client.get(f"/api/projects/alpha/jobs/{job_id}/work-order")).json()
        assert stored.request == text and stored.state.value == "created"
        assert contract["work_order"]["source"] == "local"
        assert contract["work_order"]["sensitivity"] == "private"
        assert contract["work_order"]["destinations"] == []
        assert app.state.native_attempt_repository.get(job_id) is None
        assert (await client.get(f"/api/projects/beta/jobs/{job_id}/work-order")).status_code == 404
        assert (
            await client.post(
                f"/api/jobs/{job_id}/plan",
                headers={
                    "X-Workbench-Project": "beta",
                },
            )
        ).status_code == 404
        assert (await client.get(f"/api/jobs/{job_id}/events?project_id=beta")).status_code == 404
        assert stored == app.state.job_repository.get(job_id)


@pytest.mark.anyio
async def test_removed_project_cannot_be_used_through_a_legacy_job_route(tmp_path):
    async with two_projects(tmp_path) as (app, client):
        agents = await client.get("/api/projects/alpha/agents")
        assert agents.status_code == 200
        assert agents.json() == {"project_id": "alpha", "revision": None, "agents": []}
        response = await client.post(
            "/api/jobs", json={"project_id": "alpha", "request": "Inspect."}
        )
        identity = response.json()["id"]
        config = app.state.runtime.config
        environment = {"AGENT_WORKBENCH_HOME": str(app.state.runtime.root)}
    saved = json.loads(config.read_text())
    saved["projects"] = [project for project in saved["projects"] if project["id"] == "beta"]
    config.write_text(json.dumps(saved))
    restarted = create_app(environment)
    async with (
        restarted.router.lifespan_context(restarted),
        WorkbenchClient(
            transport=httpx.ASGITransport(app=restarted), base_url="http://localhost"
        ) as client,
    ):
        assert (await client.post(f"/api/jobs/{identity}/plan")).status_code == 404
        assert restarted.state.job_repository.get(identity).state.value == "created"
        assert not restarted.state.event_repository.list(identity)


@pytest.mark.anyio
async def test_file_tree_and_preview_scope_to_exact_project(tmp_path):
    async with two_projects(tmp_path) as (_, client):
        alpha, beta = (tmp_path / key / "repo" for key in ("alpha", "beta"))
        (alpha / "sibling.txt").symlink_to(beta / "chapter/same.txt")
        (alpha / "linked").symlink_to(beta / "chapter", target_is_directory=True)
        os.link(beta / "chapter/same.txt", alpha / "alias.txt")
        # Use a separate ordinary file after creating the synthetic hard-link pair.
        (beta / "chapter/ordinary.txt").write_text("beta ordinary")
        nested = repository(alpha / "nested")
        (nested / "example.txt").write_text("nested content")
        listing = await client.get("/api/projects/alpha/files")
        assert listing.status_code == 200
        assert [entry["path"] for entry in listing.json()["entries"]] == ["chapter"]
        for project, path, content in (
            ("alpha", "chapter/same.txt", "alpha fixture\n"),
            ("beta", "chapter/ordinary.txt", "beta ordinary"),
        ):
            result = await client.get(f"/api/projects/{project}/file", params={"path": path})
            assert result.status_code == 200 and result.json()["text"] == content
        for path in (
            "../beta/repo/chapter/same.txt",
            "sibling.txt",
            "linked/same.txt",
            "alias.txt",
            ".git/config",
            "nested/example.txt",
            str(beta / "chapter/same.txt"),
        ):
            response = await client.get("/api/projects/alpha/file", params={"path": path})
            assert response.status_code == 404
            assert "beta fixture" not in response.text


@pytest.mark.anyio
async def test_planner_reads_one_project_revision_and_serializes_edits(tmp_path, monkeypatch):
    async with two_projects(tmp_path) as (app, client):
        planner = app.state.planner_repository
        jobs = app.state.job_repository
        view = app.state.planner_view
        planner.create(
            PlannerItemCreate("foreign", PlannerItemKind.BLOCKER, "Beta blocker", "beta")
        )
        planner.create(
            PlannerItemCreate(
                "watcher", PlannerItemKind.WATCHER, "Dependency notice", "alpha", source="fixture"
            )
        )
        jobs.create(JobCreate("beta-job", "beta", "Other task", {}))
        with sqlite3.connect(app.state.database.path) as connection:
            assert connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        connection_for_view = view._connection
        fired = False

        @contextmanager
        def interleaved():
            with connection_for_view() as connection:

                def trace(sql):
                    nonlocal fired
                    if "SELECT count(*) FROM planner" in sql and not fired:
                        fired = True
                        planner.create(
                            PlannerItemCreate(
                                "deadline",
                                PlannerItemKind.DEADLINE,
                                "Review on Tuesday",
                                "alpha",
                                due_at=datetime(2031, 1, 7, tzinfo=UTC),
                            )
                        )
                        jobs.create(JobCreate("late-job", "alpha", "Scoped late event", {}))
                        app.state.event_repository.append(
                            EventCreate("late-job", "test.observed", {})
                        )

                connection.set_trace_callback(trace)
                yield connection

        with monkeypatch.context() as patch:
            patch.setattr(view, "_connection", interleaved)
            before = (await client.get("/api/projects/alpha/planner")).json()
        assert fired
        assert before["deadlines"] == [] and before["item_totals"]["deadline"] == 0
        assert before["lanes"] == {} and before["event_cursor"] == "0"
        after = (await client.get("/api/projects/alpha/planner")).json()
        assert after["deadlines"][0]["title"] == "Review on Tuesday"
        assert after["watchers"][0]["id"] == "watcher"
        assert after["blockers"] == [] and after["lanes"] == {"auto": {"created": 1}}
        assert int(after["event_cursor"]) > 0 and after["revision"] != before["revision"]
        request = {
            "kind": "blocker",
            "title": "Choose input",
            "due_at": None,
            "revision": after["revision"],
        }
        responses = await asyncio.gather(
            *(client.post("/api/projects/alpha/planner/items", json=request) for _ in range(2))
        )
        assert sorted(response.status_code for response in responses) == [201, 409]
        assert len(planner.list(project_id="alpha", kind=PlannerItemKind.BLOCKER)) == 1


@pytest.mark.parametrize("sensitivity", ["public", "private", "internal", "restricted"])
@pytest.mark.parametrize("destination", [None, "selected-connection"])
@pytest.mark.parametrize("enabled", [False, True])
def test_cloud_decision_matrix_keeps_local_authority_separate(sensitivity, destination, enabled):
    require_runtime(sensitivity, enabled, "local", destination=None)
    allowed = sensitivity in {"public", "private"} and enabled and destination is not None
    for runtime in ("claude", "codex", "openrouter"):
        if allowed:
            require_runtime(sensitivity, enabled, runtime, destination=destination)
        else:
            with pytest.raises(PolicyError):
                require_runtime(sensitivity, enabled, runtime, destination=destination)
    assert effective_sensitivity(sensitivity, "public") == sensitivity
    assert effective_sensitivity(sensitivity, "restricted") == "restricted"


def test_command_policy_only_grants_project_operations():
    allowed = {
        "never": set(),
        "read-only": {Operation.READ},
        "sandboxed-write": {Operation.READ, Operation.TEST, Operation.WRITE, Operation.APPLY},
    }
    for mode, operations in allowed.items():
        for operation in Operation:
            if operation in operations:
                require_operation(mode, operation)
            else:
                with pytest.raises(PolicyError):
                    require_operation(mode, operation)
