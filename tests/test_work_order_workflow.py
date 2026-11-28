from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta

import pytest
from test_codex_adapter import fake_codex as fake_codex
from test_native_execution import native_app, prepare, settled
from test_task_workflow import configure_check


@pytest.mark.anyio
@pytest.mark.parametrize("result", ["apply", "revoked", "expired", "preserved"])
async def test_typed_work_order_runs_through_frozen_approval(
    tmp_path, fake_codex, result, monkeypatch
):
    original = fake_codex.read_text()
    fake_codex.write_text(
        original.replace(
            "prompt = sys.stdin.read()",
            "prompt = sys.stdin.read()\n"
            "order = json.loads(prompt)\n"
            "assert order['assignment']['deliverable'] == 'One reviewed text change'\n"
            "assert order['assignment']['criteria'] == ['Verify the changed text']\n"
            "Path('example.txt').write_text('improved\\n')\n",
        )
    )
    intent = {
        "action": "execute",
        "deliverable": "One reviewed text change",
        "criteria": ["Verify the changed text"],
        "inputs": ["example.txt"],
        "preserve": ["example.txt" if result == "preserved" else "untouched.txt"],
    }
    async with native_app(tmp_path, fake_codex, change=configure_check) as (
        app,
        client,
        _,
        project,
    ):
        job_id, start = await prepare(client, "Update the fixture.", intent=intent)
        prefix = f"/api/jobs/{job_id}"
        assert (await client.post(prefix + "/execution", json=start)).status_code == 202
        assert (await settled(app, job_id)).outcome == "completed"
        workflow = (await client.get(prefix + "/workflow")).json()
        assert workflow["work_order"]["agent_id"] == "coder"
        assert workflow["work_order"]["request_revision"] == 1
        assert workflow["work_order"]["criteria"] == intent["criteria"]
        checked = await client.post(
            prefix + "/verification",
            json={
                "authorization_hash": workflow["verification"]["authorization_hash"],
            },
        )
        assert checked.status_code == 200 and checked.json()["verification"]["status"] == "passed"
        assert (await client.post(prefix + "/review-readiness")).status_code == 200
        frozen = await client.post(prefix + "/review-bundle")
        if result == "preserved":
            assert frozen.status_code == 409
            assert (project / "example.txt").read_text() == "initial\n"
            return
        assert frozen.status_code == 200, frozen.text
        binding = {"bundle_hash": frozen.json()["bundle_hash"]}
        request = await client.post(prefix + "/approval-request", json=binding)
        assert request.status_code == 200
        approval = "/api/approvals/" + request.json()["approval_id"]
        decision = await client.post(approval, json={**binding, "decision": "approved"})
        assert decision.status_code == 200
        assert (project / "example.txt").read_text() == "initial\n"
        if result == "revoked":
            team_route = "/api/projects/sample-project/team"
            current = (await client.get(team_route)).json()
            current["team"]["enabled"] = False
            assert (await client.put(team_route, json=current)).status_code == 200
        if result == "expired":
            from local_agent_workbench import promotion

            class Later(datetime):
                @classmethod
                def now(cls, tz=None):
                    return datetime.now(tz or UTC) + timedelta(minutes=20)

            monkeypatch.setattr(promotion, "datetime", Later)
        applied = await client.post(approval + "/promote", json=binding)
        if result == "apply":
            assert applied.status_code == 200 and applied.json()["job_state"] == "completed"
            assert (project / "example.txt").read_text() == "improved\n"
        else:
            assert applied.status_code == 409, applied.text
            assert (project / "example.txt").read_text() == "initial\n"
            assert not any(
                event.event_type == "job.promotion.started"
                for event in app.state.event_repository.list(job_id)
            )


@pytest.mark.anyio
async def test_canary_request_is_neither_echoed_nor_persisted(tmp_path, fake_codex, caplog):
    canary = "sk-" + "fixturecredential" * 3
    async with native_app(tmp_path, fake_codex) as (app, client, _, _):
        body = {
            "project_id": "sample-project",
            "request": "Inspect a clean fixture.",
            "intent": {"action": "execute", "deliverable": canary},
        }
        work_order = await client.post("/api/jobs", json=body)
        body["intent"] = {"action": "execute"}
        body["request"] = canary
        request = await client.post("/api/jobs", json=body)
        assert work_order.status_code in {409, 422} and request.status_code == 422
        assert canary not in request.text + work_order.text + caplog.text
        assert canary.encode() not in app.state.database.path.read_bytes()
        with sqlite3.connect(app.state.database.path) as c:
            assert c.execute("SELECT count(*) FROM jobs").fetchone()[0] == 0


@pytest.mark.anyio
async def test_worker_cannot_start_with_an_unfinished_prerequisite(tmp_path, fake_codex):
    async with native_app(tmp_path, fake_codex) as (app, client, home, _):
        prerequisite = await client.post(
            "/api/jobs", json={"project_id": "sample-project", "request": "Record a prerequisite."}
        )
        job_id, start = await prepare(
            client,
            intent={"action": "execute", "depends_on": [prerequisite.json()["id"]]},
        )
        refused = await client.post(f"/api/jobs/{job_id}/execution", json=start)
        assert refused.status_code == 409
        assert not (home / "calls.jsonl").exists()
        assert app.state.native_attempt_repository.get(job_id) is None
