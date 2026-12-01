from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from threading import Barrier

import pytest
from test_phase2_execution import create_local, two_projects
from test_task_graph import client

from local_agent_workbench.app import create_app
from local_agent_workbench.engine import JobRuntime, JobState, RuntimeEvent, RuntimeEventKind
from local_agent_workbench.native_store import (
    NativeAttemptRepository,
    NativeConflictError,
    NativeStoreError,
)


@pytest.mark.anyio
async def test_reservation_race_recovery_and_exact_waiting_cancellation(tmp_path):
    home = two_projects(tmp_path)
    api = create_app({"AGENT_WORKBENCH_HOME": str(home)})
    async with api.router.lifespan_context(api), client(api) as session:
        store, teams = api.state.native_attempt_repository, api.state.team_repository
        store.clock = lambda: 1000
        peer = NativeAttemptRepository(api.state.database, clock=lambda: store.clock())
        job_ids = [
            (await create_local(session, project, "Fixture", agent_id="local"))[0]
            for project in ("sample-project", "other")
        ]
        for job_id in job_ids:
            store.enqueue(api.state.job_repository.get(job_id), teams, {})
        barrier = Barrier(2)

        def race(repository, owner):
            barrier.wait(timeout=3)
            return repository.reserve_next(teams, owner)

        results = await asyncio.gather(
            asyncio.to_thread(race, store, "first"), asyncio.to_thread(race, peer, "peer")
        )
        [(original, job)] = [value for value in results if value is not None]
        assert original.job_id == job_ids[0] and original.generation == 1
        assert store.get(job.id) is None
        assert store.queued(job.id)["queue_position"] is None

        store.clock = lambda: 1000 + store.lease_ms
        lease, same_job = peer.reserve_next(teams, "restarted")
        assert same_job.id == job.id and lease.generation == 2
        assert lease.attempt_id != original.attempt_id
        with pytest.raises(NativeConflictError):
            store.grant(original, job, teams)
        path = f"/api/jobs/{job.id}/execution/cancel"
        assert (
            await session.post(path, json={"attempt_id": original.attempt_id})
        ).status_code == 409
        assert (await session.post(path, json={"attempt_id": lease.attempt_id})).status_code == 200
        with pytest.raises(NativeConflictError):
            peer.grant(lease, job, teams)
        assert store.get(job.id) is None
        independent, _ = peer.reserve_next(teams, "restarted")
        assert independent.job_id == job_ids[1]


@pytest.mark.anyio
async def test_dispatch_lease_renews_only_for_the_current_generation(tmp_path):
    home = two_projects(tmp_path)
    api = create_app({"AGENT_WORKBENCH_HOME": str(home)})
    async with api.router.lifespan_context(api), client(api) as session:
        store, teams = api.state.native_attempt_repository, api.state.team_repository
        now = 1000
        store.clock = lambda: now
        job_id, _ = await create_local(session, "sample-project", "Fixture", agent_id="local")
        store.enqueue(api.state.job_repository.get(job_id), teams, {})
        lease, job = store.reserve_next(teams, "owner")
        attempt = store.grant(lease, job, teams)
        store.bind(attempt, "local-fixture", teams)
        assert not store.get(job_id).public()["dispatch_acknowledged"]
        now += store.lease_ms - 1
        store.renew(attempt, teams)
        assert store.get(job_id).lease_until_ms == now + store.lease_ms
        now += store.lease_ms
        late = RuntimeEvent(
            job_id,
            1,
            JobRuntime.LOCAL,
            datetime.now(UTC),
            RuntimeEventKind.TEXT,
            {"text": "Late response"},
        )
        for operation in (
            lambda: store.renew(attempt, teams),
            lambda: store.append(attempt, late, teams),
            lambda: store.finish(attempt, "failed"),
        ):
            with pytest.raises(NativeConflictError):
                operation()
        store.recover()
        assert store.get(job_id).held and store.get(job_id).phase == "reconcile"
        assert store.reserve_next(teams, "restarted") is None
        kinds = [event.event_type for event in api.state.event_repository.list(job_id)]
        assert kinds.count("native.reconciliation.required") == 1
        assert kinds.count("native.dispatch.granted") == 1
        assert "runtime.text" not in kinds and "native.settled" not in kinds


@pytest.mark.anyio
async def test_completion_receipt_rolls_back_with_job_and_resources(tmp_path):
    home = two_projects(tmp_path)
    api = create_app({"AGENT_WORKBENCH_HOME": str(home)})
    async with api.router.lifespan_context(api), client(api) as session:
        store, teams = api.state.native_attempt_repository, api.state.team_repository
        job_id, _ = await create_local(session, "sample-project", "Fixture", agent_id="local")
        store.enqueue(api.state.job_repository.get(job_id), teams, {})
        lease, job = store.reserve_next(teams, "owner")
        attempt = store.grant(lease, job, teams)
        store.bind(attempt, "local-fixture", teams)
        completion = RuntimeEvent(
            job_id,
            1,
            JobRuntime.LOCAL,
            datetime.now(UTC),
            RuntimeEventKind.COMPLETION,
            {"status": "completed"},
        )
        with store._write_connection() as connection:
            connection.execute("""CREATE TRIGGER reject_settlement BEFORE UPDATE ON native_attempts
                WHEN NEW.phase='settled' BEGIN SELECT RAISE(ABORT,'Fixture failure'); END""")
        with pytest.raises(NativeStoreError):
            store.finish(attempt, "completed", completion=completion, teams=teams)
        assert api.state.job_repository.get(job_id).state is JobState.RUNNING
        assert store.get(job_id).held and not store.get(job_id).public()["dispatch_acknowledged"]
        assert not any(
            e.event_type == "runtime.completion" for e in api.state.event_repository.list(job_id)
        )
        with store._write_connection() as connection:
            connection.execute("DROP TRIGGER reject_settlement")
        store.finish(attempt, "completed", completion=completion, teams=teams)
        assert api.state.job_repository.get(job_id).state is JobState.COMPLETED
        with pytest.raises(NativeConflictError):
            store.finish(attempt, "completed", completion=completion, teams=teams)
        assert [e.event_type for e in api.state.event_repository.list(job_id)].count(
            "runtime.completion"
        ) == 1
        assert not store.get(job_id).held and store.get(job_id).public()["dispatch_acknowledged"]
