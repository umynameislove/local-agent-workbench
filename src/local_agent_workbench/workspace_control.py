"""Safe project projections and deliberately limited team controls."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from textwrap import shorten

from .db import ProjectRepository
from .logging_setup import redact_text
from .native_execution import NativeExecutionService
from .native_store import READY_TICKET
from .team_config import TeamConfigError
from .team_store import TeamConflictError, TeamNotFoundError, TeamStoreError


class WorkspaceControl:
    def __init__(self, state) -> None:
        self.state = state
        self.teams = state.team_repository

    def _project(self, identity):
        if identity not in self.teams.project_ids:
            raise TeamNotFoundError("Project does not exist.")
        return ProjectRepository(self.teams.database).get(identity)

    def settings(self, project_id: str) -> dict:
        project = self._project(project_id)
        system = self.teams.system
        try:
            record = self.teams.get(project_id)
        except TeamNotFoundError:
            return {"project_id": project_id, "team": None, "profiles": []}
        profiles = []
        for profile in system.agents:
            candidate = replace(
                record.team,
                agent_ids=(profile.id,),
                lead_id=None,
                mode="manual",
                fallback_agent_ids=(),
            )
            eligible, reason = True, "Available in the configured library."
            try:
                system.validate_project(
                    candidate,
                    project.sensitivity.value,
                    project.cloud_allowed,
                    project.permission_mode.value,
                )
            except TeamConfigError:
                eligible, reason = False, "Project policy prohibits this profile."
            binding = system.binding(candidate, profile.id)
            executable = False
            if eligible:
                try:
                    NativeExecutionService._require_supported(
                        system.binding(candidate, profile.id, require_available=True)
                    )
                    executable = record.team.enabled and system.native_execution_enabled
                    reason = "Approved profile. See Runtime health for the latest observation."
                except (TeamConfigError, RuntimeError):
                    reason = "Execution is unavailable for this source, role or configuration."
            if not eligible and profile.id not in record.team.agent_ids:
                continue
            source, model = binding["connection"], binding["model"]
            profiles.append(
                {
                    "id": profile.id,
                    "role": profile.role,
                    "model_id": model["id"],
                    "model": model["model"],
                    "connection_id": source["id"],
                    "runtime": source["kind"],
                    "connection_enabled": source["enabled"],
                    "model_verified": model["verified"],
                    "eligible": eligible,
                    "executable": executable,
                    "reason": reason,
                }
            )
        known = {profile.id for profile in system.agents}
        for identity in record.team.agent_ids:
            if identity not in known:
                profiles.append(
                    {
                        "id": identity,
                        "role": "unavailable",
                        "model_id": "",
                        "model": None,
                        "connection_id": "",
                        "runtime": "unavailable",
                        "connection_enabled": False,
                        "model_verified": False,
                        "eligible": False,
                        "executable": False,
                        "reason": "Profile removed. Remove this member to replace it.",
                    }
                )
        return {"project_id": project_id, **record.to_dict(), "profiles": profiles}

    def save_members(self, project_id: str, payload: object) -> dict:
        self._project(project_id)
        if not isinstance(payload, Mapping) or set(payload) != {"revision", "agent_ids", "enabled"}:
            raise TeamConfigError("Team controls accept only revision, members and enablement.")
        record = self.teams.get(project_id)
        if type(payload["revision"]) is not int or payload["revision"] != record.revision:
            raise TeamConflictError("Project team changed. Reload before saving.")
        body = record.to_dict()
        body["revision"] = payload["revision"]
        body["team"].update(agent_ids=payload["agent_ids"], enabled=payload["enabled"])
        if isinstance(payload["agent_ids"], list) and record.team.fallback_agent_ids:
            body["team"]["fallback_agent_ids"] = [
                identity
                for identity in record.team.fallback_agent_ids
                if identity in payload["agent_ids"]
            ]
        self.teams.put(project_id, body)
        return self.settings(project_id)

    def activity(self, project_id: str) -> dict:
        self._project(project_id)
        attention_states = (
            "waiting_input",
            "waiting_approval",
            "review_ready",
            "blocked",
            "failed",
        )
        placeholders = ",".join("?" for _ in attention_states)
        with self.teams._connection() as connection:
            connection.execute("BEGIN")
            attention_total = connection.execute(
                f"SELECT COUNT(*) FROM jobs WHERE project_id=? AND state IN ({placeholders})",
                (project_id, *attention_states),
            ).fetchone()[0]
            attention = connection.execute(
                f"SELECT id, request, state, updated_at FROM jobs WHERE project_id=? "
                f"AND state IN ({placeholders}) ORDER BY updated_at DESC, id DESC LIMIT 50",
                (project_id, *attention_states),
            ).fetchall()
            total = connection.execute(
                """SELECT (SELECT count(*) FROM native_attempts a JOIN jobs j ON j.id=a.job_id
                    WHERE j.project_id=?) +
                    (SELECT count(*) FROM execution_queue q JOIN jobs j ON j.id=q.job_id
                    WHERE j.project_id=? AND q.status != 'claimed')""",
                (project_id, project_id),
            ).fetchone()[0]
            attempts = connection.execute(
                f"""WITH tickets AS (
                    SELECT q.*, CASE WHEN q.status='waiting' THEN {READY_TICKET} END AS ready
                    FROM execution_queue q WHERE q.status!='claimed'
                ), runs AS (
                    SELECT a.id, a.job_id, a.authorization, a.phase, a.cancel_requested,
                        a.outcome, a.created_at, j.request, a.held AS active,
                        NULL AS queue_position, NULL AS wait_reason, a.lease_until_ms,
                        a.generation, a.acknowledged_at_ms IS NOT NULL AS dispatch_acknowledged
                    FROM native_attempts a JOIN jobs j ON j.id=a.job_id WHERE j.project_id=?
                    UNION ALL
                    SELECT q.attempt_id, q.job_id,
                        json_extract(j.request_snapshot,'$.agent_binding'),
                        CASE WHEN q.status='waiting' THEN 'queued' ELSE 'settled' END,
                        q.status='cancelled',
                        CASE WHEN q.status='waiting' THEN NULL ELSE q.status END,
                        q.enqueued_at, j.request, q.status='waiting',
                        CASE WHEN q.ready AND q.owner IS NULL THEN (
                            SELECT count(*) FROM tickets ahead
                            WHERE ahead.ready AND ahead.owner IS NULL AND ahead.ticket <= q.ticket
                            AND (ahead.runtime='local')=(q.runtime='local'))
                        END,
                        CASE WHEN q.ready=0 THEN 'dependencies' END, q.lease_until_ms,
                        q.generation, 0
                    FROM tickets q JOIN jobs j ON j.id=q.job_id
                    WHERE j.project_id=?
                )
                SELECT *, COALESCE((SELECT MAX(e.created_at) FROM events e
                    WHERE e.job_id=runs.job_id),
                    created_at) AS last_event_at
                FROM runs ORDER BY active DESC, created_at DESC, id DESC LIMIT 50""",
                (project_id, project_id),
            ).fetchall()
        rows = []
        now = self.state.native_attempt_repository.clock()
        for row in attempts:
            try:
                binding = json.loads(row["authorization"])
                profile_id, role = binding["profile"]["id"], binding["profile"]["role"]
                runtime, model = binding["connection"]["kind"], binding["model"]["model"]
            except (ValueError, KeyError, TypeError) as error:
                raise TeamStoreError("Stored attempt identity is unreadable.") from error
            rows.append(
                {
                    "attempt_id": row["id"],
                    "job_id": row["job_id"],
                    "project_id": project_id,
                    "title": shorten(redact_text(row["request"]), width=100, placeholder="…"),
                    "profile_id": profile_id,
                    "role": role,
                    "runtime": runtime,
                    "model": model,
                    "requires_reconciliation": row["phase"] == "reconcile"
                    or (
                        row["phase"] in {"admitted", "running"}
                        and (row["lease_until_ms"] is None or row["lease_until_ms"] <= now)
                    ),
                    "phase": row["phase"],
                    "generation": row["generation"],
                    "dispatch_acknowledged": bool(row["dispatch_acknowledged"]),
                    "cancel_requested": bool(row["cancel_requested"]),
                    "outcome": row["outcome"],
                    "created_at": row["created_at"],
                    "last_event_at": row["last_event_at"],
                    **{
                        key: row[key]
                        for key in ("queue_position", "wait_reason")
                        if row[key] is not None
                    },
                }
            )
        return {
            "project_id": project_id,
            "observed_at": datetime.now(UTC).isoformat(),
            "basis": "recorded_native_attempts",
            "attempts": rows,
            "attempt_total": total,
            "attempts_truncated": total > len(rows),
            "attention_total": attention_total,
            "attention_truncated": attention_total > len(attention),
            "attention": [
                {
                    "job_id": row["id"],
                    "project_id": project_id,
                    "state": row["state"],
                    "title": shorten(redact_text(row["request"]), width=100, placeholder="…"),
                    "updated_at": row["updated_at"],
                }
                for row in attention
            ],
        }
