from __future__ import annotations

import hashlib
from collections import defaultdict
from datetime import datetime
from textwrap import shorten
from uuid import uuid4

from .db import PlannerRepositoryError, PlannerValidationError, _Repository
from .engine import PlannerItemCreate, PlannerItemKind
from .logging_setup import redact_text
from .secret_gate import SecretScanner
from .team_store import encode


class PlannerViewConflict(PlannerRepositoryError):
    """The snapshot changed before a Planner action."""


class PlannerView(_Repository):
    error_type = PlannerRepositoryError
    storage_name = "Planner view"

    def read(self, project_id: str) -> dict:
        with self._connection() as connection:
            connection.execute("BEGIN")
            return self._read(connection, project_id)

    def add(self, project_id: str, payload: object) -> dict:
        if not isinstance(payload, dict) or set(payload) != {"revision", "kind", "title", "due_at"}:
            raise PlannerValidationError("Provide a Planner revision, kind, title and due time.")
        try:
            kind = PlannerItemKind(payload["kind"])
            title = payload["title"]
            due = payload["due_at"]
            if (
                kind is PlannerItemKind.WATCHER
                or not isinstance(title, str)
                or title != title.strip()
                or not 1 <= len(title) <= 200
                or not title.isprintable()
                or SecretScanner.text_findings(title)
            ):
                raise ValueError
            due = datetime.fromisoformat(due) if due is not None else None
        except (ValueError, TypeError):
            raise PlannerValidationError("Planner item fields are invalid.") from None

        item = PlannerItemCreate(f"item-{uuid4().hex}", kind, title, project_id, due_at=due)
        from .db import PlannerRepository

        due_us = PlannerRepository._validate_item(item)
        with self._write_connection() as connection:
            if payload["revision"] != self._read(connection, project_id)["revision"]:
                raise PlannerViewConflict("Planner changed. Reload before adding an item.")
            connection.execute(
                "INSERT INTO planner (id, kind, project_id, title, due_at) VALUES (?, ?, ?, ?, ?)",
                (item.id, item.kind.value, project_id, item.title, due_us),
            )
            return self._read(connection, project_id)

    @staticmethod
    def _read(connection, project_id: str) -> dict:
        from .db import PlannerRepository

        items = {kind.value: [] for kind in PlannerItemKind}
        totals = {}
        for kind in items:
            rows = connection.execute(
                """SELECT id, title, due_at, promoted_job_id
                FROM planner WHERE project_id = ? AND kind = ?
                ORDER BY due_at IS NULL, due_at, created_at, id LIMIT 100""",
                (project_id, kind),
            )
            items[kind] = [
                {
                    "id": row["id"],
                    "title": _safe_title(row["title"]),
                    "due_at": (
                        PlannerRepository._epoch_us_to_datetime(row["due_at"]).isoformat()
                        if row["due_at"] is not None
                        else None
                    ),
                    "job_id": row["promoted_job_id"],
                }
                for row in rows
            ]
            totals[kind] = connection.execute(
                "SELECT count(*) FROM planner WHERE project_id = ? AND kind = ?", (project_id, kind)
            ).fetchone()[0]
        lanes = defaultdict(dict)
        for row in connection.execute(
            "SELECT runtime, state, count(*) FROM jobs "
            "WHERE project_id = ? GROUP BY runtime, state",
            (project_id,),
        ):
            lanes[row["runtime"]][row["state"]] = row[2]
        attention = connection.execute(
            """SELECT id, state, runtime, updated_at FROM jobs WHERE project_id = ?
            AND state IN ('waiting_input', 'waiting_approval', 'review_ready', 'blocked', 'failed')
            ORDER BY updated_at DESC, id LIMIT 100""",
            (project_id,),
        )
        cursor = connection.execute(
            "SELECT coalesce(max(e.id), 0) FROM jobs j JOIN events e ON j.id = e.job_id "
            "WHERE j.project_id = ?",
            (project_id,),
        ).fetchone()[0]
        view = {
            "project_id": project_id,
            "basis": "recorded_state",
            "event_cursor": str(cursor),
            "deadlines": items["deadline"],
            "blockers": items["blocker"],
            "watchers": items["watcher"],
            "item_totals": totals,
            "lanes": dict(lanes),
            "needs_attention": [dict(row) for row in attention],
            "watcher_health": "unknown",
        }
        return {**view, "revision": hashlib.sha256(encode(view).encode()).hexdigest()}


def _safe_title(raw: str) -> str:
    return (
        "[REDACTED]" if SecretScanner.text_findings(raw) else shorten(redact_text(raw), width=200)
    )
