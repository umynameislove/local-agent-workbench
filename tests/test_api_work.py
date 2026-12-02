from __future__ import annotations

import hashlib
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
from test_openrouter import catalog as catalog
from test_workspace import repository
from workbench_client import WorkbenchClient

from local_agent_workbench import openrouter
from local_agent_workbench.api_work import ApiWork, ApiWorkError, DocumentSearch, SourceSelection
from local_agent_workbench.app import create_app
from local_agent_workbench.documents import DocumentLibrary
from local_agent_workbench.engine import RUNTIME_ENV, Sensitivity


@asynccontextmanager
async def _workbench(tmp_path, monkeypatch, *, fetch=None):
    monkeypatch.setattr(
        openrouter.http.client,
        "HTTPSConnection",
        lambda *args, **kwargs: pytest.fail("attempted to send"),
    )
    root = repository(tmp_path / "project").resolve()
    (root / "docs/selected").mkdir(parents=True)
    (root / "docs/selected/outline.txt").write_text("Selected evidence only", encoding="utf-8")
    (root / "docs/withheld.txt").write_text("Unselected evidence stays local", encoding="utf-8")
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    system = {
        "connections": [
            {
                "id": "api",
                "kind": "openrouter",
                "enabled": True,
                "credential_ref": "keychain:fixture-reference",
            }
        ],
        "models": [
            {
                "id": "reader-model",
                "connection_id": "api",
                "model": "vendor/reader",
                "verified": True,
            }
        ],
        "agents": [
            {
                "id": "reader",
                "role": "reader",
                "model_id": "reader-model",
                "document_paths": ["docs/selected"],
                "tools": ["document.search", "document.read"],
                "max_output_tokens": 300,
            },
            {
                "id": "reviewer",
                "role": "reviewer",
                "model_id": "reader-model",
                "document_paths": ["docs/selected"],
            },
            {"id": "advice", "role": "advice", "model_id": "reader-model"},
        ],
        "teams": [
            {
                "project_id": "our-project",
                "agent_ids": ["reader", "reviewer", "advice"],
                "paid_api_enabled": True,
            }
        ],
    }
    config = {
        "version": 2,
        "projects": [
            {"id": "our-project", "root": str(root), "cloud_allowed": True},
            {
                "id": "other-project",
                "root": str(repository(tmp_path / "other").resolve()),
                "cloud_allowed": True,
            },
        ],
        "agent_system": system,
        "document_roots": {"our-project": ["docs"]},
        "reader_providers": {"our-project": {"api": ["fixture-provider", "other-provider"]}},
    }
    system["teams"].append({**system["teams"][0], "project_id": "other-project"})
    (runtime / "config.json").write_text(json.dumps(config), encoding="utf-8")
    options = {} if fetch is None else {"reader_catalog_fetch": fetch}
    app = create_app({RUNTIME_ENV: str(runtime)}, **options)
    async with app.router.lifespan_context(app):
        state = app.state
        async with WorkbenchClient(
            transport=httpx.ASGITransport(app=app), base_url="http://localhost"
        ) as client:
            jobs = {}
            for role in ("reader", "reviewer", "advice"):
                job = await client.post(
                    "/api/jobs",
                    json={
                        "project_id": "our-project",
                        "request": "Summarize the outline.",
                        "agent_id": role,
                        "intent": {"action": "execute"},
                    },
                )
                assert job.is_success, job.text
                jobs[role] = job.json()["id"]
            project = state.project_repository.get("our-project").to_config()
            library = DocumentLibrary(state.runtime, project, ("docs",))
            work = ApiWork(
                state.project_repository,
                state.job_repository,
                state.team_repository,
                library,
                {
                    key: tuple(values)
                    for key, values in config["reader_providers"][project.id].items()
                },
            )
            index = library.index("docs/selected/outline.txt")
            source = SourceSelection(project.id, index.path, index.version, 1)
            yield work, jobs, source, client


def _prepare(work, job_id, model, *sources, **changes):
    options = {"agent_id": "reader", "provider": "fixture-provider", "input_limit": 8192}
    return work.prepare(job_id, model, sources=sources, **{**options, **changes})


def _result(prepared, **changes):
    return json.dumps(
        {
            "task": prepared.task_label,
            "status": "answered",
            "findings": [
                {"text": "Outline was provided.", "sources": list(ApiWork.labels(prepared))}
            ],
            "assumptions": [],
            "unknowns": [],
            **changes,
        }
    ).encode()


@pytest.mark.anyio
async def test_prepared_task_keeps_only_selected_text_and_resolves_the_exact_anchor(
    tmp_path, monkeypatch, catalog
):
    async with _workbench(tmp_path, monkeypatch) as (work, jobs, source, _):
        job_id = jobs["reader"]
        prepared = _prepare(work, job_id, catalog, source)
        body = prepared.chat.body
        message = json.loads(json.loads(body)["messages"][1]["content"])
        assert message == {
            "task_id": prepared.task_label,
            "task": "Summarize the outline.",
            "sources": [
                {"label": next(iter(work.labels(prepared))), "text": "Selected evidence only"}
            ],
        }
        for local_only in (
            job_id,
            str(tmp_path),
            "our-project",
            "outline.txt",
            "fixture-reference",
            "Unselected evidence",
            source.version,
        ):
            assert local_only.encode() not in body
        assert prepared.payload_hash == hashlib.sha256(body).hexdigest()
        result = work.validate_result(prepared, _result(prepared))
        assert result.job_id == job_id and result.status == "answered"
        (citation,) = result.findings[0].citations
        assert citation.source == source and citation.line == 1 and citation.page is None
        assert not result.findings[0].uses_task_context
        assert (
            work.validate_tool_request(
                prepared,
                "document.read",
                json.dumps(
                    {
                        "source": next(iter(work.labels(prepared))),
                    }
                ).encode(),
            )
            == citation
        )
        search = work.validate_tool_request(
            prepared, "document.search", b'{"query":"outline","limit":2}'
        )
        assert search == DocumentSearch("outline", 2)


@pytest.mark.anyio
async def test_revoked_stale_foreign_and_over_limit_sources_fail_closed(
    tmp_path, monkeypatch, catalog
):
    async with _workbench(tmp_path, monkeypatch) as (work, jobs, source, _):
        job_id = jobs["reader"]
        selected = _prepare(work, job_id, catalog, source)
        other = _prepare(work, job_id, catalog, source, provider="other-provider")
        with pytest.raises(ApiWorkError, match="invalid evidence"):
            work.validate_result(other, _result(selected))
        for foreign in (
            replace(source, project_id="other-project"),
            replace(source, path="docs/withheld.txt"),
            replace(source, version="stale"),
            replace(source, chunk=True),
        ):
            with pytest.raises(ApiWorkError, match="Source"):
                _prepare(work, job_id, catalog, foreign)
        with pytest.raises(ApiWorkError, match="distinct"):
            _prepare(work, job_id, catalog, source, source)
        with pytest.raises(ApiWorkError, match="outside this assignment"):
            _prepare(work, job_id, replace(catalog, connection_id="other"), source)
        source_path = Path(work.documents.project.root) / source.path
        source_path.write_text("new source version", encoding="utf-8")
        with pytest.raises(ApiWorkError, match="version"):
            work.validate_result(selected, _result(selected))
        updated = replace(source, version=work.documents.index(source.path).version)
        prepared = _prepare(work, job_id, catalog, updated)
        team = work.teams.get(work.documents.project.id)
        work.teams.put(
            team.team.project_id,
            {"revision": team.revision, "team": {**team.team.to_dict(), "agent_ids": ["advice"]}},
        )
        with pytest.raises(ApiWorkError, match="authorization"):
            work.validate_result(prepared, _result(prepared))


@pytest.mark.anyio
async def test_advice_reviewer_abstention_and_untrusted_output_contract(
    tmp_path, monkeypatch, catalog
):
    async with _workbench(tmp_path, monkeypatch) as (work, jobs, source, _):
        reader = _prepare(work, jobs["reader"], catalog, source)
        reviewer = _prepare(work, jobs["reviewer"], catalog, source, agent_id="reviewer")
        advice = _prepare(work, jobs["advice"], catalog, agent_id="advice")
        with pytest.raises(ApiWorkError, match="different agent"):
            _prepare(work, jobs["reader"], catalog, source, agent_id="reviewer")
        with pytest.raises(ApiWorkError, match="task description only"):
            _prepare(work, jobs["advice"], catalog, source, agent_id="advice")
        assert (
            work.validate_result(reviewer, _result(reviewer)).findings[0].citations[0].source
            == source
        )
        proposal = [{"text": "Clarify the request.", "sources": ["task"]}]
        assert (
            work.validate_result(advice, _result(advice, findings=proposal))
            .findings[0]
            .uses_task_context
        )
        abstention = _result(
            reader,
            status="insufficient_evidence",
            findings=[],
            unknowns=["Missing completion date"],
        )
        result = work.validate_result(reader, abstention)
        assert result.status == "insufficient_evidence" and result.unknowns == (
            "Missing completion date",
        )
        bad_results = [
            _result(reader, confidence=0.99),
            _result(reader, status="insufficient_evidence", findings=[]),
            _result(reader, findings=proposal),
            _result(
                reader, findings=[{"text": "Made-up evidence", "sources": ["source-2", "memory-1"]}]
            ),
            _result(reader, tool={"name": "git.push"}),
            _result(reader, task="another-task"),
            _result(reader).replace(b'"status":', b'"status":"answered","status":'),
        ]
        for raw in bad_results:
            with pytest.raises(ApiWorkError, match="invalid evidence"):
                work.validate_result(reader, raw)
        for name, arguments in (
            ("document.read", b'{"path":"docs/withheld.txt"}'),
            ("document.read", b'{"source":"source-99"}'),
            ("document.search", b'{"query":"test","limit":true}'),
            ("git.push", b"{}"),
        ):
            with pytest.raises(ApiWorkError, match="Tool"):
                work.validate_tool_request(reader, name, arguments)
        with pytest.raises(ApiWorkError, match="authority"):
            work.validate_tool_request(advice, "document.search", b'{"query":"test","limit":1}')


@pytest.mark.anyio
async def test_restricted_policies_and_secrets_fail_before_preparing_body(
    tmp_path, monkeypatch, catalog
):
    async with _workbench(tmp_path, monkeypatch) as (work, jobs, source, _):
        job_id = jobs["reader"]
        for policy in (Sensitivity.INTERNAL, Sensitivity.RESTRICTED):
            project = replace(work.documents.project, sensitivity=policy)
            restricted = DocumentLibrary(work.documents.runtime, project, ("docs",))
            blocked = ApiWork(
                work.projects, work.jobs, work.teams, restricted, work.allowed_providers
            )
            with pytest.raises(ApiWorkError, match="prohibits"):
                _prepare(blocked, job_id, catalog, source)
        path = Path(work.documents.project.root) / source.path
        path.write_text("-----BEGIN " + "PRIVATE KEY-----\nfixture\n", encoding="utf-8")
        updated = replace(source, version=work.documents.index(source.path).version)
        with pytest.raises(ApiWorkError, match="credential pattern"):
            _prepare(work, job_id, catalog, updated)


@pytest.mark.anyio
async def test_project_reader_routes_keep_previews_scoped_and_check_live_grants(
    tmp_path, monkeypatch, catalog
):
    calls = []

    def fetch(connection, model):
        calls.append((connection.id, model.model))
        return catalog

    async with _workbench(tmp_path, monkeypatch, fetch=fetch) as (work, jobs, source, client):
        prefix = "/api/projects/our-project"
        url = f"{prefix}/jobs/{jobs['reader']}/reader"
        scope = {"path": source.path, "version": source.version, "chunk": source.chunk}
        body = {"provider": "fixture-provider", "sources": [scope], "input_limit": 8192}
        other = await client.post(
            "/api/jobs",
            json={"project_id": "other-project", "request": "Read.", "agent_id": "reader"},
        )
        assert other.is_success
        other_url = f"/api/projects/other-project/jobs/{other.json()['id']}/reader"
        assert (await client.post(f"{other_url}/prepare", json=body)).status_code == 409
        foreign_url = url.replace("our-project", "other-project")
        assert (await client.post(f"{foreign_url}/prepare", json=body)).status_code == 404
        assert not calls
        observed = (await client.get(f"{prefix}/reader/catalog/reader")).json()
        assert observed["runtime_status"] == "unverified"
        assert observed["catalog"]["completion_usd_per_token"] == "0"
        assert observed["catalog"]["request_usd"] is None
        assert "fixture-reference" not in json.dumps(observed)
        index = (await client.post(f"{prefix}/documents/index", json={"path": source.path})).json()
        assert index["version"] == source.version and index["chunks"] == [
            {"number": 1, "line": 1, "page": None}
        ]
        chunk = (await client.post(f"{prefix}/documents/read", json=scope)).json()
        assert chunk["text"] == "Selected evidence only"
        preview = (await client.post(f"{url}/prepare", json=body)).json()
        result = {
            "task": preview["task"],
            "status": "answered",
            "findings": [
                {"text": "The outline exists.", "sources": [preview["sources"][0]["label"]]}
            ],
            "assumptions": [],
            "unknowns": [],
        }
        valid = {"preparation_id": preview["preparation_id"], "result": result}
        response = await client.post(f"{url}/validate", json=valid)
        assert response.is_success and response.json()["validation"] == "source_references"
        assert response.json()["findings"][0]["citations"][0]["source"]["version"] == source.version
        ambiguous = json.dumps(valid).replace(
            '"status":', '"status":"insufficient_evidence","status":'
        )
        response = await client.post(f"{url}/validate", content=ambiguous)
        assert response.status_code == 422
        response = await client.post(f"{url}/validate", content=b" " * 131_073)
        assert response.status_code == 413
        wrong_job = url.replace(jobs["reader"], jobs["reviewer"])
        assert (await client.post(f"{wrong_job}/validate", json=valid)).status_code == 409
        assert work.jobs.get(jobs["reader"]).state.value == "created"
        assert len(calls) == 2
        config_path = work.documents.runtime.config
        config = json.loads(config_path.read_text())
        config["reader_providers"] = {}
        config_path.write_text(json.dumps(config), encoding="utf-8")
        assert (await client.post(f"{url}/validate", json=valid)).status_code == 409
        assert (await client.post(f"{url}/prepare", json=body)).status_code == 409
        assert len(calls) == 2
        config["document_roots"] = {}
        config_path.write_text(json.dumps(config), encoding="utf-8")
        assert (await client.post(f"{prefix}/documents/read", json=scope)).status_code == 409


@pytest.mark.anyio
async def test_reader_obeys_removed_document_scope_when_catalog_returns(
    tmp_path, monkeypatch, catalog
):
    def fetch(connection, model):
        config_path = tmp_path / "runtime/config.json"
        config = json.loads(config_path.read_text())
        config["document_roots"] = {}
        config_path.write_text(json.dumps(config), encoding="utf-8")
        return catalog

    async with _workbench(tmp_path, monkeypatch, fetch=fetch) as (_, jobs, source, client):
        response = await client.post(
            f"/api/projects/our-project/jobs/{jobs['reader']}/reader/prepare",
            json={
                "provider": "fixture-provider",
                "input_limit": 8192,
                "sources": [
                    {"path": source.path, "version": source.version, "chunk": source.chunk}
                ],
            },
        )
        assert response.status_code == 409
        assert "Source is unavailable" in response.json()["detail"]
