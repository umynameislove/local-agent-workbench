from __future__ import annotations

import json

import httpx
import pytest
from test_workspace import repository
from workbench_client import WorkbenchClient

from local_agent_workbench.app import create_app
from local_agent_workbench.engine import RUNTIME_ENV
from local_agent_workbench.resource_registry import RegistryProject, ResourceRegistry


def _pin(item):
    return {key: item[key] for key in ("source", "component", "version", "digest")}


def _skill(root, body, settings=""):
    root.mkdir(parents=True, exist_ok=True)
    file = root / "SKILL.md"
    file.write_text(
        f"---\nname: checker\ndescription: Read the selected fixture.\n{settings}---\n{body}\n",
        encoding="utf-8",
    )
    return file


def _source(root, identity, format_="skill"):
    return {"root": str(root.resolve()), "id": identity, "format": format_, "version": "1.0.0"}


@pytest.mark.anyio
async def test_project_manual_pins_advisor_and_revocation(tmp_path):
    path = _skill(tmp_path / "active", "Active fixture body")
    _skill(tmp_path / "archive", "Archived fixture body", "disable-model-invocation: true\n")
    _skill(tmp_path / "explicit", "Explicit fixture body")
    policy = tmp_path / "explicit/agents/openai.yaml"
    policy.parent.mkdir()
    policy.write_text("policy:\n  allow_implicit_invocation: false\n", encoding="utf-8")
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    config_file = runtime / "config.json"
    sources = [
        _source(tmp_path / directory, directory) for directory in ("active", "archive", "explicit")
    ]
    access = {"sources": sources, "grants": [], "advisor_enabled": False}
    config = {
        "version": 2,
        "projects": [
            {"id": name, "root": str(repository(tmp_path / name).resolve())}
            for name in ("alpha", "beta")
        ],
        "resource_registry": {"alpha": access},
    }

    def save():
        config_file.write_text(json.dumps(config), encoding="utf-8")

    save()
    calls = []

    def mock_advisor(request):
        calls.append(request)
        assert request["project_id"] == "alpha" and request["version"] == 1
        assert len(request["candidates"]) == 1
        candidate = request["candidates"][0]
        assert "body" not in candidate and "root" not in candidate
        return [active, archive, explicit, {**active, "version": "other"}]

    app = create_app({RUNTIME_ENV: str(runtime)}, resource_advisor=mock_advisor)
    alpha = "/api/projects/alpha/resources"
    beta = "/api/projects/beta/resources"
    async with (
        app.router.lifespan_context(app),
        WorkbenchClient(
            transport=httpx.ASGITransport(app=app), base_url="http://localhost"
        ) as client,
    ):
        catalog = (await client.get(alpha)).json()
        assert len(catalog["sources"]) == 3
        items = catalog["resources"]
        assert {item["name"] for item in items} == {"checker"}
        assert all("root" not in item and "body" not in item for item in items)
        active, archive, explicit = (_pin(item) for item in items)
        assert len({item["digest"] for item in items}) == 3
        assert [item["explicit_only"] for item in items] == [False, True, True]
        assert (await client.post(f"{alpha}/load", json=active)).status_code == 409
        access["grants"] = [active, archive, explicit]
        save()
        quoted = {"task": "The recorded conversation mentions ‘checker’."}
        manual = await client.post(f"{alpha}/suggest", json=quoted)
        assert manual.json() == {"status": "manual", "suggestions": []} and not calls
        assert (await client.get(beta)).json()["resources"] == []
        assert (await client.post(f"{beta}/load", json=active)).status_code == 409
        assert (await client.post(f"{alpha}/load", json={"name": "checker"})).status_code == 409
        access["advisor_enabled"] = True
        save()
        suggested = await client.post(f"{alpha}/suggest", json=quoted)
        assert suggested.json()["status"] == "suggested"
        assert [_pin(item) for item in suggested.json()["suggestions"]] == [active]
        assert calls[0]["task"] == quoted["task"]
        selected = await client.post(f"{alpha}/select", json=archive)
        assert selected.json()["status"] == "selected" and "body" not in selected.json()
        loaded = await client.post(f"{alpha}/load", json=archive)
        assert loaded.json()["body"] == "Archived fixture body\n"
        path.write_text(path.read_text().replace("Active", "Edited"), encoding="utf-8")
        assert (await client.post(f"{alpha}/load", json=active)).status_code == 409
        access["grants"].remove(archive)
        save()
        assert (await client.post(f"{alpha}/load", json=archive)).status_code == 409


@pytest.mark.parametrize(
    "format_,manifest,default_mcp,hook_value",
    [
        ("claude", ".claude-plugin/plugin.json", ".mcp.json", {"hooks": "./extra.json"}),
        ("codex", ".codex-plugin/plugin.json", ".mcp.json", {"hooks": "./extra.json"}),
        (
            "agent",
            "plugin.json",
            "mcp.json",
            {"extensions": {"com.openai": {"hooks": "./extra.json"}}},
        ),
    ],
)
def test_plugin_component_grant_does_not_load_other_components(
    tmp_path, format_, manifest, default_mcp, hook_value
):
    root = tmp_path / "plugin"
    _skill(root / "skills/checker", "Fixture only")
    manifest_file = root / manifest
    manifest_file.parent.mkdir(parents=True, exist_ok=True)
    manifest_file.write_text(
        json.dumps({"name": "Fixture package", "version": "1.0.0", **hook_value}), encoding="utf-8"
    )
    (root / default_mcp).write_text(json.dumps({"mcpServers": {}}), encoding="utf-8")
    hook = root / "extra.json"
    hook.write_text(json.dumps({"hooks": {}}), encoding="utf-8")
    settings = {"sources": [_source(root, "fixture", format_)], "grants": []}
    registry = ResourceRegistry(lambda: RegistryProject.parse(settings))
    catalog = registry.catalog()
    assert catalog["sources"][0]["manifest_digest"]
    assert catalog["sources"][0]["name"] == "Fixture package"
    pins = {item["kind"]: _pin(item) for item in catalog["resources"]}
    assert set(pins) == {"skill", "mcp", "hook"}
    settings["grants"] = [pins["skill"]]
    assert registry.select(pins["skill"], load=True)["body"] == "Fixture only\n"
    with pytest.raises(ValueError, match="current project grant"):
        registry.select(pins["mcp"])
    settings["grants"] = list(pins.values())
    for kind in ("mcp", "hook"):
        assert registry.select(pins[kind])["status"] == "selected"
        with pytest.raises(ValueError, match="no registered loader"):
            registry.select(pins[kind], load=True)
    hook.write_text(json.dumps({"hooks": {}, "changed": True}), encoding="utf-8")
    with pytest.raises(ValueError, match="digest changed"):
        registry.select(pins["hook"])
    assert registry.select(pins["skill"], load=True)["status"] == "loaded"
    hook.write_text("malformed configuration", encoding="utf-8")
    assert registry.catalog()["sources"][0]["unavailable_components"] == ["hook"]
    assert registry.select(pins["skill"], load=True)["body"] == "Fixture only\n"


def test_duplicate_invocation_policy_cannot_override_explicit_selection(tmp_path):
    root = tmp_path / "skill"
    _skill(
        root, "Fixture only", "disable-model-invocation: true\ndisable-model-invocation: false\n"
    )
    registered = RegistryProject.parse({"sources": [_source(root, "ambiguous")]})
    registry = ResourceRegistry(lambda: registered)
    assert registry.catalog()["unavailable_sources"] == ["ambiguous"]
