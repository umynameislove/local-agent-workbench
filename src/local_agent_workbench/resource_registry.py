"""Discover local resources and load the exact approved skill body as text."""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, field
from pathlib import Path, PurePosixPath

import yaml

from .scoped_files import directory_at, read_file, relative_path

_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,95}\Z")
_VERSION = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._+-]{0,95}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_FORMATS = {
    "codex": (".codex-plugin/plugin.json", ".mcp.json", "hooks/hooks.json"),
    "claude": (".claude-plugin/plugin.json", ".mcp.json", "hooks/hooks.json"),
    "agent": ("plugin.json", "mcp.json", "hooks/hooks.json"),
}
_RESOURCE_BYTES = 262_144
_MAX_COMPONENTS = 128
_READ_ERRORS = (OSError, ValueError, RuntimeError, yaml.YAMLError)


class ResourceError(ValueError):
    """Local resource configuration, identity or authority is invalid."""


def _identity(value: object) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ResourceError("Resource identity is invalid.")
    return value


def _version(value: object) -> str:
    if not isinstance(value, str) or not _VERSION.fullmatch(value):
        raise ResourceError("Resource version is invalid.")
    return value


@dataclass(frozen=True)
class ResourcePin:
    source: str
    component: str
    version: str
    digest: str

    @classmethod
    def parse(cls, value: object) -> ResourcePin:
        if not isinstance(value, dict) or set(value) != set(cls.__dataclass_fields__):
            raise ResourceError("Supply the exact source, component, version and digest.")
        component = value["component"]
        if not isinstance(component, str) or (
            component not in {"mcp", "hook"}
            and (not component.startswith("skill/") or not _ID.fullmatch(component[6:]))
        ):
            raise ResourceError("Resource component is invalid.")
        digest = value["digest"]
        if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
            raise ResourceError("Resource digest must be a SHA-256 value.")
        return cls(_identity(value["source"]), component, _version(value["version"]), digest)


@dataclass(frozen=True)
class ResourceSource:
    id: str
    root: str = field(repr=False)
    format: str
    version: str

    @classmethod
    def parse(cls, value: object) -> ResourceSource:
        if not isinstance(value, dict) or set(value) != set(cls.__dataclass_fields__):
            raise ResourceError("Resource sources require id, root, format and version.")
        root, format_ = value["root"], value["format"]
        if (
            not isinstance(root, str)
            or not 1 <= len(root) <= 4096
            or not root.isprintable()
            or not Path(root).is_absolute()
            or not isinstance(format_, str)
            or format_ not in {*_FORMATS, "skill"}
        ):
            raise ResourceError("Resource sources require an absolute local root and known format.")
        return cls(_identity(value["id"]), root, format_, _version(value["version"]))


@dataclass(frozen=True)
class RegistryProject:
    sources: tuple[ResourceSource, ...] = ()
    grants: frozenset[ResourcePin] = frozenset()
    advisor_enabled: bool = False

    @classmethod
    def parse(cls, value: object) -> RegistryProject:
        if not isinstance(value, Mapping) or set(value) - set(cls.__dataclass_fields__):
            raise ResourceError("Project resource settings are invalid.")
        sources, grants = value.get("sources", []), value.get("grants", [])
        enabled = value.get("advisor_enabled", False)
        if (
            not isinstance(sources, list)
            or not isinstance(grants, list)
            or len(sources) > 32
            or len(grants) > _MAX_COMPONENTS
            or type(enabled) is not bool
        ):
            raise ResourceError("Project resource settings exceed their limits.")
        declared = tuple(ResourceSource.parse(item) for item in sources)
        identities = {item.id: item.version for item in declared}
        pins = frozenset(ResourcePin.parse(item) for item in grants)
        if (
            len(identities) != len(declared)
            or len(pins) != len(grants)
            or any(identities.get(pin.source) != pin.version for pin in pins)
        ):
            raise ResourceError("Resource grants must bind a declared source and version.")
        return cls(declared, pins, enabled)


@dataclass(frozen=True)
class Resource:
    pin: ResourcePin
    kind: str
    name: str
    description: str
    explicit_only: bool = False
    body: str | None = field(default=None, repr=False)

    def metadata(self, *, granted: bool) -> dict:
        return {
            **asdict(self.pin),
            "kind": self.kind,
            "name": self.name,
            "description": self.description,
            "explicit_only": self.explicit_only,
            "granted": granted,
            "loadable": self.kind == "skill" and granted,
        }


def _read(root: Path, path: PurePosixPath) -> bytes:
    return read_file(root, path, maximum_bytes=_RESOURCE_BYTES)


def _optional(root: Path, path: PurePosixPath) -> bytes | None:
    # Inspect only the named component entry. The bounded read reopens it without aliases.
    try:
        (root / path).lstat()
    except FileNotFoundError:
        return None
    return _read(root, path)


def _json(raw: bytes) -> dict:
    def unique(items):
        value = dict(items)
        if len(value) != len(items):
            raise ResourceError("Resource JSON contains duplicate keys.")
        return value

    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    if not isinstance(value, dict):
        raise ResourceError("Resource manifest must be an object.")
    return value


class ResourceLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        value = super().construct_mapping(node, deep=deep)
        if len(value) != len(node.value):
            raise ResourceError("Resource YAML contains duplicate keys.")
        return value


def _yaml(raw: str) -> dict:
    if len(raw) > 16_384 or any(isinstance(token, yaml.AliasToken) for token in yaml.scan(raw)):
        raise ResourceError("Skill metadata must be bounded and self contained.")
    value = yaml.load(raw, Loader=ResourceLoader)
    if not isinstance(value, dict):
        raise ResourceError("Skill metadata must be a mapping.")
    return value


def _skill(source: ResourceSource, root: Path, path: PurePosixPath, manifest: bytes) -> Resource:
    raw = _read(root, path)
    lines = raw.decode("utf-8-sig").splitlines(keepends=True)
    closing = next((i for i, line in enumerate(lines[1:], 1) if line.strip() == "---"), 0)
    if not closing or lines[0].strip() != "---":
        raise ResourceError("Skill metadata requires YAML delimiters.")
    metadata = _yaml("".join(lines[1:closing]))
    name, description = _identity(metadata.get("name")), metadata.get("description")
    if not isinstance(description, str) or not 1 <= len(description.strip()) <= 1024:
        raise ResourceError("Skill description is missing or too long.")
    explicit = metadata.get("disable-model-invocation", False)
    if type(explicit) is not bool:
        raise ResourceError("Skill invocation policy must be a boolean.")
    policy_path = path.parent / "agents/openai.yaml"
    options = _optional(root, policy_path)
    if options is not None:
        policy = _yaml(options.decode("utf-8")).get("policy", {})
        if (
            not isinstance(policy, dict)
            or type(policy.get("allow_implicit_invocation", True)) is not bool
        ):
            raise ResourceError("Skill invocation policy must be a boolean.")
        explicit = explicit or not policy.get("allow_implicit_invocation", True)
    digest = hashlib.sha256(raw).hexdigest()
    if manifest or options is not None:
        digest = _component_digest(path.as_posix(), manifest, raw, options or b"")
    return Resource(
        ResourcePin(source.id, f"skill/{name}", source.version, digest),
        "skill",
        name,
        description.strip(),
        explicit,
        "".join(lines[closing + 1 :]),
    )


def _component_digest(path: str, *data: bytes) -> str:
    payload = [path, *(hashlib.sha256(item).hexdigest() for item in data)]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()


def _relative(value: object) -> PurePosixPath:
    if isinstance(value, str):
        value = value.removeprefix("./")
    return relative_path(value)


def _skill_paths(root: Path, declaration: object) -> tuple[PurePosixPath, ...]:
    paths = declaration if isinstance(declaration, list) else [declaration]
    if len(paths) > _MAX_COMPONENTS:
        raise ResourceError("Plugin declares too many skill paths.")
    found = set()
    for value in paths:
        path = _relative(value)
        if path.name == "SKILL.md":
            found.add(path)
        elif (root / path / "SKILL.md").is_file():
            found.add(path / "SKILL.md")
        elif (root / path).is_dir():
            with directory_at(root, path.parts) as descriptor, os.scandir(descriptor) as entries:
                for entry in entries:
                    if not entry.is_dir(follow_symlinks=False) or entry.name.startswith("."):
                        continue
                    child = path / relative_path(entry.name) / "SKILL.md"
                    if (root / child).is_file():
                        found.add(child)
                        if len(found) > _MAX_COMPONENTS:
                            raise ResourceError("Plugin has too many skill components.")
    return tuple(sorted(found))


def _configuration_parts(
    root: Path, declared: object, defaults: tuple[PurePosixPath, ...], *, mcp: bool
) -> tuple[bytes, ...]:
    parts = []
    for default in defaults:
        contents = _optional(root, default)
        if contents is not None:
            _json(contents)
            parts.extend((default.as_posix().encode(), contents))
    if declared is None:
        return tuple(parts)
    values = declared if isinstance(declared, list) else [declared]
    if len(values) > _MAX_COMPONENTS:
        raise ResourceError("Plugin declares too many component paths.")
    for value in values:
        if isinstance(value, dict):
            # Inline settings are already covered by the pinned manifest bytes.
            continue
        if mcp and isinstance(value, str) and value.startswith(("https://", "http://")):
            continue
        path = _relative(value)
        if mcp and path.suffix in {".mcpb", ".dxt"}:
            continue
        contents = _read(root, path)
        _json(contents)
        parts.extend((path.as_posix().encode(), contents))
    return tuple(parts)


def _plugin_skills(source: ResourceSource, root: Path, data: dict, manifest: bytes):
    declaration = "skills" if source.format == "agent" else data.get("skills", "skills")
    try:
        paths = _skill_paths(root, declaration)
    except _READ_ERRORS:
        return [], ["skills"]
    skills, unavailable = [], []
    for path in paths:
        try:
            skills.append(_skill(source, root, path, manifest))
        except _READ_ERRORS:
            unavailable.append(path.as_posix())
    counts = Counter(skill.pin.component for skill in skills)
    unavailable.extend(name for name, count in counts.items() if count > 1)
    return [skill for skill in skills if counts[skill.pin.component] == 1], unavailable


def _discover(source: ResourceSource) -> tuple[dict, tuple[Resource, ...]]:
    root = Path(source.root)
    if source.format == "skill":
        skill = _skill(source, root, PurePosixPath("SKILL.md"), b"")
        return {"name": skill.name, "manifest_digest": None}, (skill,)
    manifest_path, mcp_path, hook_path = map(PurePosixPath, _FORMATS[source.format])
    manifest = (
        _optional(root, manifest_path) if source.format == "claude" else _read(root, manifest_path)
    )
    data = _json(manifest) if manifest is not None else {}
    if data.get("version", source.version) != source.version:
        raise ResourceError("Plugin version differs from its registered source.")
    name = data.get("name") if manifest is not None else source.id
    if not isinstance(name, str) or not 1 <= len(name.strip()) <= 256 or not name.isprintable():
        raise ResourceError("Plugin label is missing or invalid.")
    components, unavailable = _plugin_skills(source, root, data, manifest or b"")
    mcp = data.get("mcpServers")
    hooks = data.get("hooks")
    if source.format == "agent":
        extensions = data.get("extensions", {})
        overlay = extensions.get("com.openai", {}) if isinstance(extensions, dict) else None
        mcp = None
        hooks = overlay.get("hooks") if isinstance(overlay, dict) else None
    for kind, declared, default in (
        ("mcp", mcp, mcp_path),
        ("hook", hooks, hook_path),
    ):
        # These components are reported as metadata. The registry has no execution adapter for them.
        defaults = (default,) if declared is None or source.format == "claude" else ()
        if kind == "hook" and declared is None and source.format != "claude":
            defaults += (PurePosixPath("hooks.json"),)
        try:
            parts = _configuration_parts(root, declared, defaults, mcp=kind == "mcp")
        except _READ_ERRORS:
            unavailable.append(kind)
            continue
        if declared is not None or parts:
            digest = _component_digest(kind, manifest or b"", *parts)
            components.append(
                Resource(ResourcePin(source.id, kind, source.version, digest), kind, name, "")
            )
    digest = hashlib.sha256(manifest).hexdigest() if manifest is not None else None
    metadata = {"name": name, "manifest_digest": digest, "unavailable_components": unavailable}
    return metadata, tuple(components)


class ResourceRegistry:
    def __init__(self, current: Callable[[], RegistryProject]) -> None:
        self._current = current

    def catalog(self) -> dict:
        settings = self._current()
        sources, resources, unavailable = [], [], []
        for source in settings.sources:
            try:
                metadata, components = _discover(source)
            except _READ_ERRORS:
                unavailable.append(source.id)
                continue
            sources.append(
                {
                    "source": source.id,
                    "version": source.version,
                    "format": source.format,
                    **metadata,
                }
            )
            resources.extend(
                item.metadata(granted=item.pin in settings.grants) for item in components
            )
        return {"sources": sources, "resources": resources, "unavailable_sources": unavailable}

    def select(self, value: object, *, load: bool = False) -> dict:
        pin = ResourcePin.parse(value)
        settings = self._current()
        source = next((s for s in settings.sources if s.id == pin.source), None)
        if source is None or pin not in settings.grants:
            raise ResourceError("Resource selection is outside the current project grant.")
        try:
            _, components = _discover(source)
            item = next((resource for resource in components if resource.pin == pin), None)
        except _READ_ERRORS:
            item = None
        if item is None or self._current() != settings:
            raise ResourceError(
                "Resource version or digest changed. Select it again after approval."
            )
        result = item.metadata(granted=True)
        if not load:
            return {**result, "status": "selected"}
        if item.kind != "skill":
            raise ResourceError("This component has no registered loader.")
        return {**result, "status": "loaded", "body": item.body}

    def suggest(self, task: object, advisor: Callable[[dict], object] | None) -> dict:
        if not isinstance(task, str) or not task.strip() or len(task.encode()) > 8192:
            raise ResourceError("Advisor input must be a bounded task description.")
        if not self._current().advisor_enabled or advisor is None:
            return {"status": "manual", "suggestions": []}
        candidates = [
            item
            for item in self.catalog()["resources"]
            if item["loadable"] and not item["explicit_only"]
        ]
        pins = {
            ResourcePin.parse({key: item[key] for key in ResourcePin.__dataclass_fields__}): item
            for item in candidates
        }
        try:
            proposed = advisor(
                {"version": 1, "task": task, "candidates": [dict(item) for item in candidates]}
            )
            if not isinstance(proposed, list) or len(proposed) > 16:
                raise ResourceError("Advisor returned invalid suggestions.")
        except Exception:
            return {"status": "unavailable", "suggestions": []}
        if not self._current().advisor_enabled:
            return {"status": "manual", "suggestions": []}
        picks = {}
        for value in proposed:
            try:
                pin = ResourcePin.parse(value)
                if pin in pins and pin not in picks:
                    selected = self.select(value)
                    if not selected["explicit_only"]:
                        picks[pin] = pins[pin]
            except ResourceError:
                continue
        return {"status": "suggested", "suggestions": list(picks.values())}
