from __future__ import annotations

import re
from enum import StrEnum
from pathlib import PurePosixPath


class PolicyError(ValueError):
    """An operation exceeds its current project authority."""


class Operation(StrEnum):
    READ = "read"
    TEST = "test"
    WRITE = "write"
    APPLY = "apply"
    PUSH = "push"
    DEPLOY = "deploy"
    SEND = "send"
    SPEND = "spend"


_SENSITIVITY = ("public", "private", "internal", "restricted")
_MODES = {"read-only", "sandboxed-write", "never"}
_NATIVE_CLOUD = {"codex", "claude"}


def effective_sensitivity(project: str, assessment: str | None) -> str:
    if project not in _SENSITIVITY or (assessment is not None and assessment not in _SENSITIVITY):
        raise PolicyError("Data sensitivity is invalid.")
    if assessment is None:
        return project
    return max(project, assessment, key=_SENSITIVITY.index)


def require_operation(mode: str, operation: Operation) -> None:
    if mode not in _MODES or mode == "never":
        raise PolicyError("Project policy prohibits this operation.")
    if operation is Operation.READ:
        return
    if (
        operation in {Operation.TEST, Operation.WRITE, Operation.APPLY}
        and mode == "sandboxed-write"
    ):
        return
    raise PolicyError("This operation has no authority under the project policy.")


def require_runtime(
    sensitivity: str, cloud_allowed: bool, runtime: str, *, destination: str | None
) -> None:
    if sensitivity not in _SENSITIVITY:
        raise PolicyError("Data sensitivity is invalid.")
    if runtime == "local":
        return
    if runtime not in {*_NATIVE_CLOUD, "openrouter"} or (
        sensitivity in {"internal", "restricted"} or cloud_allowed is not True or not destination
    ):
        raise PolicyError("Project policy does not allow this cloud destination.")


def project_snapshot(project) -> dict[str, object]:
    return {
        "id": project.id,
        "root": project.root,
        "sensitivity": project.sensitivity.value,
        "permission_mode": project.permission_mode.value,
        "cloud_allowed": project.cloud_allowed,
    }


def within_path(candidate: str, scope: str) -> bool:
    return scope == "." or candidate == scope or candidate.startswith(scope + "/")


def require_test_command(argv: tuple[str, ...]) -> None:
    """Admit configured test entry points without granting arbitrary shell commands."""
    program, *arguments = argv
    executable = PurePosixPath(program).name
    if executable in {"pytest", "py.test"}:
        return
    if re.fullmatch(r"python(?:3(?:\.\d+)?)?", executable):
        args = list(arguments)
        while args and args[0] in {"-B", "-I", "-E", "-s", "-S", "-u"}:
            args.pop(0)
        if args[:2] in (["-m", "unittest"], ["-m", "pytest"]) or (
            PurePosixPath(program).is_absolute() and len(args) >= 2 and args[0] == "-c"
        ):
            return
    if (executable, arguments[:1]) in (("node", ["--test"]), ("go", ["test"]), ("cargo", ["test"])):
        return
    raise PolicyError("Configure a supported test command for this project.")
