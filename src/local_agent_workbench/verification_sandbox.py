from __future__ import annotations

import json
import os
import shutil
import sys
from collections.abc import Mapping
from pathlib import Path


class IsolationUnavailable(RuntimeError):
    """An isolated local test process cannot be started."""


_SEATBELT = Path("/usr/bin/sandbox-exec")
_SYSTEM_READ = (
    "/System/Library",
    "/Library/Apple/System/Library",
    "/usr/bin",
    "/usr/lib",
    "/usr/share",
)


def isolated_test_command(
    argv: tuple[str, ...], worktree: Path, scratch: Path, environment: Mapping[str, str]
) -> tuple[str, ...]:
    """Give a test process project reads and a separate temporary write location."""
    if sys.platform != "darwin" or not _SEATBELT.is_file():
        raise IsolationUnavailable("Isolated verification requires the macOS test sandbox.")
    try:
        path = os.pathsep.join(
            entry
            for entry in environment.get("PATH", os.defpath).split(os.pathsep)
            if Path(entry).is_absolute()
        )
        program = shutil.which(argv[0], path=path)
        if program is None or not Path(program).is_absolute():
            raise IsolationUnavailable("Configured test executable is unavailable.")
        executable = Path(program).resolve(strict=True)
        root, temp = worktree.resolve(strict=True), scratch.resolve(strict=True)
        prefixes = {
            Path(sys.prefix).resolve(strict=True),
            Path(sys.base_prefix).resolve(strict=True),
        }
    except (OSError, RuntimeError) as error:
        raise IsolationUnavailable("Isolated verification could not resolve its inputs.") from error

    if Path("/") in prefixes or root == temp or temp.is_relative_to(root):
        raise IsolationUnavailable("Isolated verification inputs overlap.")
    read_roots = sorted({str(root), str(temp), *_SYSTEM_READ, *(str(value) for value in prefixes)})
    reads = " ".join(f"(subpath {json.dumps(item, ensure_ascii=False)})" for item in read_roots)
    executable_rule = f"(literal {json.dumps(str(executable), ensure_ascii=False)})"
    scratch_rule = f"(subpath {json.dumps(str(temp), ensure_ascii=False)})"
    policy = "\n".join(
        (
            "(version 1)",
            "(deny default)",
            "(allow process-fork process-exec sysctl-read)",
            "(allow file-read-metadata file-test-existence)",
            f"(allow file-map-executable {reads} {executable_rule})",
            f'(allow file-read* {reads} {executable_rule} (literal "/") (literal "/dev/null") '
            '(literal "/dev/urandom") (literal "/dev/random"))',
            f'(allow file-write* {scratch_rule} (literal "/dev/null"))',
        )
    )
    return str(_SEATBELT), "-p", policy, str(executable), *argv[1:]
