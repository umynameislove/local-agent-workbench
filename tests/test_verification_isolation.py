from __future__ import annotations

import os
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pytest

from local_agent_workbench import keychain, verification_sandbox
from local_agent_workbench.codex_adapter import scoped_permissions
from local_agent_workbench.verification_sandbox import IsolationUnavailable, isolated_test_command


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS isolation probe")
def test_native_sandbox_permits_fixture_reads_and_confines_test_effects(tmp_path):
    project, scratch = ((tmp_path / name).resolve() for name in ("project", "scratch"))
    project.mkdir()
    scratch.mkdir()
    neighbor = (tmp_path / "neighbor.txt").resolve()
    neighbor.write_text("private fixture")
    (project / "input.txt").write_text("approved fixture")
    script = """
from pathlib import Path
import socket
import sys
import tempfile

assert Path('input.txt').read_text() == 'approved fixture'
with tempfile.NamedTemporaryFile() as f:
    f.write(b'only scratch')

def denied(callback):
    try:
        callback()
    except PermissionError:
        return
    raise AssertionError('effect escaped the test sandbox')

denied(lambda: Path(sys.argv[1]).read_text())
denied(lambda: Path('input.txt').write_text('modified'))
with socket.socket() as test_socket:
    denied(lambda: test_socket.bind(('127.0.0.1', 0)))
"""
    env = {"PATH": os.defpath, "TMPDIR": str(scratch), "HOME": str(scratch)}
    argv = (sys.executable, "-IB", "-c", script, str(neighbor))
    command = isolated_test_command(argv, project, scratch, env)
    result = subprocess.run(command, cwd=project, env=env, capture_output=True, timeout=15)
    if b"sandbox_apply: Operation not permitted" in result.stderr:
        pytest.skip("The outer runner does not allow nested macOS isolation")
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert (project / "input.txt").read_text() == "approved fixture"
    assert neighbor.read_text() == "private fixture"


def test_missing_platform_isolation_denies_test_dispatch(tmp_path, monkeypatch):
    monkeypatch.setattr(verification_sandbox.sys, "platform", "linux")
    with pytest.raises(IsolationUnavailable):
        isolated_test_command((sys.executable,), tmp_path, tmp_path, {})


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS Codex permission probe")
def test_installed_codex_confines_a_scoped_worktree(tmp_path):
    codex = shutil.which("codex")
    if codex is None:
        pytest.skip("Codex CLI is unavailable")
    root = tmp_path.resolve()
    home, project, neighbor = (root / name for name in ("home", "project", "neighbor"))
    source = project / "src"
    source.mkdir(parents=True)
    home.mkdir()
    neighbor.mkdir()
    (project / "same.txt").write_text("project")
    other = neighbor / "same.txt"
    other.write_text("neighbor")
    account_fixture = home / "account.txt"
    account_fixture.write_text("opaque fixture")
    preserved = source / "keep.txt"
    preserved.write_text("preserved")
    environment = {
        "PATH": os.environ.get("PATH", os.defpath),
        "HOME": str(home),
        "CODEX_HOME": str(home),
    }
    help_result = subprocess.run(
        (codex, "sandbox", "--help"), env=environment, capture_output=True, timeout=15
    )
    if b"--permission-profile" not in help_result.stdout:
        pytest.skip("Installed Codex lacks scoped permission profiles")
    script = """
set -eu
test "$(/bin/cat same.txt)" = project
test "$(/bin/cat src/keep.txt)" = preserved
printf written > src/output.txt
if /bin/cat "$1" >/dev/null 2>&1; then exit 4; fi
if /bin/cat "$2" >/dev/null 2>&1; then exit 5; fi
if (printf changed > same.txt) 2>/dev/null; then exit 6; fi
if (printf changed > src/keep.txt) 2>/dev/null; then exit 7; fi
"""
    result = subprocess.run(
        (
            codex,
            *scoped_permissions(project, (source,), (preserved,)),
            "sandbox",
            "-P",
            "workbench",
            "-C",
            str(project),
            "--",
            "/bin/sh",
            "-c",
            script,
            "fixture",
            str(other),
            str(account_fixture),
        ),
        env=environment,
        capture_output=True,
        timeout=20,
    )
    if b"sandbox_apply: Operation not permitted" in result.stderr:
        pytest.skip("The outer runner does not allow nested macOS isolation")
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert (source / "output.txt").read_text() == "written"
    assert (project / "same.txt").read_text() == "project"
    assert preserved.read_text() == "preserved"


def test_keychain_load_uses_reference_and_hides_secret_on_failure(monkeypatch):
    canary = "sk-" + "fixturecredential" * 3
    commands = []
    monkeypatch.setattr(keychain.sys, "platform", "darwin")

    def backend(argv, **kwargs):
        commands.append(argv)
        assert kwargs["stderr"] == subprocess.DEVNULL
        return SimpleNamespace(returncode=0, stdout=(canary + "\n").encode())

    monkeypatch.setattr(keychain.subprocess, "run", backend)
    assert keychain.read_keychain("keychain:workbench-fixture") == canary
    assert commands == [
        (
            "/usr/bin/security",
            "find-generic-password",
            "-s",
            "workbench-fixture",
            "-w",
        )
    ]
    with pytest.raises(keychain.KeychainError) as rejected:
        keychain.read_keychain(canary)
    assert canary not in str(rejected.value)
