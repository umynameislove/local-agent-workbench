from __future__ import annotations

import re
import subprocess
import sys


class KeychainError(RuntimeError):
    """A requested credential could not be obtained safely."""


_REFERENCE = re.compile(r"keychain:([A-Za-z0-9][A-Za-z0-9._/-]{0,127})", re.ASCII)


def keychain_service_name(reference: object) -> str:
    match = _REFERENCE.fullmatch(reference) if isinstance(reference, str) else None
    if match is None:
        raise KeychainError("A Keychain service reference is required.")
    return match[1]


def read_keychain(reference: str | None) -> str:
    """Load a credential from a local macOS service reference for immediate use."""
    service = keychain_service_name(reference)
    if sys.platform != "darwin":
        raise KeychainError("A macOS Keychain service reference is required.")
    try:
        result = subprocess.run(
            ("/usr/bin/security", "find-generic-password", "-s", service, "-w"),
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=8,
        )
        if result.returncode or not 1 <= len(result.stdout) <= 1024:
            raise KeychainError("Keychain credential is unavailable.")
        value = result.stdout.decode("ascii").rstrip("\r\n")
        if not value or not value.isprintable() or value != value.strip():
            raise KeychainError("Keychain credential is invalid.")
        return value
    except (OSError, UnicodeError, subprocess.SubprocessError):
        raise KeychainError("Keychain credential is unavailable.") from None
