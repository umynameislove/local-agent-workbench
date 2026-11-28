from __future__ import annotations

import re

_PATTERNS = (
    ("private_key", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")),
    ("aws_access_key", re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b")),
    ("github_token", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,255}\b")),
    ("openai_key", re.compile(r"\bsk-(?:proj-|svcacct-)?[A-Za-z0-9_-]{20,}\b")),
    ("google_api_key", re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b")),
    ("telegram_token", re.compile(r"\b[0-9]{5,20}:AA[A-Za-z0-9_-]{30,}\b")),
    ("slack_token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{16,}\b")),
    ("stripe_live_key", re.compile(r"\b[rs]k_live_[A-Za-z0-9]{16,}\b")),
    (
        "jwt",
        re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b"),
    ),
    ("bearer_token", re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{16,}")),
    (
        "credential_url",
        re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://[^/\s:@]+:[^/\s@]+@"),
    ),
)
_ASSIGNMENT = re.compile(
    r"(?i)\b(?:api[_-]?key|secret|token|password|passwd|client[_-]?secret|authorization)"
    r"\s*[:=]\s*[\"']?([A-Za-z0-9_./+=:@-]{8,})"
)
_PLACEHOLDERS = frozenset(
    {
        "changeme",
        "dummy",
        "example",
        "example-secret",
        "fake-secret",
        "not-a-secret",
        "placeholder",
        "redacted",
        "replace-me",
        "sample",
        "test-secret",
        "test-only",
    }
)
_REFERENCE_PREFIXES = (
    "config.",
    "env.",
    "getpass.",
    "headers.",
    "os.environ",
    "os.getenv",
    "request.",
    "settings.",
)


def findings(content: str) -> tuple[str, ...]:
    matches = [rule_id for rule_id, pattern in _PATTERNS if pattern.search(content)]
    if any(not _is_placeholder(match.group(1)) for match in _ASSIGNMENT.finditer(content)):
        matches.append("credential_assignment")
    return tuple(matches)


def redact_patterns(content: str, replacement: str) -> str:
    for _, pattern in _PATTERNS:
        content = pattern.sub(replacement, content)
    return content


def _is_placeholder(value: str) -> bool:
    normalized = value.strip("<>[]{}()\"'").casefold()
    return (
        normalized in _PLACEHOLDERS
        or any(marker in normalized for marker in ("example", "placeholder", "redacted"))
        or normalized.startswith(_REFERENCE_PREFIXES)
        or len(set(normalized)) <= 2
    )
