from __future__ import annotations

import hashlib
import hmac
import ipaddress
import os
import re
import secrets
import stat
from pathlib import Path
from tempfile import NamedTemporaryFile

from fastapi import HTTPException, Request, Response

GATEWAY_HEADER = "X-Workbench-Gateway"
ACTION_HEADER = "X-Workbench-Action"
_GATEWAY_FILE = "gateway.session"
_HOST = re.compile(r"(?:localhost|127\.0\.0\.1|\[::1\])(?::[0-9]{1,5})?", re.ASCII)
_HEX = re.compile(r"[a-f0-9]{64}", re.ASCII)


def local_origin(request: Request) -> str:
    hosts = request.headers.getlist("host")
    if len(hosts) != 1 or _HOST.fullmatch(hosts[0]) is None:
        raise HTTPException(403, "Workbench requires a local host.")
    try:
        client = ipaddress.ip_address(request.client.host) if request.client else None
    except ValueError:
        client = None
    if client is None or not client.is_loopback:
        raise HTTPException(403, "Workbench requires a local client.")

    origin = f"{request.url.scheme}://{hosts[0]}"
    origins = request.headers.getlist("origin")
    fetch_sites = request.headers.getlist("sec-fetch-site")
    if (origins and origins != [origin]) or (
        fetch_sites and fetch_sites not in (["same-origin"], ["none"])
    ):
        raise HTTPException(403, "Cross origin requests are not allowed.")
    return origin


class LocalSessions:
    """Keep browser authority and the gateway credential in separate channels."""

    def __init__(self, root: Path) -> None:
        self._key = secrets.token_bytes(32)
        self._gateway = secrets.token_hex(32)
        with NamedTemporaryFile(dir=root, prefix=".gateway-", delete=False) as output:
            staged = Path(output.name)
            try:
                output.write(self._gateway.encode("ascii"))
                output.flush()
                staged.replace(root / _GATEWAY_FILE)
            finally:
                staged.unlink(missing_ok=True)

    def issue(self, response: Response, origin: str) -> None:
        name, token = self._session(origin)
        response.set_cookie(
            name,
            token,
            path="/api",
            httponly=True,
            samesite="strict",
            secure=origin.startswith("https://"),
        )

    def require(self, request: Request, origin: str) -> None:
        path = request.url.path
        gateway = request.headers.getlist(GATEWAY_HEADER)
        phone = path.startswith("/api/phone/")
        if phone or gateway:
            if (
                (phone or (path == "/api/control" and request.method == "GET"))
                and len(gateway) == 1
                and self._matches(gateway[0], self._gateway)
            ):
                return
            raise HTTPException(403, "A local gateway credential is required.")
        name, token = self._session(origin)
        if not self._matches(request.cookies.get(name, ""), token):
            raise HTTPException(403, "Open Workbench to establish a local session.")
        if request.method not in {"GET", "HEAD", "OPTIONS"} and request.headers.getlist(
            ACTION_HEADER
        ) != ["1"]:
            raise HTTPException(403, "A Workbench action header is required.")

    def _session(self, origin: str) -> tuple[str, str]:
        identity = origin.encode("ascii")
        name = "workbench_" + hashlib.sha256(identity).hexdigest()[:16]
        return name, hmac.digest(self._key, identity, "sha256").hex()

    @staticmethod
    def _matches(value: str, expected: str) -> bool:
        return _HEX.fullmatch(value) is not None and hmac.compare_digest(value, expected)


def gateway_headers(root: Path) -> dict[str, str]:
    descriptor = os.open(root / _GATEWAY_FILE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as handle:
        info = os.fstat(handle.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_nlink != 1
            or info.st_mode & 0o077
            or info.st_size != 64
        ):
            raise OSError("Gateway credential is unavailable.")
        token = handle.read(65).decode("ascii", errors="replace")
    if _HEX.fullmatch(token) is None:
        raise OSError("Gateway credential is unavailable.")
    return {GATEWAY_HEADER: token}
