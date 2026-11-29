from __future__ import annotations

import asyncio
import json
import re
from contextlib import suppress
from datetime import UTC, datetime

import httpx

from .engine import (
    AdapterError,
    ProviderHealth,
    ProviderHealthState,
    _reject_json_constant,
    _unique_json_object,
)

_ENDPOINT = re.compile(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})\Z")
_TAG = re.compile(r"[a-zA-Z0-9._/-]+:[a-zA-Z0-9._-]+\Z")
_MAX_RESPONSE = 2_097_152


class LocalModelError(AdapterError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def _decode(data: bytes | str) -> dict:
    value = json.loads(
        data, object_pairs_hook=_unique_json_object, parse_constant=_reject_json_constant
    )
    if not isinstance(value, dict):
        raise ValueError("Expected an Ollama response object.")
    return value


def _count(value: object) -> int | None:
    return value if type(value) is int and 0 <= value < 2**63 else None


class OllamaAdapter:
    """Check a cloud disabled daemon and its pinned installed model."""

    def __init__(
        self,
        endpoint: str,
        model: str,
        digest: str,
        context_tokens: int,
        *,
        thinking: bool | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        address = _ENDPOINT.fullmatch(endpoint)
        if address is None or int(address[1]) > 65535:
            raise ValueError("Ollama requires a numeric loopback endpoint.")
        if not _TAG.fullmatch(model) or model.lower().endswith((":cloud", "-cloud")):
            raise ValueError("Ollama requires an exact local model tag.")
        if (
            not re.fullmatch(r"[0-9a-f]{64}", digest)
            or type(context_tokens) is not int
            or context_tokens < 1
        ):
            raise ValueError("Ollama requires a model digest and context length.")
        self.endpoint, self.model, self.digest, self.context_tokens = (
            endpoint,
            model,
            digest,
            context_tokens,
        )
        if thinking is not None and type(thinking) is not bool:
            raise ValueError("Ollama thinking preference must be a boolean.")
        self.thinking = thinking
        self.transport = transport

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.endpoint,
            trust_env=False,
            follow_redirects=False,
            timeout=httpx.Timeout(15.0, read=None),
            headers={"Accept-Encoding": "identity"},
            transport=self.transport,
        )

    @staticmethod
    async def _metadata(client: httpx.AsyncClient, path: str, body: dict | None = None) -> dict:
        async with asyncio.timeout(8):
            async with client.stream(
                "GET" if body is None else "POST", path, json=body
            ) as response:
                response.raise_for_status()
                data = bytearray()
                async for chunk in response.aiter_bytes(chunk_size=8192):
                    data.extend(chunk)
                    if len(data) > _MAX_RESPONSE:
                        raise ValueError("Ollama metadata is too large.")
                return _decode(data.decode("utf-8"))

    async def _verify(self, client: httpx.AsyncClient) -> dict:
        version = (await self._metadata(client, "/api/version")).get("version")
        parsed = re.fullmatch(
            r"(\d{1,4})\.(\d{1,4})\.(\d{1,4})(?:[-+][a-zA-Z0-9.-]{1,48})?", version or ""
        )
        if not parsed or tuple(map(int, parsed.groups()[:3])) < (0, 33, 1):
            raise LocalModelError(
                "ollama_incompatible", "Ollama cannot prove local only execution."
            )
        cloud = (await self._metadata(client, "/api/status")).get("cloud")
        if not isinstance(cloud, dict) or cloud.get("disabled") is not True:
            raise LocalModelError("ollama_cloud_enabled", "Ollama cloud must be disabled.")
        models = (await self._metadata(client, "/api/tags")).get("models")
        if not isinstance(models, list):
            raise ValueError("Ollama model list is invalid.")
        matched = [
            item for item in models if isinstance(item, dict) and item.get("name") == self.model
        ]
        if not matched:
            raise LocalModelError("ollama_model_missing", "The pinned Ollama model is absent.")
        if len(matched) != 1 or matched[0].get("digest") != self.digest:
            raise LocalModelError(
                "ollama_model_changed", "The installed Ollama model digest changed."
            )
        shown = await self._metadata(client, "/api/show", {"model": f"{self.model}:local"})
        if any(
            details.get(field)
            for details in (matched[0], shown)
            for field in ("remote_host", "remote_model")
        ):
            raise LocalModelError("ollama_remote_model", "Ollama reports a remote model.")
        capabilities = shown.get("capabilities")
        if not isinstance(capabilities, list) or "completion" not in capabilities:
            raise LocalModelError(
                "ollama_model_unsupported", "The local model does not support chat completion."
            )
        if self.thinking is True and "thinking" not in capabilities:
            raise LocalModelError(
                "ollama_model_unsupported", "The local model does not report thinking support."
            )
        info = shown.get("model_info")
        capacity = (
            [
                value
                for key, value in info.items()
                if key.endswith(".context_length") and _count(value)
            ]
            if isinstance(info, dict)
            else []
        )
        if capacity and self.context_tokens > min(capacity):
            raise LocalModelError(
                "ollama_context_exceeded", "The configured context exceeds the verified model."
            )
        return {
            "backend_version": version,
            "model": self.model,
            "artifact_digest": self.digest,
            "context_tokens": self.context_tokens,
            "installed_bytes": _count(matched[0].get("size")),
            "supports_thinking": "thinking" in capabilities,
        }

    async def _residency(self, client: httpx.AsyncClient) -> dict:
        with suppress(httpx.HTTPError, TimeoutError, ValueError, RecursionError):
            models = (await self._metadata(client, "/api/ps")).get("models")
            if isinstance(models, list):
                for item in models:
                    if isinstance(item, dict) and item.get("digest") == self.digest:
                        return {
                            "resident_bytes": _count(item.get("size")),
                            "vram_bytes": _count(item.get("size_vram")),
                        }
        return {"resident_bytes": None, "vram_bytes": None}

    async def observe(self) -> tuple[ProviderHealth, dict]:
        try:
            async with self._client() as client:
                details = await self._verify(client)
                return ProviderHealth(ProviderHealthState.AVAILABLE, datetime.now(UTC)), {
                    **details,
                    **await self._residency(client),
                }
        except LocalModelError as error:
            return ProviderHealth(ProviderHealthState.UNAVAILABLE, datetime.now(UTC)), {
                "code": error.code
            }
        except (httpx.HTTPError, TimeoutError, ValueError, TypeError, RecursionError):
            return ProviderHealth(ProviderHealthState.UNKNOWN, datetime.now(UTC)), {
                "code": "ollama_probe_failed"
            }

    async def health(self) -> ProviderHealth:
        return (await self.observe())[0]

    async def check_compatibility(self) -> bool:
        # The same metadata is verified again right before sending inference data.
        return (await self.health()).state is ProviderHealthState.AVAILABLE
