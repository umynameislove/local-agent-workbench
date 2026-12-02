"""Read exact OpenRouter model metadata and prepare requests for later dispatch."""

from __future__ import annotations

import http.client
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum

from .keychain import KeychainError, read_keychain
from .team_config import Connection, Model

_HOST = "openrouter.ai"
_MODEL_ID = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}/[a-z0-9][a-z0-9._-]{0,127}\Z")
_PROVIDER = re.compile(r"[a-z0-9][a-z0-9-]{0,63}(?:/[a-z0-9][a-z0-9-]{0,63})?\Z")
_CREDENTIAL = re.compile(r"[A-Za-z0-9._-]{1,512}\Z")
_PRICE = re.compile(r"(?:0|[1-9][0-9]{0,9})(?:\.[0-9]{1,24})?\Z")
_CATALOG_BYTES = 256 * 1024
_METADATA_MAX_AGE = timedelta(hours=1)


class OpenRouterIssue(StrEnum):
    INVALID_SELECTION = "invalid_selection"
    AUTHENTICATION = "authentication"
    RATE_LIMITED = "rate_limited"
    UNAVAILABLE = "unavailable"
    INVALID_RESPONSE = "invalid_response"
    STALE_METADATA = "stale_metadata"
    UNSUPPORTED = "unsupported"
    CONTEXT_LIMIT = "context_limit"


class OpenRouterError(ValueError):
    def __init__(self, issue: OpenRouterIssue, *, status: int | None = None) -> None:
        super().__init__(f"OpenRouter: {issue.value.replace('_', ' ')}.")
        self.issue = issue
        self.status = status


@dataclass(frozen=True)
class CatalogModel:
    connection_id: str
    model_id: str
    observed_at: datetime
    text_chat: bool
    supported_parameters: frozenset[str]
    context_tokens: int
    output_tokens: int | None
    prompt_usd_per_token: Decimal | None
    completion_usd_per_token: Decimal | None
    request_usd: Decimal | None


@dataclass(frozen=True)
class ChatRequest:
    model: str
    provider: str
    body: bytes = field(repr=False)

    @property
    def destination(self) -> str:
        return f"https://{_HOST}/api/v1/chat/completions"


def fetch_model(
    connection: Connection, model: Model, *, api_key: str | None = None
) -> CatalogModel:
    """Look up one configured model over TLS, without sending a prompt or changing settings."""
    if (
        connection.kind != "openrouter"
        or model.connection_id != connection.id
        or not _exact_model(model.model)
    ):
        raise OpenRouterError(OpenRouterIssue.INVALID_SELECTION)
    if api_key is None:
        try:
            api_key = read_keychain(connection.credential_ref)
        except KeychainError:
            raise OpenRouterError(OpenRouterIssue.AUTHENTICATION) from None
    if not isinstance(api_key, str) or _CREDENTIAL.fullmatch(api_key) is None:
        raise OpenRouterError(OpenRouterIssue.AUTHENTICATION)

    transport = http.client.HTTPSConnection(_HOST, timeout=8)
    try:
        transport.request(
            "GET", f"/api/v1/model/{model.model}", headers={"Authorization": f"Bearer {api_key}"}
        )
        response = transport.getresponse()
        if response.status != 200:
            issue = {
                401: OpenRouterIssue.AUTHENTICATION,
                403: OpenRouterIssue.AUTHENTICATION,
                404: OpenRouterIssue.UNAVAILABLE,
                429: OpenRouterIssue.RATE_LIMITED,
            }.get(response.status, OpenRouterIssue.INVALID_RESPONSE)
            if response.status >= 500:
                issue = OpenRouterIssue.UNAVAILABLE
            raise OpenRouterError(issue, status=response.status)
        body = response.read(_CATALOG_BYTES + 1)
    except (OSError, http.client.HTTPException):
        raise OpenRouterError(OpenRouterIssue.UNAVAILABLE) from None
    finally:
        transport.close()

    return _read_model(connection.id, model.model, body)


def _exact_model(value: object) -> bool:
    return (
        isinstance(value, str)
        and _MODEL_ID.fullmatch(value) is not None
        and not value.startswith("openrouter/")
    )


def _integer(value: object) -> int | None:
    return value if type(value) is int and 0 < value <= 100_000_000 else None


def _price(value: object) -> Decimal | None:
    return Decimal(value) if isinstance(value, str) and _PRICE.fullmatch(value) else None


def _read_model(connection_id: str, model_id: str, body: bytes) -> CatalogModel:
    try:
        if len(body) > _CATALOG_BYTES:
            raise ValueError
        entry = json.loads(body)["data"]
        architecture = entry["architecture"]
        modalities = architecture["input_modalities"], architecture["output_modalities"]
        supported = entry["supported_parameters"]
        top_provider = entry.get("top_provider") or {}
        pricing = entry.get("pricing") or {}
        context = _integer(entry["context_length"])
        if (
            entry["id"] != model_id
            or context is None
            or any(not isinstance(items, list) for items in (*modalities, supported))
            or len(supported) > 128
            or any(not isinstance(key, str) or len(key) > 64 for key in supported)
            or not isinstance(top_provider, dict)
            or not isinstance(pricing, dict)
        ):
            raise ValueError
        return CatalogModel(
            connection_id,
            model_id,
            datetime.now(UTC),
            all("text" in items for items in modalities),
            frozenset(supported),
            context,
            _integer(top_provider.get("max_completion_tokens")),
            _price(pricing.get("prompt")),
            _price(pricing.get("completion")),
            _price(pricing.get("request")),
        )
    except (KeyError, ValueError, TypeError, RecursionError):
        raise OpenRouterError(OpenRouterIssue.INVALID_RESPONSE) from None


def prepare_chat(
    model: CatalogModel,
    *,
    provider: str,
    instructions: str,
    user_content: str,
    input_limit: int,
    output_limit: int,
) -> ChatRequest:
    if (
        not _exact_model(model.model_id)
        or not isinstance(provider, str)
        or not _PROVIDER.fullmatch(provider)
    ):
        raise OpenRouterError(OpenRouterIssue.INVALID_SELECTION)
    if not timedelta(0) <= datetime.now(UTC) - model.observed_at <= _METADATA_MAX_AGE:
        raise OpenRouterError(OpenRouterIssue.STALE_METADATA)
    output_parameter = (
        "max_completion_tokens"
        if "max_completion_tokens" in model.supported_parameters
        else "max_tokens"
    )
    if (
        not model.text_chat
        or not {output_parameter, "response_format"} <= model.supported_parameters
    ):
        raise OpenRouterError(OpenRouterIssue.UNSUPPORTED)
    if (
        type(input_limit) is not int
        or type(output_limit) is not int
        or not 1 <= input_limit <= 65_536
        or model.output_tokens is None
        or not 1 <= output_limit <= model.output_tokens
        or input_limit + output_limit > model.context_tokens
    ):
        raise OpenRouterError(OpenRouterIssue.CONTEXT_LIMIT)
    body = json.dumps(
        {
            "model": model.model_id,
            "provider": {
                "only": [provider],
                "allow_fallbacks": False,
                "require_parameters": True,
                "data_collection": "deny",
            },
            "messages": [
                {"role": "system", "content": instructions},
                {"role": "user", "content": user_content},
            ],
            "response_format": {"type": "json_object"},
            output_parameter: output_limit,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    # Count wire bytes as a conservative local input limit before provider tokenization.
    if len(body) > input_limit:
        raise OpenRouterError(OpenRouterIssue.CONTEXT_LIMIT)
    return ChatRequest(model.model_id, provider, body)
