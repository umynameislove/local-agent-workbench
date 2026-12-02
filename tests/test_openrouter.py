from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from io import BytesIO
from types import SimpleNamespace

import pytest

from local_agent_workbench import openrouter
from local_agent_workbench.openrouter import (
    CatalogModel,
    OpenRouterError,
    OpenRouterIssue,
    fetch_model,
    prepare_chat,
)
from local_agent_workbench.team_config import Connection, Model

FIXTURE_CREDENTIAL = "fixture-token"


@pytest.fixture
def catalog():
    return CatalogModel(
        "api",
        "vendor/reader",
        datetime.now(UTC),
        True,
        frozenset({"response_format", "max_tokens"}),
        32_768,
        4096,
        Decimal("0.000001"),
        Decimal("0"),
        None,
    )


def _metadata(**changes):
    entry = {
        "id": "vendor/reader",
        "architecture": {"input_modalities": ["text", "image"], "output_modalities": ["text"]},
        "supported_parameters": ["response_format", "max_tokens"],
        "context_length": 8192,
        "top_provider": {"max_completion_tokens": 2048},
        "pricing": {"prompt": "0.00001", "completion": "0"},
        **changes,
    }
    return json.dumps({"data": entry}).encode()


def _wire(monkeypatch, status, payload):
    calls = []

    class MetadataWire:
        def __init__(self, host, *, timeout):
            calls.append((host, timeout))

        def request(self, method, path, *, headers):
            calls.append((method, path, headers))

        def getresponse(self):
            return SimpleNamespace(status=status, read=BytesIO(payload).read)

        def close(self):
            calls.append("closed")

    monkeypatch.setattr(openrouter.http.client, "HTTPSConnection", MetadataWire)
    return calls


def test_catalog_observes_exact_metadata_and_keeps_unknown_price(monkeypatch):
    calls = _wire(monkeypatch, 200, _metadata())
    source = Connection("api", "openrouter")
    model = Model("reader", "api", "vendor/reader")
    result = fetch_model(source, model, api_key=FIXTURE_CREDENTIAL)
    assert calls == [
        ("openrouter.ai", 8),
        ("GET", "/api/v1/model/vendor/reader", {"Authorization": "Bearer fixture-token"}),
        "closed",
    ]
    assert result.connection_id == source.id and result.model_id == model.model
    assert result.observed_at.tzinfo is UTC and result.text_chat
    assert result.context_tokens == 8192 and result.output_tokens == 2048
    assert result.prompt_usd_per_token == Decimal("0.00001")
    assert result.completion_usd_per_token == Decimal("0") and result.request_usd is None
    assert not source.enabled and not model.verified


@pytest.mark.parametrize(
    "status,payload,issue",
    [
        (401, b"private provider error", OpenRouterIssue.AUTHENTICATION),
        (403, b"private provider error", OpenRouterIssue.AUTHENTICATION),
        (404, b"not found", OpenRouterIssue.UNAVAILABLE),
        (429, b"rate limit", OpenRouterIssue.RATE_LIMITED),
        (503, b"gateway down", OpenRouterIssue.UNAVAILABLE),
        (302, b"redirect", OpenRouterIssue.INVALID_RESPONSE),
        (200, _metadata(id="vendor/other"), OpenRouterIssue.INVALID_RESPONSE),
        (200, _metadata(context_length=True), OpenRouterIssue.INVALID_RESPONSE),
        (200, _metadata(supported_parameters=[False]), OpenRouterIssue.INVALID_RESPONSE),
        (200, b" " * (256 * 1024 + 1), OpenRouterIssue.INVALID_RESPONSE),
    ],
)
def test_metadata_failures_are_typed_sanitized_and_do_not_retry(
    monkeypatch, status, payload, issue
):
    calls = _wire(monkeypatch, status, payload)
    with pytest.raises(OpenRouterError) as error:
        fetch_model(
            Connection("api", "openrouter"),
            Model("a", "api", "vendor/reader"),
            api_key=FIXTURE_CREDENTIAL,
        )
    assert error.value.issue == issue
    assert "fixture-token" not in str(error.value) and "private provider error" not in str(
        error.value
    )
    assert len(calls) == 3 and calls[-1] == "closed"


@pytest.mark.parametrize(
    "model_id",
    [
        "openrouter/auto",
        "vendor/model:online",
        "vendor/../model",
        "https://vendor.test/model",
        None,
    ],
)
def test_unapproved_catalog_routes_do_not_open_sockets(monkeypatch, model_id):
    calls = _wire(monkeypatch, 200, _metadata())
    with pytest.raises(OpenRouterError) as error:
        fetch_model(
            Connection("api", "openrouter"), Model("a", "api", model_id), api_key=FIXTURE_CREDENTIAL
        )
    assert error.value.issue == OpenRouterIssue.INVALID_SELECTION and not calls


def _chat(model, **changes):
    options = {
        "provider": "fixture-provider",
        "instructions": "Use JSON",
        "user_content": "a task",
        "input_limit": 1000,
        "output_limit": 256,
    }
    return prepare_chat(model, **{**options, **changes})


def test_chat_plan_uses_one_provider_and_a_supported_token_parameter(catalog):
    request = _chat(
        replace(
            catalog, supported_parameters=frozenset({"response_format", "max_completion_tokens"})
        )
    )
    payload = json.loads(request.body)
    assert request.destination == "https://openrouter.ai/api/v1/chat/completions"
    assert payload["model"] == "vendor/reader" and payload["max_completion_tokens"] == 256
    assert payload["provider"] == {
        "only": ["fixture-provider"],
        "allow_fallbacks": False,
        "require_parameters": True,
        "data_collection": "deny",
    }
    assert not {"models", "tools", "plugins"} & payload.keys()
    assert "a task" not in repr(request)


@pytest.mark.parametrize(
    "metadata,options,issue",
    [
        (
            {"observed_at": datetime.now(UTC) - timedelta(hours=2)},
            {},
            OpenRouterIssue.STALE_METADATA,
        ),
        ({"supported_parameters": frozenset({"max_tokens"})}, {}, OpenRouterIssue.UNSUPPORTED),
        ({"text_chat": False}, {}, OpenRouterIssue.UNSUPPORTED),
        ({"output_tokens": None}, {}, OpenRouterIssue.CONTEXT_LIMIT),
        ({}, {"provider": "https://unexpected.invalid"}, OpenRouterIssue.INVALID_SELECTION),
        ({}, {"output_limit": 4097}, OpenRouterIssue.CONTEXT_LIMIT),
        ({}, {"input_limit": 100}, OpenRouterIssue.CONTEXT_LIMIT),
        ({}, {"user_content": "語" * 300}, OpenRouterIssue.CONTEXT_LIMIT),
    ],
)
def test_unknown_or_out_of_scope_parameters_cannot_prepare_chat(catalog, metadata, options, issue):
    with pytest.raises(OpenRouterError) as error:
        _chat(replace(catalog, **metadata), **options)
    assert error.value.issue == issue
