from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from provider_conformance import ProviderConformanceSubject, ProviderContractTests

from local_agent_workbench.engine import (
    AdapterError,
    AdapterStart,
    JobRuntime,
    ProviderCapability,
    RuntimeEventKind,
)
from local_agent_workbench.ollama_adapter import OllamaAdapter

MODEL = "synthetic:fixture"
DIGEST = "a" * 64


class LocalDaemon:
    """A local transport double that can hold a valid terminal frame."""

    def __init__(self) -> None:
        self.calls = []
        self.release = None
        self.cloud = False
        self.digest = DIGEST
        self.remote = False
        self.eof = False
        self.propose = False
        self.thinking_only = False

    async def request(self, request: httpx.Request) -> httpx.Response:
        assert request.url.host == "127.0.0.1"
        path = request.url.path
        if path == "/api/version":
            return httpx.Response(200, json={"version": "0.33.1"})
        if path == "/api/status":
            return httpx.Response(200, json={"cloud": {"disabled": not self.cloud}})
        if path == "/api/tags":
            remote = {"remote_host": "fixture.invalid"} if self.remote else {}
            return httpx.Response(
                200,
                json={
                    "models": [
                        {"name": MODEL, "digest": self.digest, "size": 80, **remote},
                    ]
                },
            )
        if path == "/api/show":
            assert json.loads(request.content)["model"] == MODEL + ":local"
            return httpx.Response(200, json={"capabilities": ["completion", "thinking"]})
        if path == "/api/ps":
            return httpx.Response(200, json={"models": [{"digest": DIGEST, "size": 40}]})
        assert path == "/api/chat"
        self.calls.append(json.loads(request.content))
        return httpx.Response(200, stream=ChatFrames(self))

    def adapter(self, *, thinking: bool | None = None) -> OllamaAdapter:
        return OllamaAdapter(
            "http://127.0.0.1:11434",
            MODEL,
            DIGEST,
            1024,
            thinking=thinking,
            transport=httpx.MockTransport(self.request),
        )


class ChatFrames(httpx.AsyncByteStream):
    def __init__(self, daemon: LocalDaemon) -> None:
        self.daemon = daemon

    async def __aiter__(self):
        message = {"role": "assistant", "content": "first line\n"}
        if self.daemon.thinking_only:
            message.update(content="", thinking="private reasoning fixture")
        if self.daemon.propose and len(self.daemon.calls) == 1:
            message["tool_calls"] = [{"id": "call-test", "function": {"name": "lookup"}}]
        yield (json.dumps({"model": MODEL, "message": message, "done": False}) + "\n").encode()
        if self.daemon.release is not None:
            await self.daemon.release.wait()
        if not self.daemon.eof:
            yield (
                json.dumps(
                    {
                        "model": MODEL,
                        "message": {
                            "role": "assistant",
                            "content": "" if self.daemon.thinking_only else "last line",
                        },
                        "done": True,
                        "prompt_eval_count": 5,
                        "eval_count": 2,
                    }
                )
                + "\n"
            ).encode()


class TestOllamaConformance(ProviderContractTests):
    @pytest.fixture
    def subject(self):
        return ProviderConformanceSubject(
            LocalDaemon().adapter,
            JobRuntime.LOCAL,
            "Continue",
            ProviderCapability.STREAMING,
        )

    @staticmethod
    def request(subject, tmp_path, *, job_id="contract-job"):
        return AdapterStart(
            job_id,
            "Check the local session.",
            tmp_path,
            frozenset({subject.required_capability}),
            (),
        )


@pytest.mark.anyio
async def test_short_ndjson_frame_is_visible_before_completion(tmp_path):
    fixture = LocalDaemon()
    fixture.release = asyncio.Event()
    adapter = fixture.adapter()
    session = await adapter.start(
        AdapterStart(
            "job",
            "first request",
            tmp_path,
            allowed_write_paths=(),
            system_prefix="Stable project rules",
        )
    )
    stream = adapter.stream(session)
    first = await asyncio.wait_for(anext(stream), 1)
    assert first.payload == {"text": "first line\n"}
    assert not adapter.stopped("job")
    fixture.release.set()
    rest = [event async for event in stream]
    assert rest[-1].payload == {"status": "completed"}
    assert fixture.calls[0]["messages"][0] == {"role": "system", "content": "Stable project rules"}
    assert adapter.metrics("job")["prompt_eval_cached_count"] is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    "field,value,code",
    [
        ("cloud", True, "ollama_cloud_enabled"),
        ("digest", "b" * 64, "ollama_model_changed"),
        ("remote", True, "ollama_remote_model"),
    ],
)
async def test_preflight_prevents_inference_for_an_unapproved_artifact(
    tmp_path, field, value, code
):
    fixture = LocalDaemon()
    setattr(fixture, field, value)
    adapter = fixture.adapter()
    session = await adapter.start(
        AdapterStart("job", "keep local", tmp_path, allowed_write_paths=())
    )
    events = [event async for event in adapter.stream(session)]
    assert events[0].payload["code"] == code
    assert fixture.calls == [] and adapter.stopped("job")


@pytest.mark.anyio
async def test_eof_without_terminal_message_does_not_confirm_stop(tmp_path):
    fixture = LocalDaemon()
    fixture.eof = True
    adapter = fixture.adapter()
    session = await adapter.start(AdapterStart("job", "one turn", tmp_path, allowed_write_paths=()))
    events = [event async for event in adapter.stream(session)]
    assert events[-2].payload["code"] == "ollama_incomplete_stream"
    assert not adapter.stopped("job") and adapter.outcome("job") is None


@pytest.mark.anyio
async def test_thinking_only_turn_is_failed_even_with_a_terminal_receipt(tmp_path):
    fixture = LocalDaemon()
    fixture.thinking_only = True
    adapter = fixture.adapter(thinking=False)
    identity = await adapter.start(AdapterStart("job", "answer", tmp_path, allowed_write_paths=()))
    events = [event async for event in adapter.stream(identity)]
    assert fixture.calls[0]["think"] is False
    assert [event.kind for event in events] == [
        RuntimeEventKind.USAGE,
        RuntimeEventKind.ERROR,
        RuntimeEventKind.COMPLETION,
    ]
    assert events[1].payload["code"] == "ollama_empty_output"
    assert adapter.stopped("job") and adapter.outcome("job") == "failed"


@pytest.mark.anyio
async def test_only_one_result_can_consume_a_proposal(tmp_path):
    fixture = LocalDaemon()
    fixture.propose = True
    fixture.release = asyncio.Event()
    adapter = fixture.adapter()
    session = await adapter.start(AdapterStart("job", "one turn", tmp_path, allowed_write_paths=()))
    stream = adapter.stream(session)
    await anext(stream)
    proposed = await anext(stream)
    assert proposed.kind is RuntimeEventKind.TOOL and proposed.payload["status"] == "proposed"
    submits = [
        asyncio.create_task(adapter.submit_tool_result(session, "call-test", "Approved data"))
        for _ in range(2)
    ]
    fixture.release.set()
    async for _ in stream:
        pass
    responses = await asyncio.gather(*submits, return_exceptions=True)
    assert sum(response is None for response in responses) == 1
    assert sum(isinstance(response, AdapterError) for response in responses) == 1
    async for _ in adapter.stream(session):
        pass
    assert len(fixture.calls) == 2 and fixture.calls[-1]["messages"][-1]["role"] == "tool"
