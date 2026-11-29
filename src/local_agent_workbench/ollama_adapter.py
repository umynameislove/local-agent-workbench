from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections.abc import AsyncIterator, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import uuid4

import httpx

from .engine import (
    AdapterError,
    AdapterSession,
    AdapterStart,
    AdapterUnsupportedError,
    CapabilitySupport,
    JobRuntime,
    ProviderCapabilities,
    ProviderCapability,
    ProviderHealth,
    ProviderHealthState,
    RuntimeEvent,
    RuntimeEventKind,
    _reject_json_constant,
    _unique_json_object,
)
from .logging_setup import redact_text
from .secret_material import findings

_ENDPOINT = re.compile(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})\Z")
_TAG = re.compile(r"[a-zA-Z0-9._/-]+:[a-zA-Z0-9._-]+\Z")
_IDENTIFIER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}\Z")
_MAX_RESPONSE = 2_097_152
_END = object()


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


@dataclass
class _LocalTurn:
    queue: asyncio.Queue = field(default_factory=asyncio.Queue)
    task: asyncio.Task | None = None
    consumed: bool = False
    sent: bool = False
    stopped: bool = False
    outcome: str | None = None


@dataclass
class _LocalSession:
    identity: AdapterSession
    messages: list[dict]
    structured: bool
    turn: _LocalTurn = field(default_factory=_LocalTurn)
    sequence: int = 1
    cancelled: bool = False
    follow_up: asyncio.Lock = field(default_factory=asyncio.Lock)
    tool_calls: dict[str, str] = field(default_factory=dict)
    metrics: dict = field(default_factory=dict)


class OllamaAdapter:
    """Stream from a cloud disabled daemon with a pinned installed model."""

    def __init__(
        self,
        endpoint: str,
        model: str,
        digest: str,
        context_tokens: int,
        *,
        max_output_tokens: int | None = None,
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
        self.output_tokens = min(max_output_tokens, context_tokens) if max_output_tokens else None
        self.thinking = thinking
        self.transport = transport
        self._sessions: dict[str, _LocalSession] = {}
        self._guard: Callable[[], None] | None = None
        self._capabilities = ProviderCapabilities(
            JobRuntime.LOCAL,
            {
                ProviderCapability.PLAN: CapabilitySupport.SUPPORTED,
                ProviderCapability.STREAMING: CapabilitySupport.SUPPORTED,
                ProviderCapability.STRUCTURED_OUTPUT: CapabilitySupport.SUPPORTED,
                ProviderCapability.TOOLS: CapabilitySupport.UNSUPPORTED,
                ProviderCapability.FILES: CapabilitySupport.UNSUPPORTED,
                ProviderCapability.COST_REPORTING: CapabilitySupport.UNSUPPORTED,
            },
        )

    @property
    def capabilities(self) -> ProviderCapabilities:
        return self._capabilities

    def install_start_guard(self, guard: Callable[[], None]) -> None:
        if self._sessions:
            raise AdapterError("Ollama start guard cannot change during execution.")
        self._guard = guard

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

    async def start(self, request: AdapterStart) -> AdapterSession:
        self.capabilities.require(request.required)
        if (
            request.job_id in self._sessions
            or request.allowed_write_paths
            or request.workspace_tools
        ):
            raise AdapterError("Ollama start requires an unused read only assignment.")
        identity = AdapterSession(request.job_id, JobRuntime.LOCAL, f"local-{uuid4().hex}")
        messages = []
        if request.system_prefix is not None:
            messages.append({"role": "system", "content": request.system_prefix})
        messages.append({"role": "user", "content": request.request})
        state = _LocalSession(
            identity, messages, ProviderCapability.STRUCTURED_OUTPUT in request.required
        )
        self._sessions[request.job_id] = state
        self._launch(state)
        return identity

    def _launch(self, state: _LocalSession) -> None:
        state.turn = _LocalTurn()
        state.turn.task = asyncio.create_task(self._run(state, state.turn))

    def _session(self, session: AdapterSession) -> _LocalSession:
        state = self._sessions.get(session.job_id)
        if state is None or state.identity != session:
            raise AdapterError("Unknown Ollama session.")
        return state

    async def send(self, session: AdapterSession, message: str) -> None:
        if not isinstance(message, str) or not message.strip() or "\0" in message:
            raise AdapterError("Ollama message is invalid.")
        state = self._session(session)
        async with state.follow_up:
            await self._send(state, {"role": "user", "content": message})

    async def submit_tool_result(self, session: AdapterSession, call_id: str, output: str) -> None:
        state = self._session(session)
        async with state.follow_up:
            if (
                not isinstance(call_id, str)
                or call_id not in state.tool_calls
                or not isinstance(output, str)
                or "\0" in output
                or len(output.encode()) > 65536
                or findings(output)
            ):
                raise AdapterError("Ollama tool result has no matching safe proposal.")
            await self._send(
                state,
                {
                    "role": "tool",
                    "tool_name": state.tool_calls[call_id],
                    "tool_call_id": call_id,
                    "content": output,
                },
            )
            del state.tool_calls[call_id]

    async def _send(self, state: _LocalSession, message: dict) -> None:
        if state.turn.task is not None:
            await asyncio.shield(state.turn.task)
        await self.resume(state.identity)
        if len(json.dumps([*state.messages, message], ensure_ascii=False).encode()) > _MAX_RESPONSE:
            raise AdapterError("Ollama session exceeds its context transfer limit.")
        state.messages.append(message)
        self._launch(state)

    async def resume(self, session: AdapterSession) -> AdapterSession:
        state = self._session(session)
        if state.cancelled or not state.turn.stopped or state.turn.outcome != "completed":
            raise AdapterUnsupportedError("Resume requires a completed, owned Ollama conversation.")
        return session

    async def cancel(self, session: AdapterSession) -> None:
        state = self._session(session)
        await self.stop_job(state.identity.job_id)

    async def stop_job(self, job_id: str) -> bool:
        state = self._sessions.get(job_id)
        if state is None:
            return True
        state.cancelled = True
        turn = state.turn
        if turn.task is not None and not turn.task.done():
            try:
                await asyncio.wait_for(asyncio.shield(turn.task), 3.0)
            except TimeoutError:
                turn.task.cancel()
                with suppress(asyncio.CancelledError):
                    await turn.task
        return turn.stopped

    def stopped(self, job_id: str) -> bool:
        return self._sessions[job_id].turn.stopped if job_id in self._sessions else True

    def outcome(self, job_id: str) -> str | None:
        state = self._sessions.get(job_id)
        return state.turn.outcome if state and state.turn.stopped else None

    def metrics(self, job_id: str) -> dict:
        return self._sessions[job_id].metrics.copy() if job_id in self._sessions else {}

    async def stream(self, session: AdapterSession) -> AsyncIterator[RuntimeEvent]:
        turn = self._session(session).turn
        if turn.consumed:
            raise AdapterError("Ollama turn stream is unavailable.")
        turn.consumed = True
        while (event := await turn.queue.get()) is not _END:
            yield event

    @staticmethod
    async def _lines(response: httpx.Response) -> AsyncIterator[dict]:
        buffer = bytearray()
        async for chunk in response.aiter_bytes():
            buffer.extend(chunk)
            while (index := buffer.find(b"\n")) >= 0:
                if index > _MAX_RESPONSE:
                    raise ValueError("Ollama event is too large.")
                line = bytes(buffer[:index])
                del buffer[: index + 1]
                if line.strip():
                    yield _decode(line)
            if len(buffer) > _MAX_RESPONSE:
                raise ValueError("Ollama event is too large.")
        if buffer.strip():
            yield _decode(bytes(buffer))

    def _emit(
        self, state: _LocalSession, turn: _LocalTurn, kind: RuntimeEventKind, payload: dict
    ) -> None:
        turn.queue.put_nowait(
            RuntimeEvent(
                state.identity.job_id,
                state.sequence,
                JobRuntime.LOCAL,
                datetime.now(UTC),
                kind,
                payload,
            )
        )
        state.sequence += 1

    async def _chat(
        self, client: httpx.AsyncClient, state: _LocalSession, turn: _LocalTurn
    ) -> None:
        body = {
            "model": f"{self.model}:local",
            "messages": state.messages,
            "stream": True,
            "options": {"num_ctx": self.context_tokens},
        }
        if self.output_tokens is not None:
            body["options"]["num_predict"] = self.output_tokens
        if self.thinking is not None and state.metrics["supports_thinking"]:
            body["think"] = self.thinking
        if state.structured:
            body["format"] = "json"
        if self._guard is not None:
            self._guard()
        if state.cancelled:
            turn.outcome = "cancelled"
            return
        turn.sent = True
        text_parts: list[str] = []
        text_bytes = 0
        pending = ""
        final = None
        calls = []
        async with client.stream("POST", "/api/chat", json=body) as response:
            if not 200 <= response.status_code < 300:
                # HTTP error responses from this daemon are terminal. Redirects are never followed.
                turn.stopped = True
                if response.status_code == 404:
                    raise LocalModelError(
                        "ollama_model_missing", "The Ollama model became unavailable."
                    )
                code = "ollama_busy" if response.status_code == 503 else "ollama_load_failed"
                raise LocalModelError(code, "Ollama rejected the inference request.")
            async for frame in self._lines(response):
                if final is not None:
                    raise ValueError("Ollama reported data after completion.")
                if "error" in frame:
                    turn.stopped = True
                    raise LocalModelError(
                        "ollama_load_failed", "Ollama reported a terminal inference error."
                    )
                if type(frame.get("done")) is not bool or not isinstance(
                    frame.get("message"), dict
                ):
                    raise ValueError("Ollama chat event is invalid.")
                if frame.get("model") not in {self.model, f"{self.model}:local"}:
                    raise ValueError("Ollama returned a different model.")
                message = frame["message"]
                if message.get("role") != "assistant":
                    raise ValueError("Ollama message role is invalid.")
                content = message.get("content", "")
                if not isinstance(content, str) or "\0" in content:
                    raise ValueError("Ollama text is invalid.")
                if not state.cancelled:
                    text_bytes += len(content.encode())
                    if text_bytes > _MAX_RESPONSE:
                        raise ValueError("Ollama answer exceeds the transfer limit.")
                    text_parts.append(content)
                    pending += content
                    if not state.structured and "\n" in pending:
                        prefix, pending = pending.rsplit("\n", 1)
                        self._emit(
                            state, turn, RuntimeEventKind.TEXT, {"text": redact_text(prefix + "\n")}
                        )
                    for call in message.get("tool_calls", []):
                        if not isinstance(call, dict) or not isinstance(call.get("function"), dict):
                            raise ValueError("Ollama tool proposal is invalid.")
                        name = call["function"].get("name")
                        if (
                            not isinstance(name, str)
                            or not _IDENTIFIER.fullmatch(name)
                            or findings(name)
                        ):
                            raise ValueError("Ollama tool proposal identity is invalid.")
                        if len(calls) >= 64 or len(json.dumps(call).encode()) > 65536:
                            raise ValueError("Ollama tool proposal exceeds its limits.")
                        call_id = call.get("id") or f"tool-{state.sequence}"
                        if (
                            not isinstance(call_id, str)
                            or not _IDENTIFIER.fullmatch(call_id)
                            or call_id in state.tool_calls
                        ):
                            raise ValueError("Ollama tool proposal identity is invalid.")
                        state.tool_calls[call_id] = name
                        calls.append({**call, "id": call_id})
                        self._emit(
                            state,
                            turn,
                            RuntimeEventKind.TOOL,
                            {"call_id": call_id, "name": name, "status": "proposed"},
                        )
                if frame["done"]:
                    final = frame
                    turn.stopped = True
        if final is None:
            raise LocalModelError(
                "ollama_incomplete_stream", "Ollama did not confirm the end of the request."
            )
        if state.cancelled:
            turn.outcome = "cancelled"
            return
        await self._verify(client)
        text = "".join(text_parts)
        self._emit(
            state,
            turn,
            RuntimeEventKind.USAGE,
            {
                "input_tokens": _count(final.get("prompt_eval_count")),
                "output_tokens": _count(final.get("eval_count")),
                "cost_usd": None,
            },
        )
        state.metrics.update(
            {
                **await self._residency(client),
                **{
                    key: _count(final.get(key))
                    for key in (
                        "total_duration",
                        "load_duration",
                        "prompt_eval_duration",
                        "eval_duration",
                        "prompt_eval_cached_count",
                    )
                },
            }
        )
        if not text.strip() and not calls:
            raise LocalModelError(
                "ollama_empty_output", "Ollama ended without an answer or tool proposal."
            )
        if final.get("done_reason") == "length":
            raise LocalModelError(
                "ollama_output_limit", "Ollama reached its output limit before finishing."
            )
        if state.structured:
            try:
                _decode(text)
            except (ValueError, RecursionError):
                raise LocalModelError(
                    "ollama_invalid_output", "Ollama did not return the required JSON object."
                ) from None
            pending = text
        if pending:
            self._emit(state, turn, RuntimeEventKind.TEXT, {"text": redact_text(pending)})
        state.messages.append(
            {"role": "assistant", "content": text, **({"tool_calls": calls} if calls else {})}
        )
        turn.outcome = "completed"

    async def _run(self, state: _LocalSession, turn: _LocalTurn) -> None:
        try:
            async with self._client() as client:
                state.metrics = await self._verify(client)
                if state.messages and state.messages[0]["role"] == "system":
                    state.metrics["prefix_sha256"] = hashlib.sha256(
                        state.messages[0]["content"].encode()
                    ).hexdigest()
                await self._chat(client, state, turn)
        except asyncio.CancelledError:
            turn.outcome = "cancelled"
            raise
        except Exception as error:
            turn.outcome = "failed"
            code, message = (
                (error.code, str(error))
                if isinstance(error, LocalModelError)
                else (
                    "ollama_execution_unknown" if turn.sent else "ollama_unavailable",
                    "Ollama could not complete a verified local request.",
                )
            )
            self._emit(
                state,
                turn,
                RuntimeEventKind.ERROR,
                {"code": code, "message": message, "retryable": False},
            )
        finally:
            if not turn.sent:
                turn.stopped = True
            self._emit(
                state, turn, RuntimeEventKind.COMPLETION, {"status": turn.outcome or "failed"}
            )
            turn.queue.put_nowait(_END)
