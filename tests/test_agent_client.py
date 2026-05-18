from __future__ import annotations

import httpx
import pytest

from aichan.agent.client import AgentClient, AgentError, StreamChunk
from aichan.config import AgentConfig


@pytest.fixture
def cfg() -> AgentConfig:
    return AgentConfig(
        base_url="http://agent.test",
        api_key="sk-test",
        model="echo",
        timeout=5.0,
        stream=False,
    )


@pytest.fixture
def stream_cfg() -> AgentConfig:
    return AgentConfig(
        base_url="http://agent.test",
        api_key="sk-test",
        model="echo",
        timeout=5.0,
        stream=True,
    )


async def test_non_stream_chat(cfg: AgentConfig, httpx_mock) -> None:
    httpx_mock.add_response(
        url="http://agent.test/v1/chat/completions",
        json={
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "model": "echo",
            "choices": [
                {"index": 0, "message": {"role": "assistant", "content": "Hello!"}, "finish_reason": "stop"}
            ],
        },
        headers={"x-session-id": "echo:abc-123"},
    )
    client = AgentClient(httpx.AsyncClient(), cfg)
    resp = await client.chat("Hi")
    assert resp.content == "Hello!"
    assert resp.session_id == "echo:abc-123"

    req = httpx_mock.get_requests()[0]
    assert req.headers["authorization"] == "Bearer sk-test"
    assert "x-session-id" not in req.headers


async def test_non_stream_with_session(cfg: AgentConfig, httpx_mock) -> None:
    httpx_mock.add_response(
        url="http://agent.test/v1/chat/completions",
        json={
            "id": "chatcmpl-2",
            "object": "chat.completion",
            "model": "echo",
            "choices": [
                {"index": 0, "message": {"role": "assistant", "content": "World"}, "finish_reason": "stop"}
            ],
        },
        headers={"x-session-id": "echo:abc-123"},
    )
    client = AgentClient(httpx.AsyncClient(), cfg)
    resp = await client.chat("test", session_id="echo:abc-123")
    assert resp.content == "World"

    req = httpx_mock.get_requests()[0]
    assert req.headers["x-session-id"] == "echo:abc-123"


async def test_chat_stream(stream_cfg: AgentConfig, httpx_mock) -> None:
    sse_body = (
        'data: {"id":"c1","object":"chat.completion.chunk","model":"echo","choices":[{"index":0,"delta":{"content":"Hel"},"finish_reason":null}]}\n\n'
        'data: {"id":"c1","object":"chat.completion.chunk","model":"echo","choices":[{"index":0,"delta":{"content":"lo!"},"finish_reason":null}]}\n\n'
        'data: {"id":"c1","object":"chat.completion.chunk","model":"echo","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
        "data: [DONE]\n\n"
    )
    httpx_mock.add_response(
        url="http://agent.test/v1/chat/completions",
        content=sse_body.encode(),
        headers={
            "content-type": "text/event-stream",
            "x-session-id": "echo:stream-1",
        },
    )
    client = AgentClient(httpx.AsyncClient(), stream_cfg)
    chunks: list[StreamChunk] = []
    async for chunk in client.chat_stream("Hi"):
        chunks.append(chunk)

    assert len(chunks) == 2
    assert chunks[0].delta == "Hel"
    assert chunks[1].delta == "lo!"
    assert chunks[0].session_id == "echo:stream-1"


async def test_http_error_raises_agent_error(cfg: AgentConfig, httpx_mock) -> None:
    httpx_mock.add_response(
        url="http://agent.test/v1/chat/completions",
        status_code=503,
        json={"error": {"message": "no agents"}},
    )
    client = AgentClient(httpx.AsyncClient(), cfg)
    with pytest.raises(AgentError, match="503"):
        await client.chat("Hi")


async def test_chat_stream_with_reasoning(stream_cfg: AgentConfig, httpx_mock) -> None:
    sse_body = (
        'data: {"id":"c1","object":"chat.completion.chunk","model":"echo","choices":[{"index":0,"delta":{"reasoning_content":"Let me think"},"finish_reason":null}]}\n\n'
        'data: {"id":"c1","object":"chat.completion.chunk","model":"echo","choices":[{"index":0,"delta":{"reasoning_content":"...done"},"finish_reason":null}]}\n\n'
        'data: {"id":"c1","object":"chat.completion.chunk","model":"echo","choices":[{"index":0,"delta":{"content":"Hello!"},"finish_reason":null}]}\n\n'
        'data: {"id":"c1","object":"chat.completion.chunk","model":"echo","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
        "data: [DONE]\n\n"
    )
    httpx_mock.add_response(
        url="http://agent.test/v1/chat/completions",
        content=sse_body.encode(),
        headers={
            "content-type": "text/event-stream",
            "x-session-id": "echo:think-1",
        },
    )
    client = AgentClient(httpx.AsyncClient(), stream_cfg)
    chunks: list[StreamChunk] = []
    async for chunk in client.chat_stream("Hi"):
        chunks.append(chunk)

    assert len(chunks) == 3
    assert chunks[0].reasoning == "Let me think"
    assert chunks[0].delta == ""
    assert chunks[1].reasoning == "...done"
    assert chunks[1].delta == ""
    assert chunks[2].delta == "Hello!"
    assert chunks[2].reasoning == ""
    assert chunks[0].session_id == "echo:think-1"
