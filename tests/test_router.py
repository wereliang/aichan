from __future__ import annotations

from collections.abc import AsyncIterator
from unittest.mock import AsyncMock

import pytest

from aichan.agent.client import AgentClient, AgentError, StreamChunk
from aichan.models import AgentResponse, ChannelType, StandardMessage
from aichan.router import MessageRouter
from aichan.session.sqlite_store import SQLiteSessionStore


def _make_message(msg_id: str = "msg1", content: str = "Hi") -> StandardMessage:
    return StandardMessage(
        channel_type=ChannelType.WECOM,
        channel_id="bot1",
        user_id="user1",
        content=content,
        raw_msg_id=msg_id,
    )


@pytest.fixture
async def store():
    s = await SQLiteSessionStore.create(":memory:", ttl_seconds=1800)
    yield s
    await s.close()


@pytest.fixture
def mock_agent() -> AgentClient:
    agent = AsyncMock(spec=AgentClient)
    agent.chat.return_value = AgentResponse(content="Hello!", session_id="echo:s1")
    return agent


async def test_handle_new_session(
    store: SQLiteSessionStore,
    mock_agent: AgentClient,
) -> None:
    router = MessageRouter(store, mock_agent)
    reply = await router.handle(_make_message())

    assert reply == "Hello!"
    mock_agent.chat.assert_called_once_with(user_message="Hi", session_id=None, model=None, images=None)

    session = await store.get(ChannelType.WECOM, "bot1", "user1")
    assert session is not None
    assert session.agent_session_id == "echo:s1"


async def test_handle_existing_session(
    store: SQLiteSessionStore,
    mock_agent: AgentClient,
) -> None:
    await store.create_or_update(ChannelType.WECOM, "bot1", "user1", "echo:existing")
    router = MessageRouter(store, mock_agent)

    await router.handle(_make_message())

    mock_agent.chat.assert_called_once_with(
        user_message="Hi", session_id="echo:existing", model=None, images=None
    )


async def test_duplicate_message_returns_none(
    store: SQLiteSessionStore,
    mock_agent: AgentClient,
) -> None:
    router = MessageRouter(store, mock_agent)
    msg = _make_message(msg_id="dup1")

    reply1 = await router.handle(msg)
    reply2 = await router.handle(msg)

    assert reply1 == "Hello!"
    assert reply2 is None
    assert mock_agent.chat.call_count == 1


async def test_agent_error_returns_fallback(
    store: SQLiteSessionStore,
    mock_agent: AgentClient,
) -> None:
    mock_agent.chat.side_effect = AgentError("timeout")
    router = MessageRouter(store, mock_agent)

    reply = await router.handle(_make_message(msg_id="err1"))

    assert reply is not None
    assert "trouble" in reply.lower()


async def test_handle_stream(store: SQLiteSessionStore) -> None:
    agent = AsyncMock(spec=AgentClient)

    async def fake_stream(*args, **kwargs):
        yield StreamChunk(delta="Hel", session_id="echo:s1")
        yield StreamChunk(delta="lo!", session_id="echo:s1")

    agent.chat_stream = fake_stream

    router = MessageRouter(store, agent)
    stream = await router.handle_stream(_make_message(msg_id="stream1"))
    assert stream is not None

    chunks = []
    async for chunk in stream:
        chunks.append(chunk)

    assert len(chunks) == 2
    assert chunks[0].delta == "Hel"
    assert chunks[1].delta == "lo!"

    session = await store.get(ChannelType.WECOM, "bot1", "user1")
    assert session is not None
    assert session.agent_session_id == "echo:s1"


async def test_handle_stream_duplicate(store: SQLiteSessionStore) -> None:
    agent = AsyncMock(spec=AgentClient)

    async def fake_stream(*args, **kwargs):
        yield StreamChunk(delta="x", session_id="echo:s1")

    agent.chat_stream = fake_stream

    router = MessageRouter(store, agent)
    msg = _make_message(msg_id="dup-stream")

    stream1 = await router.handle_stream(msg)
    assert stream1 is not None

    stream2 = await router.handle_stream(msg)
    assert stream2 is None


async def test_handle_stream_with_reasoning(store: SQLiteSessionStore) -> None:
    agent = AsyncMock(spec=AgentClient)

    async def fake_stream(*args, **kwargs):
        yield StreamChunk(delta="", session_id="echo:s1", reasoning="Thinking...")
        yield StreamChunk(delta="Answer", session_id="echo:s1")

    agent.chat_stream = fake_stream

    router = MessageRouter(store, agent)
    stream = await router.handle_stream(_make_message(msg_id="reason1"))
    assert stream is not None

    chunks = []
    async for chunk in stream:
        chunks.append(chunk)

    assert len(chunks) == 2
    assert chunks[0].reasoning == "Thinking..."
    assert chunks[0].delta == ""
    assert chunks[1].delta == "Answer"
    assert chunks[1].reasoning == ""
