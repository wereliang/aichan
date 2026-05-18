from __future__ import annotations

import pytest

from aichan.models import ChannelType
from aichan.session.redis_store import RedisSessionStore

fakeredis = pytest.importorskip("fakeredis")


@pytest.fixture
async def store():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    s = RedisSessionStore(client, ttl_seconds=1800)
    yield s
    await s.close()


async def test_get_empty(store: RedisSessionStore) -> None:
    result = await store.get(ChannelType.WECOM, "corp1", "user1")
    assert result is None


async def test_create_and_get(store: RedisSessionStore) -> None:
    created = await store.create_or_update(
        ChannelType.WECOM, "corp1", "user1", "echo:session-1"
    )
    assert created.agent_session_id == "echo:session-1"

    fetched = await store.get(ChannelType.WECOM, "corp1", "user1")
    assert fetched is not None
    assert fetched.agent_session_id == "echo:session-1"


async def test_update_existing(store: RedisSessionStore) -> None:
    await store.create_or_update(ChannelType.WECOM, "corp1", "user1", "echo:s1")
    await store.create_or_update(ChannelType.WECOM, "corp1", "user1", "echo:s2")

    fetched = await store.get(ChannelType.WECOM, "corp1", "user1")
    assert fetched is not None
    assert fetched.agent_session_id == "echo:s2"


async def test_delete(store: RedisSessionStore) -> None:
    await store.create_or_update(ChannelType.WECOM, "corp1", "user1", "echo:s1")
    await store.delete(ChannelType.WECOM, "corp1", "user1")
    result = await store.get(ChannelType.WECOM, "corp1", "user1")
    assert result is None


async def test_different_users(store: RedisSessionStore) -> None:
    await store.create_or_update(ChannelType.WECOM, "corp1", "user1", "echo:s1")
    await store.create_or_update(ChannelType.WECOM, "corp1", "user2", "echo:s2")

    r1 = await store.get(ChannelType.WECOM, "corp1", "user1")
    r2 = await store.get(ChannelType.WECOM, "corp1", "user2")
    assert r1 is not None and r1.agent_session_id == "echo:s1"
    assert r2 is not None and r2.agent_session_id == "echo:s2"
