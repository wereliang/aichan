from __future__ import annotations

from datetime import datetime, timezone

import redis.asyncio as aioredis

from aichan.models import ChannelType, SessionInfo
from aichan.session.base import SessionStore

_KEY_PREFIX = "aichan:session:"


class RedisSessionStore(SessionStore):
    def __init__(self, client: aioredis.Redis, ttl_seconds: int) -> None:
        self._client = client
        self._ttl = ttl_seconds

    @classmethod
    async def create(cls, url: str, ttl_seconds: int) -> RedisSessionStore:
        client = aioredis.Redis.from_url(url, decode_responses=True)
        await client.ping()
        return cls(client, ttl_seconds)

    def _key(self, channel_type: ChannelType, channel_id: str, user_id: str) -> str:
        return f"{_KEY_PREFIX}{channel_type.value}:{channel_id}:{user_id}"

    async def get(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
    ) -> SessionInfo | None:
        raw = await self._client.get(self._key(channel_type, channel_id, user_id))
        if raw is None:
            return None
        await self._client.expire(
            self._key(channel_type, channel_id, user_id), self._ttl
        )
        info = SessionInfo.model_validate_json(raw)
        info.updated_at = datetime.now(timezone.utc)
        return info

    async def create_or_update(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
        agent_session_id: str,
    ) -> SessionInfo:
        now = datetime.now(timezone.utc)
        info = SessionInfo(
            channel_type=channel_type,
            channel_id=channel_id,
            user_id=user_id,
            agent_session_id=agent_session_id,
            created_at=now,
            updated_at=now,
        )
        await self._client.set(
            self._key(channel_type, channel_id, user_id),
            info.model_dump_json(),
            ex=self._ttl,
        )
        return info

    async def delete(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
    ) -> None:
        await self._client.delete(self._key(channel_type, channel_id, user_id))

    async def close(self) -> None:
        await self._client.aclose()
