from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator

from aichan.agent.client import AgentClient, AgentError, StreamChunk
from aichan.models import StandardMessage
from aichan.session.base import SessionStore

logger = logging.getLogger(__name__)

_MAX_SEEN = 10_000
_EVICT_COUNT = 1_000

_ERROR_REPLY = "Sorry, I'm having trouble connecting right now."


class MessageRouter:
    def __init__(
        self,
        session_store: SessionStore,
        agent_client: AgentClient,
    ) -> None:
        self._sessions = session_store
        self._agent = agent_client
        self._seen_msg_ids: set[str] = set()
        self._seen_lock = asyncio.Lock()

    async def handle(self, message: StandardMessage) -> str | None:
        if not await self._mark_seen(message.raw_msg_id):
            return None

        session = await self._sessions.get(
            message.channel_type, message.channel_id, message.user_id
        )
        agent_session_id = session.agent_session_id if session else None

        try:
            agent_resp = await self._agent.chat(
                user_message=message.content,
                session_id=agent_session_id,
                model=message.model,
                images=message.images or None,
            )
        except AgentError:
            logger.exception("agent call failed")
            return _ERROR_REPLY

        if agent_resp.session_id:
            await self._sessions.create_or_update(
                message.channel_type,
                message.channel_id,
                message.user_id,
                agent_resp.session_id,
            )

        return agent_resp.content

    async def handle_stream(
        self, message: StandardMessage
    ) -> AsyncIterator[StreamChunk] | None:
        if not await self._mark_seen(message.raw_msg_id):
            return None

        session = await self._sessions.get(
            message.channel_type, message.channel_id, message.user_id
        )
        agent_session_id = session.agent_session_id if session else None

        return self._stream_chunks(message, agent_session_id)

    async def _stream_chunks(
        self, message: StandardMessage, agent_session_id: str | None
    ) -> AsyncIterator[StreamChunk]:
        last_session_id = ""
        try:
            async for chunk in self._agent.chat_stream(
                user_message=message.content,
                session_id=agent_session_id,
                model=message.model,
                images=message.images or None,
            ):
                last_session_id = chunk.session_id
                yield chunk
        except AgentError:
            logger.exception("agent stream failed")
            yield StreamChunk(delta=_ERROR_REPLY, session_id="", reasoning="")
            return

        if last_session_id:
            await self._sessions.create_or_update(
                message.channel_type,
                message.channel_id,
                message.user_id,
                last_session_id,
            )

    async def _mark_seen(self, msg_id: str) -> bool:
        async with self._seen_lock:
            if msg_id in self._seen_msg_ids:
                return False
            if len(self._seen_msg_ids) >= _MAX_SEEN:
                to_remove = list(self._seen_msg_ids)[:_EVICT_COUNT]
                for m in to_remove:
                    self._seen_msg_ids.discard(m)
            self._seen_msg_ids.add(msg_id)
            return True
