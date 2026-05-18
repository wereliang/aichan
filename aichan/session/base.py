from __future__ import annotations

from abc import ABC, abstractmethod

from aichan.models import ChannelType, SessionInfo


class SessionStore(ABC):
    @abstractmethod
    async def get(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
    ) -> SessionInfo | None: ...

    @abstractmethod
    async def create_or_update(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
        agent_session_id: str,
    ) -> SessionInfo: ...

    @abstractmethod
    async def delete(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
    ) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...
